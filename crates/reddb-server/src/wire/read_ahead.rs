//! Notices the end of a connection while its statement runs.
//!
//! The end comes after everything the client has sent, so the next requests
//! have to be read to see it. They are kept, and the session reads them later
//! as if they had just arrived.
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll, Waker};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// With more than this waiting, the end is noticed only after the statement.
const AHEAD_MAX: usize = 64 * 1024;

pub(crate) struct ReadAhead<S> {
    inner: S,
    ahead: Vec<u8>,
    /// How much of `ahead` the session has read.
    taken: usize,
    closed: bool,
}

impl<S> ReadAhead<S> {
    pub(crate) fn new(inner: S) -> Self {
        Self {
            inner,
            ahead: Vec::new(),
            taken: 0,
            closed: false,
        }
    }

    /// The connection, and what was read from it and not taken yet.
    pub(crate) fn into_parts(mut self) -> (S, Vec<u8>) {
        self.ahead.drain(..self.taken);
        (self.inner, self.ahead)
    }
}

impl<S: AsyncRead + Unpin> ReadAhead<S> {
    /// Completes when the client has closed the connection.
    pub(crate) async fn closed(&mut self) {
        poll_fn(|cx| self.poll_closed(cx)).await
    }

    fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        while !self.closed {
            if self.ahead.len() >= AHEAD_MAX {
                return Poll::Pending;
            }
            let mut bytes = [0; 4096];
            let mut bytes = ReadBuf::new(&mut bytes);
            let read = ready!(Pin::new(&mut self.inner).poll_read(cx, &mut bytes));
            self.closed = read.is_err() || bytes.filled().is_empty();
            self.ahead.extend_from_slice(bytes.filled());
        }
        Poll::Ready(())
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for ReadAhead<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if this.ahead.is_empty() {
            return Pin::new(&mut this.inner).poll_read(cx, buf);
        }
        let left = &this.ahead[this.taken..];
        let count = left.len().min(buf.remaining());
        buf.put_slice(&left[..count]);
        this.taken += count;
        if this.taken == this.ahead.len() {
            this.ahead = Vec::new();
            this.taken = 0;
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for ReadAhead<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

/// A connection that another task can look at while the session itself is
/// blocked by its statement. Otherwise the lock is always free.
pub(crate) struct SharedStream<S>(Arc<SharedConnection<S>>);

pub(crate) struct SharedConnection<S>(parking_lot::Mutex<ReadAhead<S>>);

impl<S> SharedStream<S> {
    pub(crate) fn new(stream: S) -> Self {
        Self(Arc::new(SharedConnection(parking_lot::Mutex::new(
            ReadAhead::new(stream),
        ))))
    }

    pub(crate) fn connection(&self) -> Arc<SharedConnection<S>> {
        Arc::clone(&self.0)
    }
}

impl<S: AsyncRead + Unpin> SharedConnection<S> {
    /// Doesn't wait. A session that uses its connection is not closed.
    pub(crate) fn closed_now(&self) -> bool {
        let mut cx = Context::from_waker(Waker::noop());
        self.0
            .try_lock()
            .is_some_and(|mut stream| stream.poll_closed(&mut cx).is_ready())
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for SharedStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.get_mut().0 .0.lock()).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for SharedStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.get_mut().0 .0.lock()).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.get_mut().0 .0.lock()).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.get_mut().0 .0.lock()).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.get_mut().0 .0.lock()).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0 .0.lock().is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn the_next_requests_are_kept_and_the_end_is_seen_behind_them() {
        let (server, mut client) = tokio::io::duplex(16);
        let stream = SharedStream::new(server);
        let connection = stream.connection();
        client.write_all(b"first,").await.expect("write");
        assert!(!connection.closed_now());
        client.write_all(b"second").await.expect("write");
        assert!(!connection.closed_now());
        drop(client);
        assert!(connection.closed_now());
        assert!(connection.closed_now());

        let mut stream = tokio::io::BufReader::with_capacity(4, stream);
        let mut all = String::new();
        stream.read_to_string(&mut all).await.expect("read");
        assert_eq!(all, "first,second");
    }

    #[tokio::test]
    async fn too_much_ahead_is_left_in_the_connection() {
        let (server, mut client) = tokio::io::duplex(1024);
        let sent: Vec<u8> = (0..3 * AHEAD_MAX).map(|at| (at % 251) as u8).collect();
        let expected = sent.clone();
        let writer = tokio::spawn(async move { client.write_all(&sent).await });
        let mut stream = ReadAhead::new(server);
        let waited =
            tokio::time::timeout(std::time::Duration::from_millis(200), stream.closed()).await;
        assert!(waited.is_err(), "the end is not known yet");
        assert!(stream.ahead.len() < AHEAD_MAX + 4096);
        let mut all = Vec::new();
        stream.read_to_end(&mut all).await.expect("read");
        writer.await.expect("writer").expect("write");
        assert!(all == expected);
    }
}
