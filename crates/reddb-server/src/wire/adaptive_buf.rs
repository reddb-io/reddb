//! Adaptive per-session wire framing buffer (`8 -> 64 KiB`) with zero-copy
//! oversized bypass and `FRAME_KEEP` (`16 KiB`) memory trim (`Wave 5F-B`).
//!
//! Designed for extreme connection fan-out (1,000+ concurrent clients) mixed
//! with occasional giant result sets:
//! - Starts compact (`WIRE_BUF_INITIAL = 8 KiB`) to minimize idle per-session RAM.
//! - Grows adaptively up to `WIRE_BUF_MAX = 64 KiB` with a single `reserve()`
//!   during multi-row batch framing (`frame_rows`).
//! - Bypasses buffer copying (zero-copy direct write) for oversized frames
//!   exceeding `ZERO_COPY_BYPASS_THRESHOLD` (`64 KiB`).
//! - Trims backing capacity back to `FRAME_KEEP` (`16 KiB`) on `#[cold]`
//!   oversized flushes so a single 50 MB query never permanently pins 50 MB
//!   per session.

use std::io;
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// Initial per-session framing buffer capacity (`8 KiB`).
pub(crate) const WIRE_BUF_INITIAL: usize = 8 * 1024;
/// Adaptive ceiling for batched row/frame buffering (`64 KiB`).
pub(crate) const WIRE_BUF_MAX: usize = 64 * 1024;
/// Maximum retained capacity after flushing an oversized frame (`16 KiB`).
pub(crate) const FRAME_KEEP: usize = 16 * 1024;
/// Payloads strictly larger than this bypass the send buffer (zero-copy).
pub(crate) const ZERO_COPY_BYPASS_THRESHOLD: usize = WIRE_BUF_MAX;

/// Reusable per-session wire send/framing buffer.
#[derive(Debug)]
pub(crate) struct AdaptiveWireSendBuf {
    buf: Vec<u8>,
}

impl Default for AdaptiveWireSendBuf {
    fn default() -> Self {
        Self::new()
    }
}

impl AdaptiveWireSendBuf {
    #[inline]
    pub(crate) fn new() -> Self {
        Self {
            buf: Vec::with_capacity(WIRE_BUF_INITIAL),
        }
    }

    /// Pre-reserve space in one shot for an upcoming batch of rows, capped at
    /// [`WIRE_BUF_MAX`] so a huge scan never over-allocates the staging buffer.
    #[inline]
    pub(crate) fn reserve_batch(&mut self, estimated_bytes: usize) {
        let target = estimated_bytes.clamp(WIRE_BUF_INITIAL, WIRE_BUF_MAX);
        if self.buf.capacity() < target {
            self.buf.reserve(target - self.buf.len());
        }
    }

    #[inline]
    pub(crate) fn as_mut_vec(&mut self) -> &mut Vec<u8> {
        &mut self.buf
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.buf.len()
    }

    #[inline]
    pub(crate) fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    /// Write a single frame or slice directly, using zero-copy bypass when
    /// `bytes.len() > ZERO_COPY_BYPASS_THRESHOLD`.
    pub(crate) async fn write_or_bypass<W: AsyncWrite + Unpin>(
        &mut self,
        writer: &mut W,
        bytes: &[u8],
    ) -> io::Result<()> {
        if bytes.len() > ZERO_COPY_BYPASS_THRESHOLD {
            self.flush_buffer_only(writer).await?;
            writer.write_all(bytes).await?;
            return Ok(());
        }
        if self.buf.len().saturating_add(bytes.len()) > WIRE_BUF_MAX && !self.buf.is_empty() {
            self.flush_buffer_only(writer).await?;
        }
        self.buf.extend_from_slice(bytes);
        if self.buf.len() >= WIRE_BUF_MAX {
            self.flush_buffer_only(writer).await?;
        }
        Ok(())
    }

    /// Drain buffered bytes into `writer` without flushing the underlying
    /// stream yet (used mid-batch between `64 KiB` chunks).
    pub(crate) async fn flush_chunk<W: AsyncWrite + Unpin>(
        &mut self,
        writer: &mut W,
    ) -> io::Result<()> {
        self.flush_buffer_only(writer).await
    }

    /// Drain all buffered bytes, flush `writer`, and trim oversized capacity
    /// back to [`FRAME_KEEP`].
    pub(crate) async fn flush_and_trim<W: AsyncWrite + Unpin>(
        &mut self,
        writer: &mut W,
    ) -> io::Result<()> {
        self.flush_buffer_only(writer).await?;
        writer.flush().await?;
        if self.buf.capacity() > WIRE_BUF_MAX {
            self.trim_oversized();
        }
        Ok(())
    }

    async fn flush_buffer_only<W: AsyncWrite + Unpin>(&mut self, writer: &mut W) -> io::Result<()> {
        if !self.buf.is_empty() {
            writer.write_all(&self.buf).await?;
            self.buf.clear();
        }
        if self.buf.capacity() > WIRE_BUF_MAX {
            self.trim_oversized();
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn trim_oversized(&mut self) {
        self.buf = Vec::with_capacity(FRAME_KEEP);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn adaptive_wire_buf_batches_bypasses_oversized_and_trims_to_frame_keep() {
        let mut sink = Vec::<u8>::new();
        let mut send = AdaptiveWireSendBuf::new();
        assert_eq!(send.capacity(), WIRE_BUF_INITIAL);

        // Batch reserve grows up to 64 KiB ceiling.
        send.reserve_batch(256 * 1024);
        assert!(send.capacity() >= WIRE_BUF_MAX);

        // Oversized (>64 KiB) payload bypasses buffering and writes zero-copy.
        send.write_or_bypass(&mut sink, b"prefix:").await.unwrap();
        let big = vec![b'X'; ZERO_COPY_BYPASS_THRESHOLD + 4096];
        send.write_or_bypass(&mut sink, &big).await.unwrap();
        send.flush_and_trim(&mut sink).await.unwrap();
        assert_eq!(sink.len(), 7 + big.len());
        assert_eq!(&sink[..7], b"prefix:");

        // Simulate a giant single row forcing backing buffer > 64 KiB, then verify
        // `flush_and_trim` reclaims memory down to `FRAME_KEEP` (16 KiB).
        send.as_mut_vec().resize(256 * 1024, b'Z');
        assert!(send.capacity() >= 256 * 1024);
        let mut sink2 = Vec::<u8>::new();
        send.flush_and_trim(&mut sink2).await.unwrap();
        assert_eq!(sink2.len(), 256 * 1024);
        assert_eq!(send.len(), 0);
        assert_eq!(
            send.capacity(),
            FRAME_KEEP,
            "oversized wire buffer must trim back to FRAME_KEEP (16 KiB)"
        );
    }
}
