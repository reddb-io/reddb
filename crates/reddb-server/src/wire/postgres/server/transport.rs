use super::super::protocol::{
    read_frame, read_startup, write_raw_byte, BackendMessage, FrontendMessage, PgWireError,
    StartupParams, TransactionStatus, PG_PROTOCOL_V3_2,
};
use super::super::session::{Session, Sessions, SESSION};
use super::dispatch::run_commands;
use super::encode::{send_error, send_fatal, send_msg, send_ready};
use super::rewrite::parse_pg_bool_setting;
use crate::auth::{AuthError, Role};
use crate::runtime::execution_context as exec_ctx;
use crate::runtime::node_load_telemetry::ConnectionTransport;
use crate::runtime::RedDBRuntime;
use crate::transport::execution_admission::{
    ExecutionAdmissionError, ExecutionPermit, PreAuthPermit, TransactionPermit,
};
use crate::wire::adaptive_buf::{FRAME_KEEP, WIRE_BUF_INITIAL, WIRE_BUF_MAX};
use crate::wire::admission::with_handshake_deadline;
use std::future::Future;
use std::io;
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
pub struct PgWireConfig {
    pub bind_addr: String,
    pub server_version: String,
    pub scram_auth: bool,
    pub tls: Option<crate::wire::tls::WireTlsConfig>,
}

impl Default for PgWireConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:5432".into(),
            server_version: "15.0 (RedDB 3.1)".into(),
            scram_auth: false,
            tls: None,
        }
    }
}

pub(in crate::wire::postgres) struct PgAuthContext {
    pub(in crate::wire::postgres) username: String,
    pub(in crate::wire::postgres) role: Role,
    pub(in crate::wire::postgres) tenant: Option<String>,
    pub(in crate::wire::postgres) lease: crate::auth::store::ConnectionLease,
}

pub(in crate::wire::postgres) fn run_runtime_blocking<T>(f: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    let running = SESSION.try_with(Session::begin).ok();
    let _scope = running.as_ref().map(|query| query.token.install());
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(f),
        _ => f(),
    }
}

pub(super) fn run_pg_blocking<T>(auth: Option<&PgAuthContext>, f: impl FnOnce() -> T) -> T {
    run_runtime_blocking(|| execute_with_pg_auth_context(auth, f))
}

pub(in crate::wire::postgres) fn execute_with_pg_auth_context<T>(
    auth_context: Option<&PgAuthContext>,
    f: impl FnOnce() -> T,
) -> T {
    let Some(auth_context) = auth_context else {
        return f();
    };
    let _guard = PgAuthContextGuard::install(auth_context);
    f()
}

struct PgAuthContextGuard {
    previous_principal: Option<crate::auth::UserId>,
    previous_identity: Option<(String, Role)>,
    previous_tenant: Option<String>,
}

impl PgAuthContextGuard {
    fn install(auth_context: &PgAuthContext) -> Self {
        let previous_tenant = exec_ctx::current_tenant();
        let previous_principal = exec_ctx::current_auth_principal();
        let previous_identity = exec_ctx::current_auth_identity();
        match &auth_context.tenant {
            Some(tenant) => exec_ctx::set_current_tenant(tenant.clone()),
            None => exec_ctx::clear_current_tenant(),
        }
        exec_ctx::set_current_auth_principal(
            crate::auth::UserId::from_parts(auth_context.tenant.as_deref(), &auth_context.username),
            auth_context.role,
        );
        Self {
            previous_principal,
            previous_identity,
            previous_tenant,
        }
    }
}

impl Drop for PgAuthContextGuard {
    fn drop(&mut self) {
        match (
            self.previous_principal.take(),
            self.previous_identity.take(),
        ) {
            (Some(principal), Some((_, role))) => {
                exec_ctx::set_current_auth_principal(principal, role)
            }
            _ => exec_ctx::clear_current_auth_identity(),
        }
        match self.previous_tenant.take() {
            Some(tenant) => exec_ctx::set_current_tenant(tenant),
            None => exec_ctx::clear_current_tenant(),
        }
    }
}

async fn await_admission<P>(
    timeout: std::time::Duration,
    fut: impl Future<Output = Result<P, ExecutionAdmissionError>>,
    msgs: [&'static str; 3],
    on_timeout: impl FnOnce(),
) -> Result<P, &'static str> {
    match tokio::time::timeout(timeout, fut).await {
        Ok(Ok(permit)) => Ok(permit),
        Ok(Err(ExecutionAdmissionError::QueueFull)) => Err(msgs[0]),
        Ok(Err(ExecutionAdmissionError::Closed)) => Err(msgs[1]),
        Err(_) => {
            on_timeout();
            Err(msgs[2])
        }
    }
}

async fn acquire_pg_pre_auth(rt: &RedDBRuntime) -> Result<Option<PreAuthPermit>, &'static str> {
    let adm = rt.execution_admission();
    let gate = adm.pre_auth();
    if !gate.is_enabled() {
        return Ok(None);
    }
    if let Some(p) = gate.try_acquire() {
        return Ok(Some(p));
    }
    await_admission(
        rt.execution_queue_timeout(),
        gate.acquire(),
        [
            "pre_auth_storm_shed: too many concurrent authentication handshakes; retryable=true",
            "execution_admission_closed: pre-auth admission is unavailable",
            "pre_auth_storm_shed: deadline expired waiting for authentication handshake slot; retryable=true",
        ],
        || gate.record_timeout_shed(),
    )
    .await
    .map(Some)
}

pub(super) async fn acquire_pg_transaction(
    rt: &RedDBRuntime,
) -> Result<Option<TransactionPermit>, &'static str> {
    let adm = rt.execution_admission();
    let gate = adm.transaction_gate();
    if !gate.is_enabled() {
        return Ok(None);
    }
    if let Some(p) = gate.try_acquire() {
        return Ok(Some(p));
    }
    await_admission(
        rt.execution_queue_timeout(),
        gate.acquire(),
        [
            "transaction_queue_full: transaction admission queue is full; retryable=true",
            "execution_admission_closed: transaction admission is unavailable",
            "transaction_queue_full: deadline expired waiting for transaction admission; retryable=true",
        ],
        || gate.record_timeout_rejection(),
    )
    .await
    .map(Some)
}

pub(super) async fn acquire_pg_execution(
    rt: &RedDBRuntime,
    fast: bool,
) -> Result<ExecutionPermit, &'static str> {
    let adm = rt.execution_admission();
    if let Some(p) = adm.try_acquire_classified(fast) {
        return Ok(p);
    }
    await_admission(
        rt.execution_queue_timeout(),
        adm.acquire_classified(fast),
        [
            "execution_queue_full: engine execution queue is full; retryable=true",
            "execution_admission_closed: engine execution admission is unavailable",
            "execution_queue_timeout: deadline expired while waiting to execute; retryable=true",
        ],
        || {},
    )
    .await
}

#[cfg(test)]
pub(super) trait PgAsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
#[cfg(test)]
impl<T: AsyncRead + AsyncWrite + Unpin + Send> PgAsyncStream for T {}

pub(super) enum PgBaseStream {
    Tcp(tokio::net::TcpStream),
    #[cfg(test)]
    Boxed(Box<dyn PgAsyncStream>),
}

impl AsyncRead for PgBaseStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            #[cfg(test)]
            Self::Boxed(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PgBaseStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        match &mut *self {
            Self::Tcp(stream) => Pin::new(stream).poll_write(cx, buf),
            #[cfg(test)]
            Self::Boxed(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        match &mut *self {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            #[cfg(test)]
            Self::Boxed(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }
    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        match &mut *self {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            #[cfg(test)]
            Self::Boxed(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        match &mut *self {
            Self::Tcp(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            #[cfg(test)]
            Self::Boxed(stream) => Pin::new(stream.as_mut()).poll_write_vectored(cx, bufs),
        }
    }
    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(stream) => stream.is_write_vectored(),
            #[cfg(test)]
            Self::Boxed(stream) => stream.is_write_vectored(),
        }
    }
}

pub(super) enum PgStream {
    Plain(PgBaseStream),
    Buffered(tokio::io::BufReader<PgBaseStream>),
    Tls(Box<tokio_rustls::server::TlsStream<tokio::io::BufReader<PgBaseStream>>>),
}

impl AsyncRead for PgStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Buffered(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PgStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        match &mut *self {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Buffered(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        match &mut *self {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::Buffered(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }
    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        match &mut *self {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Buffered(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        match &mut *self {
            Self::Plain(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::Buffered(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_write_vectored(cx, bufs),
        }
    }
    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Plain(stream) => stream.is_write_vectored(),
            Self::Buffered(stream) => stream.is_write_vectored(),
            Self::Tls(stream) => stream.is_write_vectored(),
        }
    }
}

/// Reusable per-connection ingress buffer for zero-copy frame parsing.
pub(super) struct PgRx {
    pub(super) buf: Vec<u8>,
    pub(super) pos: usize,
}

impl PgRx {
    fn new() -> Self {
        Self {
            buf: Vec::with_capacity(FRAME_KEEP),
            pos: 0,
        }
    }

    #[inline]
    pub(super) fn has_buffered(&self) -> bool {
        self.pos < self.buf.len()
    }

    #[inline]
    pub(super) fn unread_len(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    #[inline]
    pub(super) fn slice(&self, range: Range<usize>) -> &[u8] {
        &self.buf[range]
    }

    #[inline]
    pub(super) fn compact_if_empty(&mut self) {
        if self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
            if self.buf.capacity() > WIRE_BUF_MAX {
                self.buf = Vec::with_capacity(FRAME_KEEP);
            }
        }
    }

    fn compact(&mut self) {
        if self.pos == 0 {
            return;
        }
        if self.pos >= self.buf.len() {
            self.buf.clear();
            self.pos = 0;
            return;
        }
        let remaining = self.buf.len() - self.pos;
        self.buf.copy_within(self.pos.., 0);
        self.buf.truncate(remaining);
        self.pos = 0;
    }
}

/// Reusable per-connection egress buffer + stream owner.
///
/// Replaces `BufWriter<BufReader<PgStream>>` + ephemeral `AdaptiveWireSendBuf`
/// with a single buffer written into directly by encoders and drained once per
/// idle cycle (or when chunk threshold is reached).
pub(super) struct PgTx {
    stream: PgStream,
    pub(super) write_buf: Vec<u8>,
    write_pos: usize,
    pub(super) permit: Option<ExecutionPermit>,
}

impl PgTx {
    fn new(stream: PgStream) -> Self {
        Self {
            stream,
            write_buf: Vec::with_capacity(WIRE_BUF_INITIAL),
            write_pos: 0,
            permit: None,
        }
    }

    #[cfg(test)]
    pub(super) fn new_for_test<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        stream: S,
    ) -> Self {
        Self::new(PgStream::Plain(PgBaseStream::Boxed(Box::new(stream))))
    }

    #[inline]
    pub(super) fn set_permit(&mut self, permit: Option<ExecutionPermit>) {
        self.permit = permit;
    }

    #[inline]
    pub(super) fn clear_permit(&mut self) {
        drop(self.permit.take());
    }

    #[inline]
    pub(super) fn pending_bytes(&self) -> usize {
        self.write_buf.len().saturating_sub(self.write_pos)
    }

    pub(super) async fn flush_if_large(&mut self) -> Result<(), PgWireError> {
        if self.pending_bytes() >= WIRE_BUF_MAX {
            self.flush_buf().await?;
        }
        Ok(())
    }

    pub(super) async fn flush_buf(&mut self) -> Result<(), PgWireError> {
        self.clear_permit();
        while self.write_pos < self.write_buf.len() {
            let written = self.stream.write(&self.write_buf[self.write_pos..]).await?;
            if written == 0 {
                return Err(PgWireError::Io(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "failed to flush PG wire write buffer",
                )));
            }
            self.write_pos += written;
        }
        self.write_buf.clear();
        self.write_pos = 0;
        if self.write_buf.capacity() > WIRE_BUF_MAX {
            self.write_buf = Vec::with_capacity(FRAME_KEEP);
        }
        Ok(())
    }

    pub(super) async fn flush(&mut self) -> Result<(), PgWireError> {
        self.flush_buf().await?;
        self.stream.flush().await?;
        Ok(())
    }

    fn poll_drain_buf(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.clear_permit();
        while self.write_pos < self.write_buf.len() {
            let this = self.as_mut().get_mut();
            match Pin::new(&mut this.stream).poll_write(cx, &this.write_buf[this.write_pos..]) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "failed to write PG wire buffer",
                    )));
                }
                Poll::Ready(Ok(n)) => this.write_pos += n,
            }
        }
        let this = self.get_mut();
        this.write_buf.clear();
        this.write_pos = 0;
        if this.write_buf.capacity() > WIRE_BUF_MAX {
            this.write_buf = Vec::with_capacity(FRAME_KEEP);
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for PgTx {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        self.clear_permit();
        if self.write_pos > 0 || self.write_buf.len().saturating_add(buf.len()) > WIRE_BUF_MAX {
            match self.as_mut().poll_drain_buf(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Ready(Ok(())) => {}
            }
        }
        if buf.len() >= WIRE_BUF_MAX {
            let this = self.get_mut();
            return Pin::new(&mut this.stream).poll_write(cx, buf);
        }
        self.write_buf.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        match self.as_mut().poll_drain_buf(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        match self.as_mut().poll_flush(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Ready(Ok(())) => {}
        }
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

/// Split-borrowable PGWire connection (`rx` for zero-copy reads, `tx` for direct
/// write buffering and stream I/O). Implements `AsyncRead + AsyncWrite` so
/// streaming commands (`COPY`, `START_REPLICATION`) work seamlessly without
/// losing buffered ingress bytes.
pub(super) struct PgConn {
    pub(super) rx: PgRx,
    pub(super) tx: PgTx,
}

impl PgConn {
    pub(super) fn new(stream: PgStream) -> Self {
        Self {
            rx: PgRx::new(),
            tx: PgTx::new(stream),
        }
    }

    /// Cancel-safe single read into `rx.buf`'s spare capacity.
    pub(super) async fn fill_read_buf(&mut self) -> Result<usize, PgWireError> {
        self.tx.clear_permit();
        if self.rx.pos == self.rx.buf.len() {
            self.rx.compact_if_empty();
        } else if self.rx.pos >= self.rx.buf.capacity() / 2 {
            self.rx.compact();
        }
        if self.rx.buf.capacity() - self.rx.buf.len() < 4096 {
            self.rx.buf.reserve(4096);
        }
        let n = self.tx.stream.read_buf(&mut self.rx.buf).await?;
        Ok(n)
    }

    /// Read the next PGWire frontend frame in-place inside `rx.buf`, returning
    /// `(tag, payload_range)` without allocating per frame.
    pub(super) async fn read_frame_span(
        &mut self,
    ) -> Result<Option<(u8, Range<usize>)>, PgWireError> {
        while self.rx.unread_len() < 5 {
            let n = self.fill_read_buf().await?;
            if n == 0 {
                if self.rx.unread_len() == 0 {
                    return Ok(None);
                }
                return Err(PgWireError::Eof);
            }
        }
        let pos = self.rx.pos;
        let tag = self.rx.buf[pos];
        let len = u32::from_be_bytes([
            self.rx.buf[pos + 1],
            self.rx.buf[pos + 2],
            self.rx.buf[pos + 3],
            self.rx.buf[pos + 4],
        ]);
        let max_frame_len = if tag == b'd' { 16_777_216 } else { 1_048_576 };
        crate::bail_if!(
            !(4..=max_frame_len).contains(&len),
            PgWireError::Protocol(format!("frame length {len} out of bounds"))
        );
        let total = 1usize + (len as usize);
        if self.rx.unread_len() < total {
            self.rx.compact();
            let missing = total - self.rx.buf.len();
            if self.rx.buf.capacity() - self.rx.buf.len() < missing {
                self.rx.buf.reserve(missing);
            }
            while self.rx.buf.len() < total {
                self.tx.clear_permit();
                let n = self.tx.stream.read_buf(&mut self.rx.buf).await?;
                if n == 0 {
                    return Err(PgWireError::Eof);
                }
            }
        }
        let start = self.rx.pos + 5;
        let end = self.rx.pos + total;
        self.rx.pos = end;
        Ok(Some((tag, start..end)))
    }
}

impl AsyncRead for PgConn {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        this.tx.clear_permit();
        if this.rx.pos < this.rx.buf.len() {
            let avail = &this.rx.buf[this.rx.pos..];
            let take = avail.len().min(buf.remaining());
            buf.put_slice(&avail[..take]);
            this.rx.pos += take;
            this.rx.compact_if_empty();
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.tx.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for PgConn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        Pin::new(&mut self.get_mut().tx).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.get_mut().tx).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.get_mut().tx).poll_shutdown(cx)
    }
}

fn is_loopback_bind(bind_addr: &str) -> bool {
    crate::transport::is_loopback_bind(bind_addr)
}

pub(crate) fn password_from_message(payload: &[u8]) -> Option<String> {
    let nul = payload.iter().position(|&b| b == 0)?;
    std::str::from_utf8(&payload[..nul])
        .ok()
        .map(|password| password.to_string())
}

pub async fn start_pg_wire_listener(
    config: PgWireConfig,
    runtime: Arc<RedDBRuntime>,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(&config.bind_addr).await?;
    start_pg_wire_listener_on(listener, config, runtime).await
}

pub async fn start_pg_wire_listener_on(
    listener: TcpListener,
    config: PgWireConfig,
    runtime: Arc<RedDBRuntime>,
) -> Result<(), Box<dyn std::error::Error>> {
    let trust_active = runtime
        .auth_store()
        .map(|store| !store.is_enabled())
        .unwrap_or(true)
        && is_loopback_bind(&config.bind_addr);
    if trust_active {
        tracing::warn!(
            transport = "pg-wire",
            bind = %config.bind_addr,
            "PG-Wire trust authentication is active (no auth store configured); \
             loopback-only. Configure auth before exposing this listener."
        );
    }
    let tls_acceptor = match config.tls.as_ref() {
        Some(tls_cfg) => {
            let (mut tls, leaf) = crate::wire::tls::build_server_config(tls_cfg)?;
            let binding = super::super::scram::certificate_binding(leaf.as_ref());
            tls.alpn_protocols.push(b"postgresql".to_vec());
            Some((tokio_rustls::TlsAcceptor::from(Arc::new(tls)), binding))
        }
        None => None,
    };
    tracing::info!(
        transport = "pg-wire",
        bind = %config.bind_addr,
        tls = tls_acceptor.is_some(),
        "listener online"
    );
    let cfg = Arc::new(config);
    let sessions = Arc::new(Mutex::new(Sessions::default()));
    let admission = crate::wire::admission::ConnectionAdmission::new("pg-wire");
    let telemetry = runtime.node_load_telemetry();
    let transport = ConnectionTransport::PgWire;
    telemetry.listen_with_rejections(transport);
    loop {
        let (stream, peer) = listener.accept().await?;
        let connection = telemetry.accept(transport);
        let Some(permit) = admission.try_admit() else {
            telemetry.reject(transport);
            continue;
        };
        if let Err(error) = stream.set_nodelay(true) {
            tracing::warn!(transport = "pg-wire", peer = %peer, err = %error,
                "failed to configure connection");
            continue;
        }
        let rt = Arc::clone(&runtime);
        let cfg = Arc::clone(&cfg);
        let acceptor = tls_acceptor.clone();
        let sessions = Arc::clone(&sessions);
        let peer_str = peer.to_string();
        tokio::spawn(async move {
            let _connection = connection;
            let _permit = permit;
            let session =
                handle_connection_stream(PgBaseStream::Tcp(stream), rt, cfg, acceptor, sessions);
            let peer_ip = Some(peer.ip());
            if let Err(e) = crate::wire::admission::with_connection_peer(peer_ip, session).await {
                tracing::warn!(
                    transport = "pg-wire",
                    peer = %peer_str,
                    err = %e,
                    "connection failed"
                );
            }
        });
    }
}

async fn read_startup_frame(
    stream: &mut PgStream,
    sessions: &Mutex<Sessions>,
    allow_ssl: bool,
) -> Result<Option<FrontendMessage>, PgWireError> {
    loop {
        match with_handshake_deadline(read_startup(stream)).await?? {
            FrontendMessage::SslRequest if allow_ssl => {
                return Ok(Some(FrontendMessage::SslRequest));
            }
            FrontendMessage::SslRequest | FrontendMessage::GssEncRequest => {
                write_raw_byte(stream, b'N').await?;
            }
            frame @ FrontendMessage::Startup(_) => return Ok(Some(frame)),
            FrontendMessage::CancelRequest { pid, key } => {
                sessions
                    .lock()
                    .expect("PG session registry")
                    .cancel(pid, &key);
                return Ok(None);
            }
            FrontendMessage::UnsupportedVersion(v) => {
                send_fatal(
                    stream,
                    "0A000",
                    format!(
                        "unsupported frontend protocol {}.{}: server supports 3.0 to 3.2",
                        v >> 16,
                        v & 0xffff
                    ),
                )
                .await?;
                return Ok(None);
            }
            other => {
                return Err(PgWireError::Protocol(format!(
                    "unexpected startup frame: {other:?}"
                )));
            }
        }
    }
}

async fn handle_connection_stream(
    stream: PgBaseStream,
    runtime: Arc<RedDBRuntime>,
    config: Arc<PgWireConfig>,
    tls_acceptor: Option<(tokio_rustls::TlsAcceptor, Option<Vec<u8>>)>,
    sessions: Arc<Mutex<Sessions>>,
) -> Result<(), PgWireError> {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let mut stream = BufReader::with_capacity(1, stream);
    if with_handshake_deadline(stream.fill_buf()).await??.first() == Some(&0x16) {
        let (acceptor, binding) =
            tls_acceptor.ok_or_else(|| PgWireError::Protocol("TLS is disabled".into()))?;
        let tls = with_handshake_deadline(acceptor.accept(stream)).await??;
        crate::bail_if!(
            tls.get_ref().1.alpn_protocol() != Some(b"postgresql"),
            PgWireError::Protocol("direct TLS requires postgresql ALPN".into())
        );
        return serve_session_after_tls(
            PgStream::Tls(Box::new(tls)),
            runtime,
            config,
            sessions,
            binding.as_deref(),
        )
        .await;
    }
    let mut stream = PgStream::Buffered(stream);
    match read_startup_frame(&mut stream, &sessions, tls_acceptor.is_some()).await? {
        Some(FrontendMessage::SslRequest) => {
            let (acceptor, binding) = tls_acceptor
                .as_ref()
                .expect("invariant: SslRequest only returned when TLS is enabled");
            write_raw_byte(&mut stream, b'S').await?;
            let PgStream::Buffered(buf_stream) = stream else {
                unreachable!("invariant: stream was wrapped in PgStream::Buffered");
            };
            let tls_stream = with_handshake_deadline(acceptor.accept(buf_stream)).await??;
            serve_session_after_tls(
                PgStream::Tls(Box::new(tls_stream)),
                runtime,
                config,
                sessions,
                binding.as_deref(),
            )
            .await
        }
        Some(FrontendMessage::Startup(params)) => {
            let stream = match stream {
                PgStream::Buffered(buf_stream) if buf_stream.buffer().is_empty() => {
                    PgStream::Plain(buf_stream.into_inner())
                }
                other => other,
            };
            run_pg_session(stream, runtime, config, None, params, sessions).await
        }
        None => Ok(()),
        _ => unreachable!(),
    }
}

#[cfg(test)]
pub(super) async fn handle_connection<S>(
    stream: S,
    runtime: Arc<RedDBRuntime>,
    config: Arc<PgWireConfig>,
    tls_acceptor: Option<(tokio_rustls::TlsAcceptor, Option<Vec<u8>>)>,
    sessions: Arc<Mutex<Sessions>>,
) -> Result<(), PgWireError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    handle_connection_stream(
        PgBaseStream::Boxed(Box::new(stream)),
        runtime,
        config,
        tls_acceptor,
        sessions,
    )
    .await
}

async fn serve_session_after_tls(
    mut stream: PgStream,
    runtime: Arc<RedDBRuntime>,
    config: Arc<PgWireConfig>,
    sessions: Arc<Mutex<Sessions>>,
    binding: Option<&[u8]>,
) -> Result<(), PgWireError> {
    if let Some(FrontendMessage::Startup(params)) =
        read_startup_frame(&mut stream, &sessions, false).await?
    {
        return run_pg_session(
            stream,
            runtime,
            config,
            Some(TlsBinding(binding)),
            params,
            sessions,
        )
        .await;
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct TlsBinding<'a>(Option<&'a [u8]>);

async fn run_pg_session(
    mut stream: PgStream,
    runtime: Arc<RedDBRuntime>,
    config: Arc<PgWireConfig>,
    tls: Option<TlsBinding<'_>>,
    params: StartupParams,
    sessions: Arc<Mutex<Sessions>>,
) -> Result<(), PgWireError> {
    let version = params.version.min(PG_PROTOCOL_V3_2);
    let options: Vec<_> = params
        .params
        .iter()
        .filter(|(key, _)| key.starts_with("_pq_."))
        .map(|(key, _)| key.clone())
        .collect();
    if version != params.version || !options.is_empty() {
        send_msg(
            &mut stream,
            BackendMessage::NegotiateProtocolVersion { version, options },
        )
        .await?;
    }
    let pre_auth_permit = match acquire_pg_pre_auth(&runtime).await {
        Ok(permit) => permit,
        Err(message) => return send_fatal(&mut stream, "53300", message).await,
    };
    let Some(auth_context) =
        authenticate_startup(&mut stream, &runtime, &config, tls, &params).await?
    else {
        return Ok(());
    };
    drop(pre_auth_permit);
    let logical_db =
        match super::super::replication::database(&params, &runtime, auth_context.as_ref()) {
            Ok(db) => db,
            Err((code, message)) => return send_fatal(&mut stream, code, message).await,
        };
    let default_transaction_read_only =
        parse_pg_bool_setting(params.get("default_transaction_read_only"));
    let session = Session::register(
        sessions,
        version,
        Arc::clone(&runtime),
        params.get("application_name").unwrap_or(""),
        auth_context
            .as_ref()
            .and_then(|context| context.tenant.clone()),
        default_transaction_read_only,
    )?;
    send_startup_ready(&mut stream, &config, &params, &session).await?;
    let mut commands = std::pin::pin!(run_commands(stream, runtime, auth_context, logical_db));
    SESSION
        .scope(
            session,
            std::future::poll_fn(|cx| {
                let _scope = SESSION.with(Session::enter);
                commands.as_mut().poll(cx)
            }),
        )
        .await
}

async fn send_auth_error(stream: &mut PgStream, err: AuthError) -> Result<(), PgWireError> {
    match err {
        AuthError::RateLimited(_) => send_error(stream, "53400", &err.to_string()).await,
        _ => send_error(stream, "28P01", "password authentication failed").await,
    }
}

async fn authenticate_startup(
    stream: &mut PgStream,
    runtime: &RedDBRuntime,
    config: &PgWireConfig,
    tls: Option<TlsBinding<'_>>,
    params: &StartupParams,
) -> Result<Option<Option<PgAuthContext>>, PgWireError> {
    let auth_store = runtime.auth_store().filter(|store| store.is_enabled());
    let Some(auth_store) = auth_store else {
        if !config.scram_auth && is_loopback_bind(&config.bind_addr) {
            return Ok(Some(None));
        }
        send_error(stream, "28P01", "password authentication failed").await?;
        return Ok(None);
    };
    let source = crate::wire::admission::connection_peer();
    if config.scram_auth {
        let principal =
            crate::auth::UserId::from_parts(params.get("tenant"), params.get("user").unwrap_or(""));
        let attempt = match auth_store.admit_scram_login(
            principal.tenant.as_deref(),
            &principal.username,
            source,
        ) {
            Ok(attempt) => attempt,
            Err(err) => {
                send_auth_error(stream, err).await?;
                return Ok(None);
            }
        };
        let context = super::super::scram::authenticate(
            stream,
            &auth_store,
            principal,
            tls.and_then(|tls| tls.0),
            attempt,
        )
        .await?;
        return Ok(context.map(Some));
    }
    if tls.is_none() && !is_loopback_bind(&config.bind_addr) {
        send_error(
            stream,
            "28000",
            "cleartext password authentication requires TLS on non-loopback binds",
        )
        .await?;
        return Ok(None);
    }
    send_msg(stream, BackendMessage::AuthenticationCleartextPassword).await?;
    let password = match read_frame(stream).await? {
        FrontendMessage::PasswordMessage(payload) => password_from_message(&payload),
        _ => None,
    };
    let username = params.get("user").unwrap_or("");
    let tenant = params.get("tenant");
    let Some(password) = password else {
        send_error(stream, "28P01", "password authentication failed").await?;
        return Ok(None);
    };
    let (session, lease) = match auth_store.guarded_password_login(tenant, username, source, || {
        auth_store.authenticate_connection(tenant, username, &password)
    }) {
        Ok(authenticated) => authenticated,
        Err(err) => {
            send_auth_error(stream, err).await?;
            return Ok(None);
        }
    };
    Ok(Some(Some(PgAuthContext {
        username: session.username,
        role: session.role,
        tenant: session.tenant_id,
        lease,
    })))
}

async fn send_startup_ready(
    stream: &mut PgStream,
    config: &PgWireConfig,
    params: &StartupParams,
    session: &Session,
) -> Result<(), PgWireError> {
    send_msg(stream, BackendMessage::AuthenticationOk).await?;
    for (name, value) in [
        ("server_version", config.server_version.as_str()),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("TimeZone", "UTC"),
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
        (
            "default_transaction_read_only",
            if session.is_read_only() { "on" } else { "off" },
        ),
        (
            "application_name",
            params.get("application_name").unwrap_or(""),
        ),
    ] {
        send_msg(
            stream,
            BackendMessage::ParameterStatus {
                name: name.into(),
                value: value.into(),
            },
        )
        .await?;
    }
    send_msg(
        stream,
        BackendMessage::BackendKeyData {
            pid: session.pid,
            key: session.key().to_vec(),
        },
    )
    .await?;
    send_ready(stream).await
}

pub(super) async fn account_ended(account: &mut Option<crate::auth::store::AccountWatch>) {
    match account {
        Some(account) => account.until_ended().await,
        None => std::future::pending().await,
    }
}

pub(super) async fn refuse_ended_account(tx: &mut PgTx) -> Result<(), PgWireError> {
    super::encode::append_error_parts(
        &mut tx.write_buf,
        "FATAL",
        "57P01",
        "terminating connection: the user was removed or changed",
    );
    tx.flush().await
}

pub(super) fn transaction_status() -> TransactionStatus {
    SESSION
        .try_with(Session::status)
        .unwrap_or(TransactionStatus::Idle)
}

pub(super) fn is_ro() -> bool {
    SESSION.with(Session::is_read_only)
}
