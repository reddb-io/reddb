use crate::auth::{AuthError, Role};
use crate::runtime::ai::pg_wire_ask_row_encoder::AskRow;
use crate::runtime::execution_context as exec_ctx;
use crate::runtime::node_load_telemetry::ConnectionTransport;
use crate::runtime::query_request::{
    ParamValue, PreparedId, PreparedRegistry, QueryRequest, QueryRequestExecutor, MAX_REPLANS,
    NEEDS_REPLAN,
};
use crate::runtime::{OwnedQueryResult, RedDBRuntime, RuntimeQueryResult};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::transport::execution_admission::{
    ExecutionAdmissionError, ExecutionPermit, PreAuthPermit, TransactionPermit,
};
use crate::wire::adaptive_buf::{AdaptiveWireSendBuf, FRAME_KEEP, WIRE_BUF_MAX};
use crate::wire::admission::with_handshake_deadline;
use reddb_rql::ast::{InsertQuery, QueryExpr, TableSource};
use reddb_rql::modes::QueryMode;
use std::borrow::Cow;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

use super::catalog_views::{translate_pg_catalog_query, MetadataQuery};
use super::protocol::{
    read_frame, read_frame_after_tag, read_startup, write_frame, write_raw_byte, BackendMessage,
    BindMessage, CloseMessage, ColumnDescriptor, DescribeMessage, DescribeTarget, ExecuteMessage,
    FrontendMessage, ParseMessage, PgWireError, StartupParams, TransactionStatus, PG_PROTOCOL_V3_2,
};
use super::session::{Session, Sessions, SESSION};
use super::types::{pg_param_to_param_value, value_to_pg_wire_bytes, PgOid};
use reddb_types::Value;

#[derive(Debug, Clone)]
pub struct PgWireConfig {
    pub bind_addr: String,
    pub server_version: String,
    pub scram_auth: bool,
    pub tls: Option<crate::wire::tls::WireTlsConfig>,
}

pub(super) struct PgAuthContext {
    pub(super) username: String,
    pub(super) role: Role,
    pub(super) tenant: Option<String>,
    pub(super) lease: crate::auth::store::ConnectionLease,
}

#[derive(Debug, Clone)]
struct PgPreparedStatement {
    metadata: Option<MetadataQuery>,
    plan: PgPlan,
}

#[derive(Debug, Clone)]
struct PgPlan {
    text: Arc<str>,
    param_type_oids: Arc<[u32]>,
    sql: String,
    prepared_id: Option<PreparedId>,
    result_columns: Option<Vec<ColumnDescriptor>>,
    conflict_columns: Option<Arc<[ColumnDescriptor]>>,
    ddl_epoch: u64,
}

#[derive(Debug, Clone)]
struct PgPortal {
    metadata: Option<MetadataQuery>,
    plan: PgPlan,
    params: Vec<ParamValue>,
    row_description_sent: bool,
    result: Option<OwnedQueryResult>,
    row_offset: usize,
    completed_rows: Option<RowPortalCommand>,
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

pub(super) fn run_runtime_blocking<T>(f: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    let running = SESSION.try_with(Session::begin).ok();
    let _scope = running.as_ref().map(|query| query.token.install());
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(f),
        _ => f(),
    }
}

fn pg_frame_requires_execution(frame: &FrontendMessage) -> bool {
    matches!(
        frame,
        FrontendMessage::Query(_)
            | FrontendMessage::Parse(_)
            | FrontendMessage::Describe(_)
            | FrontendMessage::Execute(_)
    )
}

fn pg_frame_counts(frame: &FrontendMessage, portals: &HashMap<String, PgPortal>) -> bool {
    use crate::runtime::quota_bucket::ends_transaction;
    match frame {
        FrontendMessage::Query(sql) => !ends_transaction(sql),
        FrontendMessage::Execute(msg) => portals.get(&msg.portal).is_none_or(|portal| {
            portal.result.is_none()
                && portal.completed_rows.is_none()
                && !ends_transaction(&portal.plan.text)
        }),
        _ => false,
    }
}

fn run_pg_blocking<T>(auth: Option<&PgAuthContext>, f: impl FnOnce() -> T) -> T {
    run_runtime_blocking(|| execute_with_pg_auth_context(auth, f))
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

async fn acquire_pg_transaction(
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

async fn acquire_pg_execution(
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
trait PgAsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
#[cfg(test)]
impl<T: AsyncRead + AsyncWrite + Unpin + Send> PgAsyncStream for T {}

enum PgBaseStream {
    Tcp(tokio::net::TcpStream),
    #[cfg(test)]
    Boxed(Box<dyn PgAsyncStream>),
}

impl AsyncRead for PgBaseStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
            #[cfg(test)]
            Self::Boxed(stream) => std::pin::Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PgBaseStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        match &mut *self {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
            #[cfg(test)]
            Self::Boxed(stream) => std::pin::Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        match &mut *self {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_flush(cx),
            #[cfg(test)]
            Self::Boxed(stream) => std::pin::Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        match &mut *self {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
            #[cfg(test)]
            Self::Boxed(stream) => std::pin::Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        match &mut *self {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_write_vectored(cx, bufs),
            #[cfg(test)]
            Self::Boxed(stream) => {
                std::pin::Pin::new(stream.as_mut()).poll_write_vectored(cx, bufs)
            }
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

enum PgStream {
    Plain(PgBaseStream),
    Buffered(tokio::io::BufReader<PgBaseStream>),
    Tls(Box<tokio_rustls::server::TlsStream<tokio::io::BufReader<PgBaseStream>>>),
}

impl AsyncRead for PgStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Plain(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
            Self::Buffered(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => std::pin::Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PgStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        match &mut *self {
            Self::Plain(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
            Self::Buffered(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => std::pin::Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        match &mut *self {
            Self::Plain(stream) => std::pin::Pin::new(stream).poll_flush(cx),
            Self::Buffered(stream) => std::pin::Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => std::pin::Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        match &mut *self {
            Self::Plain(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
            Self::Buffered(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => std::pin::Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        match &mut *self {
            Self::Plain(stream) => std::pin::Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::Buffered(stream) => std::pin::Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::Tls(stream) => std::pin::Pin::new(stream.as_mut()).poll_write_vectored(cx, bufs),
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

type PgCommandStream =
    ExecutionResponseWriter<tokio::io::BufWriter<tokio::io::BufReader<PgStream>>>;

struct ExecutionResponseWriter<S> {
    inner: S,
    permit: Option<ExecutionPermit>,
}

impl<S> ExecutionResponseWriter<S> {
    fn new(inner: S, permit: Option<ExecutionPermit>) -> Self {
        Self { inner, permit }
    }
    fn set_permit(&mut self, permit: Option<ExecutionPermit>) {
        self.permit = permit;
    }
    fn clear_permit(&mut self) {
        drop(self.permit.take());
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for ExecutionResponseWriter<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for ExecutionResponseWriter<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }
    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

pub(super) fn execute_with_pg_auth_context<T>(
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
            let binding = super::scram::certificate_binding(leaf.as_ref());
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
async fn handle_connection<S>(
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
    let logical_db = match super::replication::database(&params, &runtime, auth_context.as_ref()) {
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

async fn account_ended(account: &mut Option<crate::auth::store::AccountWatch>) {
    match account {
        Some(account) => account.until_ended().await,
        None => std::future::pending().await,
    }
}

async fn refuse_ended_account(stream: &mut PgCommandStream) -> Result<(), PgWireError> {
    send_fatal(
        stream,
        "57P01",
        "terminating connection: the user was removed or changed",
    )
    .await?;
    stream.flush().await?;
    Ok(())
}

async fn send_fatal<S: AsyncWrite + Unpin>(
    stream: &mut S,
    code: &str,
    message: impl Into<String>,
) -> Result<(), PgWireError> {
    send_msg(
        stream,
        BackendMessage::ErrorResponse {
            severity: "FATAL".into(),
            code: code.into(),
            message: message.into(),
        },
    )
    .await
}

async fn send_ready<S: AsyncWrite + Unpin>(stream: &mut S) -> Result<(), PgWireError> {
    send_msg(stream, BackendMessage::ReadyForQuery(transaction_status())).await
}

fn is_ro() -> bool {
    SESSION.with(Session::is_read_only)
}

async fn fail<S: AsyncWrite + Unpin>(
    stream: &mut S,
    code: &str,
    message: &str,
) -> Result<bool, PgWireError> {
    send_error(stream, code, message).await?;
    Ok(false)
}

async fn reject_frame(
    stream: &mut PgCommandStream,
    frame: &FrontendMessage,
    code: &str,
    message: &str,
    discard_until_sync: &mut bool,
) -> Result<(), PgWireError> {
    send_error(stream, code, message).await?;
    if matches!(frame, FrontendMessage::Query(_)) {
        send_ready(stream).await?;
    } else {
        *discard_until_sync = true;
    }
    Ok(())
}

async fn send_msg<S: AsyncWrite + Unpin>(
    stream: &mut S,
    msg: BackendMessage,
) -> Result<(), PgWireError> {
    write_frame(stream, &msg).await
}

struct PgCtx<'a> {
    rt: &'a RedDBRuntime,
    auth: Option<&'a PgAuthContext>,
    reg: PreparedRegistry,
}

impl<'a> PgCtx<'a> {
    fn new(rt: &'a RedDBRuntime, auth: Option<&'a PgAuthContext>) -> Self {
        Self {
            rt,
            auth,
            reg: PreparedRegistry::new(),
        }
    }
    fn cat(&self) -> (&'a RedDBRuntime, Option<&'a PgAuthContext>) {
        (self.rt, self.auth)
    }
    async fn emit_known_plan_desc(
        &self,
        stream: &mut PgCommandStream,
        plan: &mut PgPlan,
    ) -> Result<Option<bool>, PgWireError> {
        if let Some(insert) = plan
            .prepared_id
            .and_then(|id| self.reg.insert_on_conflict_do_select(id))
        {
            plan.conflict_columns =
                emit_insert_conflict_description(stream, self.rt, self.auth, &insert).await?;
            Ok(Some(plan.conflict_columns.is_some()))
        } else if let Some(cols) = &plan.result_columns {
            send_msg(stream, BackendMessage::RowDescription(cols.clone())).await?;
            Ok(Some(true))
        } else if is_ask_query(&plan.sql) {
            emit_ask_row_description(stream).await?;
            Ok(Some(true))
        } else {
            Ok(None)
        }
    }
}

struct PgState<'a> {
    ctx: PgCtx<'a>,
    stmts: HashMap<String, PgPreparedStatement>,
    portals: HashMap<String, PgPortal>,
}

impl<'a> PgState<'a> {
    fn new(rt: &'a RedDBRuntime, auth: Option<&'a PgAuthContext>) -> Self {
        Self {
            ctx: PgCtx::new(rt, auth),
            stmts: HashMap::new(),
            portals: HashMap::new(),
        }
    }
    fn release_unreferenced(&self, prepared_id: Option<PreparedId>) {
        let Some(id) = prepared_id else { return };
        if !self
            .stmts
            .values()
            .any(|s| s.plan.prepared_id == prepared_id)
            && !self
                .portals
                .values()
                .any(|p| p.plan.prepared_id == prepared_id)
        {
            self.ctx.reg.release(id);
        }
    }
    fn release_if_changed(&self, before: Option<PreparedId>, after: Option<PreparedId>) {
        if after != before {
            self.release_unreferenced(before);
        }
    }
    fn prepare_statement(&mut self, msg: ParseMessage) -> Result<(), (&'static str, String)> {
        if msg.statement.is_empty() {
            let id = self.stmts.remove("").and_then(|s| s.plan.prepared_id);
            self.release_unreferenced(id);
        }
        let stmt = self
            .ctx
            .plan_statement(msg.query.into(), msg.param_type_oids)?;
        if self.stmts.contains_key(&msg.statement) {
            if let Some(id) = stmt.plan.prepared_id {
                self.ctx.reg.release(id);
            }
            return Err((
                "42P05",
                format!("prepared statement {:?} already exists", msg.statement),
            ));
        }
        self.stmts.insert(msg.statement, stmt);
        Ok(())
    }
    fn refresh_statement(&mut self, name: &str) -> Result<(), (&'static str, String)> {
        let Some(stmt) = self.stmts.get_mut(name) else {
            return Ok(());
        };
        let before = stmt.plan.prepared_id;
        self.ctx.refresh_plan(&mut stmt.plan)?;
        let after = stmt.plan.prepared_id;
        self.release_if_changed(before, after);
        Ok(())
    }
    async fn handle_parse<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        msg: ParseMessage,
    ) -> Result<bool, PgWireError> {
        match self.prepare_statement(msg) {
            Ok(()) => {
                send_msg(stream, BackendMessage::ParseComplete).await?;
                Ok(true)
            }
            Err((code, message)) => fail(stream, code, &message).await,
        }
    }
    async fn handle_bind<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        msg: BindMessage,
    ) -> Result<bool, PgWireError> {
        if msg.portal.is_empty() {
            let id = self.portals.remove("").and_then(|p| p.plan.prepared_id);
            self.release_unreferenced(id);
        }
        let Some(stmt) = self.stmts.get(&msg.statement) else {
            return fail(stream, "26000", &missing_prepared_statement(&msg.statement)).await;
        };
        if msg.params.len() != stmt.plan.param_type_oids.len() {
            return fail(
                stream,
                "08P01",
                "Bind parameter count differs from prepared statement",
            )
            .await;
        }
        if !msg.portal.is_empty() && self.portals.contains_key(&msg.portal) {
            return fail(
                stream,
                "42P03",
                &format!("cursor {:?} already exists", msg.portal),
            )
            .await;
        }
        if let Err((code, message)) = self.refresh_statement(&msg.statement) {
            return fail(stream, code, &message).await;
        }
        let stmt = &self.stmts[&msg.statement];
        let has_binary = msg.result_format_codes.iter().any(|c| *c != 0);
        if has_binary
            && stmt
                .plan
                .prepared_id
                .and_then(|id| self.ctx.reg.insert_on_conflict_do_select(id))
                .is_some()
        {
            return fail(
                stream,
                "0A000",
                "ON CONFLICT DO SELECT supports text results over PostgreSQL wire",
            )
            .await;
        }
        let mut plan = stmt.plan.clone();
        if plan.result_columns.is_none() && has_binary {
            if let Some(id) = stmt.plan.prepared_id {
                plan.result_columns = self.ctx.describe_table_fields(id);
            }
        }
        if let Some(cols) = &mut plan.result_columns {
            if let Err((code, m)) = super::returning::bind_formats(cols, &msg.result_format_codes) {
                return fail(stream, code, m).await;
            }
        }
        let metadata = stmt.metadata;
        let params = match bind_pg_params(stmt, &msg) {
            Ok(p) => p,
            Err(err) => return fail(stream, "22023", &err).await,
        };
        self.portals.insert(
            msg.portal,
            PgPortal {
                metadata,
                plan,
                params,
                row_description_sent: false,
                result: None,
                row_offset: 0,
                completed_rows: None,
            },
        );
        send_msg(stream, BackendMessage::BindComplete).await?;
        Ok(true)
    }
    async fn handle_describe(
        &mut self,
        stream: &mut PgCommandStream,
        msg: DescribeMessage,
    ) -> Result<bool, PgWireError> {
        use BackendMessage as Bm;
        match msg.target {
            DescribeTarget::Statement => {
                if let Err((code, message)) = self.refresh_statement(&msg.name) {
                    return fail(stream, code, &message).await;
                }
                let Some(stmt) = self.stmts.get_mut(&msg.name) else {
                    return fail(stream, "26000", &missing_prepared_statement(&msg.name)).await;
                };
                if stmt.plan.result_columns.is_none() {
                    if let Some(id) = stmt.plan.prepared_id {
                        stmt.plan.result_columns = self.ctx.describe_table_fields(id);
                    }
                }
                send_msg(
                    stream,
                    Bm::ParameterDescription(stmt.plan.param_type_oids.to_vec()),
                )
                .await?;
                if let Some(ok) = self
                    .ctx
                    .emit_known_plan_desc(stream, &mut stmt.plan)
                    .await?
                {
                    return Ok(ok);
                }
                send_msg(stream, Bm::NoData).await?;
            }
            DescribeTarget::Portal => {
                let Some(portal) = self.portals.get_mut(&msg.name) else {
                    return fail(
                        stream,
                        "34000",
                        &format!("portal {:?} does not exist", msg.name),
                    )
                    .await;
                };
                if let (None, Some(result)) = (&portal.plan.result_columns, &portal.result) {
                    emit_row_description_for_result(stream, self.ctx.cat(), result).await?;
                    portal.row_description_sent = true;
                    return Ok(true);
                }
                if let Some(metadata) = portal.metadata {
                    if let Some(cols) = &portal.plan.result_columns {
                        send_msg(stream, Bm::RowDescription(cols.clone())).await?;
                    } else {
                        let result = match self.ctx.read_metadata(metadata, portal) {
                            Ok(r) => r,
                            Err(err) => return fail(stream, classify_sqlstate(&err), &err).await,
                        };
                        emit_row_description_for_result(stream, self.ctx.cat(), &result).await?;
                        portal.result = Some(result);
                        portal.row_offset = 0;
                    }
                    portal.row_description_sent = true;
                    return Ok(true);
                }
                let before = portal.plan.prepared_id;
                if portal.result.is_none() {
                    if let Err((code, m)) = self.ctx.refresh_plan(&mut portal.plan) {
                        return fail(stream, code, &m).await;
                    }
                }
                let after = portal.plan.prepared_id;
                self.release_if_changed(before, after);
                let portal = self
                    .portals
                    .get_mut(&msg.name)
                    .expect("portal was just read");
                let Some(prepared_id) = portal.plan.prepared_id else {
                    send_msg(stream, Bm::NoData).await?;
                    return Ok(true);
                };
                if let Some(ok) = self
                    .ctx
                    .emit_known_plan_desc(stream, &mut portal.plan)
                    .await?
                {
                    portal.row_description_sent = ok;
                    return Ok(ok);
                }
                if is_row_returning_query(&portal.plan.sql) && {
                    let mut read = true;
                    self.ctx.reg.with_shape(prepared_id, |s| {
                        read = !matches!(
                            s,
                            QueryExpr::Insert(_) | QueryExpr::Update(_) | QueryExpr::Delete(_)
                        );
                    });
                    read
                } {
                    let result =
                        match ExecutionPermit::with_scan_caller(stream.permit.as_mut(), || {
                            self.ctx.run_plan(&mut portal.plan, &portal.params, true)
                        }) {
                            Ok(r) => r,
                            Err((code, m)) => return fail(stream, code, &m).await,
                        };
                    emit_row_description_for_result(stream, self.ctx.cat(), &result).await?;
                    portal.row_description_sent = true;
                    if locking_select(&portal.plan.sql).is_none() {
                        portal.result = Some(result);
                    }
                    portal.row_offset = 0;
                    let after = portal.plan.prepared_id;
                    self.release_if_changed(Some(prepared_id), after);
                } else {
                    send_msg(stream, Bm::NoData).await?;
                }
            }
        }
        Ok(true)
    }
    async fn handle_execute<S: AsyncWrite + Unpin>(
        &mut self,
        stream: &mut ExecutionResponseWriter<S>,
        msg: ExecuteMessage,
    ) -> Result<bool, PgWireError> {
        let Some(portal) = self.portals.get_mut(&msg.portal) else {
            return fail(
                stream,
                "34000",
                &format!("portal {:?} does not exist", msg.portal),
            )
            .await;
        };
        if (portal.completed_rows.is_some() || portal.result.is_some())
            && transaction_status() == TransactionStatus::Failed
        {
            return fail(stream, "25P02", FAILED_TRANSACTION).await;
        }
        if let Some(cmd) = portal.completed_rows {
            send_msg(stream, BackendMessage::CommandComplete(cmd.tag(0))).await?;
            return Ok(true);
        }
        if let Some(metadata) = portal.metadata {
            if portal.result.is_none() {
                match self.ctx.read_metadata(metadata, portal) {
                    Ok(r) => portal.result = Some(r),
                    Err(err) => return fail(stream, classify_sqlstate(&err), &err).await,
                }
            }
        } else {
            let Some(prepared_id) = portal.plan.prepared_id else {
                send_msg(stream, BackendMessage::EmptyQueryResponse).await?;
                return Ok(true);
            };
            if portal.result.is_none() {
                if self.ctx.reg.ddl_epoch(prepared_id).is_none() {
                    return fail(stream, "26000", "prepared statement does not exist").await;
                }
                let ran = ExecutionPermit::with_scan_caller(stream.permit.as_mut(), || {
                    self.ctx.run_plan(&mut portal.plan, &portal.params, false)
                });
                let after = portal.plan.prepared_id;
                let failed = match ran {
                    Ok(r) => {
                        portal.result = Some(r);
                        portal.row_offset = 0;
                        None
                    }
                    Err(e) => Some(e),
                };
                self.release_if_changed(Some(prepared_id), after);
                if let Some((code, m)) = failed {
                    return fail(stream, code, &m).await;
                }
            }
        }
        let portal = self
            .portals
            .get_mut(&msg.portal)
            .expect("portal was just read");
        let result = portal.result.as_ref().expect("portal result populated");
        match emit_portal_execution(
            stream,
            self.ctx.cat(),
            result,
            portal.row_description_sent,
            portal.row_offset,
            msg.max_rows,
            portal.plan.result_columns.as_deref(),
        )
        .await
        {
            Ok(PortalExecution::Complete { rows }) => {
                portal.completed_rows = rows;
                portal.result = None;
                portal.row_offset = 0;
                portal.row_description_sent = false;
                Ok(true)
            }
            Ok(PortalExecution::Suspended { next_row_offset }) => {
                portal.row_offset = next_row_offset;
                portal.row_description_sent = true;
                Ok(true)
            }
            Err(err) => fail(stream, classify_sqlstate(&err), &err).await,
        }
    }
    async fn handle_close(
        &mut self,
        stream: &mut PgCommandStream,
        msg: CloseMessage,
    ) -> Result<(), PgWireError> {
        let id = match msg.target {
            DescribeTarget::Statement => self
                .stmts
                .remove(&msg.name)
                .and_then(|s| s.plan.prepared_id),
            DescribeTarget::Portal => self
                .portals
                .remove(&msg.name)
                .and_then(|p| p.plan.prepared_id),
        };
        self.release_unreferenced(id);
        send_msg(stream, BackendMessage::CloseComplete).await
    }
    async fn handle_simple_query(
        &mut self,
        stream: &mut PgCommandStream,
        logical_db: Option<&str>,
        snapshot: &mut super::replication::SyncSnapshot,
        sql: &str,
    ) -> Result<(), PgWireError> {
        let statements = pg_query_statements(sql.trim_end().trim_end_matches(';').trim_end());
        let multi = statements.len() > 1;
        let mut implicit = false;
        let (rt, auth) = self.ctx.cat();
        let control =
            move |s| run_pg_blocking(auth, || rt.execute_client_query_under_commit_policy(s));
        for statement in statements {
            let first = pg_query_body(statement)
                .unwrap_or(statement)
                .split_ascii_whitespace()
                .next()
                .unwrap_or("")
                .to_ascii_uppercase();
            if multi
                && transaction_status() == TransactionStatus::Idle
                && !matches!(
                    first.as_str(),
                    "BEGIN" | "START" | "COMMIT" | "END" | "ROLLBACK" | "ABORT"
                )
            {
                if let Err(e) = control("BEGIN") {
                    send_error(stream, "55000", &e.to_string()).await?;
                    break;
                }
                implicit = true;
            }
            if first == "BEGIN" || first == "START" {
                implicit = false;
            }
            self.handle_simple_statement(stream, logical_db, snapshot, statement)
                .await?;
            if transaction_status() == TransactionStatus::Failed {
                if implicit {
                    let _ = control("ROLLBACK");
                }
                break;
            }
            if transaction_status() == TransactionStatus::Idle {
                super::sql_session::clear_cursors();
                implicit = false;
            }
        }
        if implicit && transaction_status() == TransactionStatus::InTransaction {
            if let Err(e) = control("COMMIT") {
                send_error(stream, "55000", &e.to_string()).await?;
            }
        }
        if transaction_status() == TransactionStatus::Idle {
            super::sql_session::send_notifications(stream).await?;
        }
        send_ready(stream).await
    }
    async fn handle_simple_statement(
        &mut self,
        stream: &mut PgCommandStream,
        logical_db: Option<&str>,
        snapshot: &mut super::replication::SyncSnapshot,
        sql: &str,
    ) -> Result<(), PgWireError> {
        let catalog = self.ctx.cat();
        let (rt, auth) = catalog;
        let sql = match pg_query_body(sql) {
            Ok(body) => body,
            Err(message) => return send_error(stream, "42601", message).await,
        };
        if sql.is_empty() {
            return send_msg(stream, BackendMessage::EmptyQueryResponse).await;
        }
        let first_word = sql
            .split(|c: char| c.is_ascii_whitespace() || c == '(' || c == ';')
            .next()
            .unwrap_or("");
        let is_plain_dml = first_word.eq_ignore_ascii_case("INSERT")
            || first_word.eq_ignore_ascii_case("UPDATE")
            || first_word.eq_ignore_ascii_case("DELETE");
        if let Some(result) = recover_failed_transaction(rt, auth, sql) {
            return emit_query_outcome(stream, catalog, result).await;
        }
        if is_ro()
            && (is_plain_dml
                || crate::runtime::temporary_tables::TemporaryTables::may_create(sql)
                || (references_temporary_table(sql)
                    && crate::runtime::query_request::check_session_read_only_sql(sql, None)
                        .is_err()))
        {
            return send_error(stream, "25006", RO_WRITE_REJECTED).await;
        }
        if let Some(result) = execute_temporary(rt, auth, sql, &[]) {
            return emit_query_outcome(stream, catalog, result).await;
        }
        let expanded = if is_plain_dml {
            first_word
                .eq_ignore_ascii_case("INSERT")
                .then(|| pg_insert_columns(rt, sql))
                .flatten()
        } else {
            pg_expand_sql(rt, sql)
        };
        let sql = expanded.as_deref().unwrap_or(sql);
        if is_plain_dml {
            let result = run_pg_blocking(auth, || {
                rt.execute_client_query_under_commit_policy(sql)
                    .and_then(|r| rt.own_query_result(r))
            });
            return emit_query_outcome(stream, catalog, result).await;
        }
        if is_ro() && is_pg_publication_ddl(sql) {
            return send_error(stream, "25006", RO_WRITE_REJECTED).await;
        }
        if super::replication::publication_ddl(stream, rt, auth, sql, transaction_status()).await? {
            return Ok(());
        }
        if let Some(db) = logical_db {
            if transaction_status() == TransactionStatus::Idle {
                *snapshot = Default::default();
            }
            if first_word.eq_ignore_ascii_case("DROP_REPLICATION_SLOT")
                && (is_ro() || snapshot.read_only || rt.check_transaction_write().is_err())
            {
                return send_error(
                    stream,
                    "25006",
                    "read-only violation: cannot drop a replication slot in a read-only session or transaction",
                )
                .await;
            }
            if super::replication::command(stream, rt, auth, db, snapshot, sql).await? {
                return Ok(());
            }
        }
        if is_ro() && is_pg_copy_from(sql) {
            return send_error(
                stream,
                "25006",
                "read-only violation: cannot execute COPY FROM in a read-only session",
            )
            .await;
        }
        if super::copy_csv::handle(stream, rt, auth, sql).await?
            || self.sql_prepared_command(stream, sql).await?
            || super::sql_session::cursors(stream, rt, auth, sql).await?
            || super::sql_session::notifications(stream, sql).await?
            || super::sql_session::settings(stream, rt, sql).await?
        {
            return Ok(());
        }
        if let Some(tag) = pg_session_compat_command_tag(sql) {
            return send_msg(stream, BackendMessage::CommandComplete(tag.into())).await;
        }
        if let Some(lock) = locking_select(sql) {
            if is_ro() {
                return send_error(
                    stream,
                    "25006",
                    "read-only violation: cannot execute SELECT FOR UPDATE in a read-only session",
                )
                .await;
            }
            let result = run_pg_blocking(auth, || {
                reddb_rql::modes::parse_multi(lock.body)
                    .map_err(|e| e.to_string())
                    .and_then(|expr| {
                        exec_locking_select(rt, &expr, &lock).map_err(|e| e.to_string())
                    })
            });
            return match result {
                Ok(r) => emit_success_result(stream, catalog, &r).await,
                Err(e) => send_error(stream, classify_sqlstate(&e), &e).await,
            };
        }
        let catalog_res = execute_with_pg_auth_context(auth, || match MetadataQuery::parse(sql) {
            Some(query) if query.arity() == 0 => query.read(rt, &[]).map(Some),
            _ => translate_pg_catalog_query(rt, sql),
        });
        let query_result = match catalog_res {
            Ok(Some(result)) => own_catalog_result(rt, sql, result),
            Ok(None) => ExecutionPermit::with_scan_caller(stream.permit.as_mut(), || {
                run_pg_blocking(auth, || {
                    crate::runtime::query_request::check_session_read_only_sql(sql, None)?;
                    rt.execute_client_query_under_commit_policy(sql)
                        .and_then(|r| rt.own_query_result(r))
                })
            }),
            Err(err) => Err(err),
        };
        emit_query_outcome(stream, catalog, query_result).await
    }
    async fn sql_prepared_command(
        &mut self,
        stream: &mut PgCommandStream,
        sql: &str,
    ) -> Result<bool, PgWireError> {
        use reddb_rql::{Lexer, Token};
        let command = sql
            .split_ascii_whitespace()
            .next()
            .unwrap_or("")
            .to_ascii_uppercase();
        if !matches!(command.as_str(), "PREPARE" | "EXECUTE" | "DEALLOCATE") {
            return Ok(false);
        }
        let request = (|| -> Result<_, (&'static str, String)> {
            let invalid = || ("42601", format!("invalid {command} syntax"));
            let tokens = Lexer::new(sql)
                .tokenize()
                .map_err(|e| ("42601", e.to_string()))?;
            let (_, tokens) = tokens.split_last().ok_or_else(invalid)?;
            let [_, rest @ ..] = tokens else {
                return Err(invalid());
            };
            let rest = match rest {
                [tok, rest @ ..]
                    if command == "DEALLOCATE"
                        && matches!(&tok.token, Token::Ident(w) if w.eq_ignore_ascii_case("PREPARE")) =>
                {
                    rest
                }
                _ => rest,
            };
            let [name, rest @ ..] = rest else {
                return Err(invalid());
            };
            let name = match &name.token {
                Token::All if command == "DEALLOCATE" && rest.is_empty() => {
                    for s in std::mem::take(&mut self.stmts).into_values() {
                        self.release_unreferenced(s.plan.prepared_id);
                    }
                    return Ok(None);
                }
                tok => pg_ident_name(tok).ok_or_else(invalid)?,
            };
            match command.as_str() {
                "PREPARE" => {
                    let as_i = rest
                        .iter()
                        .position(|t| t.token == Token::As)
                        .ok_or_else(invalid)?;
                    let [first, ..] = &rest[as_i + 1..] else {
                        return Err(invalid());
                    };
                    let types = match &rest[..as_i] {
                        [] => Vec::new(),
                        [open, types @ .., close]
                            if open.token == Token::LParen
                                && close.token == Token::RParen
                                && !types.is_empty()
                                && types.len() % 2 == 1 =>
                        {
                            let mut oids = Vec::new();
                            for (i, tok) in types.iter().enumerate() {
                                if i % 2 == 1 {
                                    crate::bail_if!(tok.token != Token::Comma, invalid());
                                } else {
                                    let n = tok.token.to_string();
                                    let oid = super::parameters::declared_type_oid(&n).ok_or_else(
                                        || ("42704", format!("type {n:?} does not exist")),
                                    )?;
                                    oids.push(oid);
                                }
                            }
                            oids
                        }
                        _ => return Err(invalid()),
                    };
                    self.prepare_statement(ParseMessage {
                        statement: name,
                        query: sql[first.start.offset as usize..].to_owned(),
                        param_type_oids: types,
                    })?;
                    Ok(None)
                }
                "DEALLOCATE" if rest.is_empty() => {
                    let s = self
                        .stmts
                        .remove(&name)
                        .ok_or_else(|| ("26000", missing_prepared_statement(&name)))?;
                    self.release_unreferenced(s.plan.prepared_id);
                    Ok(None)
                }
                "EXECUTE" => {
                    let s = self
                        .stmts
                        .get_mut(&name)
                        .ok_or_else(|| ("26000", missing_prepared_statement(&name)))?;
                    let params = match rest {
                        [] if s.plan.param_type_oids.is_empty() => Vec::new(),
                        [open, first, .., close]
                            if open.token == Token::LParen && close.token == Token::RParen =>
                        {
                            sql_execute_params(
                                self.ctx.rt,
                                self.ctx.auth,
                                &sql[first.start.offset as usize..close.start.offset as usize],
                                &s.plan.param_type_oids,
                            )?
                        }
                        _ => return Err(invalid()),
                    };
                    let id = s.plan.prepared_id.ok_or_else(|| {
                        ("0A000", "EXECUTE requires a native SQL statement".into())
                    })?;
                    let res = ExecutionPermit::with_scan_caller(stream.permit.as_mut(), || {
                        self.ctx.run_plan(&mut s.plan, &params, false)
                    });
                    let after = s.plan.prepared_id;
                    self.release_if_changed(Some(id), after);
                    res.map(Some)
                }
                _ => Err(invalid()),
            }
        })();
        match request {
            Ok(Some(r)) => emit_success_result(stream, self.ctx.cat(), &r).await?,
            Ok(None) => send_msg(stream, BackendMessage::CommandComplete(command)).await?,
            Err((code, message)) => send_error(stream, code, &message).await?,
        }
        Ok(true)
    }
}

async fn run_commands(
    stream: PgStream,
    runtime: Arc<RedDBRuntime>,
    auth_context: Option<PgAuthContext>,
    logical_db: Option<&str>,
) -> Result<(), PgWireError> {
    use FrontendMessage as Fm;
    let mut stream: PgCommandStream = ExecutionResponseWriter::new(
        tokio::io::BufWriter::with_capacity(
            FRAME_KEEP,
            tokio::io::BufReader::with_capacity(FRAME_KEEP, stream),
        ),
        None,
    );
    let mut state = PgState::new(&runtime, auth_context.as_ref());
    let mut discard_until_sync = false;
    let mut snapshot = super::replication::SyncSnapshot::default();
    let notification_signal = SESSION.with(Session::notification_signal);
    let mut account = auth_context.as_ref().map(|c| c.lease.account());
    let caller = auth_context.as_ref().map_or_else(
        || crate::runtime::quota_bucket::ANONYMOUS_CALLER.to_string(),
        |c| crate::runtime::quota_bucket::user_caller(c.tenant.as_deref(), &c.username),
    );
    let mut active_txn_permit: Option<TransactionPermit> = None;
    loop {
        let input_buffered = !stream.inner.get_ref().buffer().is_empty();
        let frame = if transaction_status() == TransactionStatus::Idle && !discard_until_sync {
            super::sql_session::send_notifications(&mut stream).await?;
            if !input_buffered {
                stream.flush().await?;
            }
            let mut tag = [0];
            if input_buffered {
                if stream.read(&mut tag).await? == 0 {
                    return Ok(());
                }
                read_frame_after_tag(&mut stream, tag[0]).await
            } else {
                tokio::select! {
                    read = stream.read(&mut tag) => {
                        if read? == 0 {
                            return Ok(());
                        }
                        read_frame_after_tag(&mut stream, tag[0]).await
                    }
                    _ = notification_signal.notified() => continue,
                    () = account_ended(&mut account) => return refuse_ended_account(&mut stream).await,
                }
            }
        } else {
            if !input_buffered {
                stream.flush().await?;
            }
            tokio::select! {
                biased;
                frame = read_frame(&mut stream) => frame,
                () = account_ended(&mut account) => return refuse_ended_account(&mut stream).await,
            }
        };
        let frame = match frame {
            Ok(f) => f,
            Err(PgWireError::Eof) => return Ok(()),
            Err(e) => return Err(e),
        };
        if account.as_mut().is_some_and(|a| a.ended()) {
            return refuse_ended_account(&mut stream).await;
        }
        if discard_until_sync && !matches!(&frame, Fm::Sync | Fm::Terminate) {
            continue;
        }
        if logical_db.is_some()
            && matches!(
                &frame,
                Fm::Parse(_) | Fm::Bind(_) | Fm::Describe(_) | Fm::Execute(_) | Fm::Close(_)
            )
        {
            send_error(
                &mut stream,
                "08P01",
                "extended query protocol not supported in a replication connection",
            )
            .await?;
            discard_until_sync = true;
            continue;
        }
        if pg_frame_counts(&frame, &state.portals) {
            if let Err(m) = runtime.quota_bucket().admit(&caller) {
                reject_frame(&mut stream, &frame, "53400", &m, &mut discard_until_sync).await?;
                continue;
            }
        }
        let mut stmt_txn_permit = if pg_frame_requires_execution(&frame)
            && active_txn_permit.is_none()
        {
            match acquire_pg_transaction(&runtime).await {
                Ok(p) => p,
                Err(m) => {
                    reject_frame(&mut stream, &frame, "53000", m, &mut discard_until_sync).await?;
                    continue;
                }
            }
        } else {
            None
        };
        let mut execution_permit = if pg_frame_requires_execution(&frame) {
            let fast =
                matches!(&frame, Fm::Query(sql) if crate::server::is_trivial_scalar_sql(sql));
            match acquire_pg_execution(&runtime, fast).await {
                Ok(p) => Some(p),
                Err(m) => {
                    reject_frame(&mut stream, &frame, "53000", m, &mut discard_until_sync).await?;
                    continue;
                }
            }
        } else {
            None
        };
        match frame {
            Fm::Query(sql) => {
                for id in [
                    state.stmts.remove("").and_then(|s| s.plan.prepared_id),
                    state.portals.remove("").and_then(|p| p.plan.prepared_id),
                ] {
                    state.release_unreferenced(id);
                }
                if let Some(db) = logical_db.filter(|_| {
                    sql.split_ascii_whitespace()
                        .next()
                        .is_some_and(|s| s.eq_ignore_ascii_case("START_REPLICATION"))
                }) {
                    drop(execution_permit.take());
                    drop(stmt_txn_permit.take());
                    active_txn_permit = None;
                    if transaction_status() != TransactionStatus::Idle {
                        send_error(
                            &mut stream,
                            "25001",
                            "START_REPLICATION cannot run inside a transaction block",
                        )
                        .await?;
                        send_ready(&mut stream).await?;
                        continue;
                    }
                    tokio::select! {
                        streamed = super::replication::output::start(
                            &mut stream, &runtime, auth_context.as_ref(), db, &sql,
                        ) => streamed?,
                        () = account_ended(&mut account) => return Ok(()),
                    }
                    send_ready(&mut stream).await?;
                    continue;
                }
                stream.set_permit(execution_permit.take());
                let outcome = state
                    .handle_simple_query(&mut stream, logical_db, &mut snapshot, &sql)
                    .await;
                stream.clear_permit();
                outcome?;
            }
            Fm::Parse(msg) => {
                stream.set_permit(execution_permit.take());
                let outcome = state.handle_parse(&mut stream, msg).await;
                stream.clear_permit();
                discard_until_sync = !outcome?;
            }
            Fm::Bind(msg) => {
                discard_until_sync = !state.handle_bind(&mut stream, msg).await?;
            }
            Fm::Describe(msg) => {
                stream.set_permit(execution_permit.take());
                let outcome = state.handle_describe(&mut stream, msg).await;
                stream.clear_permit();
                discard_until_sync = !outcome?;
            }
            Fm::Execute(msg) => {
                stream.set_permit(execution_permit.take());
                let outcome = state.handle_execute(&mut stream, msg).await;
                stream.clear_permit();
                discard_until_sync = !outcome?;
                if transaction_status() == TransactionStatus::Idle {
                    super::sql_session::clear_cursors();
                }
            }
            Fm::Close(msg) => state.handle_close(&mut stream, msg).await?,
            Fm::Terminate => {
                let _ = stream.flush().await;
                return Ok(());
            }
            Fm::Flush => {
                stream.flush().await?;
                continue;
            }
            Fm::Sync => {
                discard_until_sync = false;
                let status = transaction_status();
                if status == TransactionStatus::Idle && !state.portals.is_empty() {
                    let drained: Vec<_> = state
                        .portals
                        .drain()
                        .map(|(_, p)| p.plan.prepared_id)
                        .collect();
                    for id in drained {
                        state.release_unreferenced(id);
                    }
                }
                send_msg(&mut stream, BackendMessage::ReadyForQuery(status)).await?;
            }
            Fm::PasswordMessage(_) => continue,
            other => {
                let msg = match other {
                    Fm::Unknown { tag, .. } => format!("unsupported frame tag 0x{tag:02x}"),
                    other => format!("unsupported frame {other:?}"),
                };
                send_error(&mut stream, "0A000", &msg).await?;
                send_ready(&mut stream).await?;
            }
        }
        if transaction_status() != TransactionStatus::Idle {
            if active_txn_permit.is_none() {
                active_txn_permit = stmt_txn_permit;
            }
        } else {
            active_txn_permit = None;
            drop(stmt_txn_permit);
        }
    }
}

impl PgCtx<'_> {
    fn plan_statement(
        &self,
        text: Arc<str>,
        mut param_type_oids: Vec<u32>,
    ) -> Result<PgPreparedStatement, (&'static str, String)> {
        let ddl_epoch = self.rt.ddl_epoch();
        let query = pg_prepared_body(&text).map_err(|m| ("42601", m.to_string()))?;
        let statement = crate::runtime::within_clause::inner_statement(query).unwrap_or(query);
        let (scope, query) = query.split_at(query.len() - statement.len());
        let expanded = (!references_temporary_table(query))
            .then(|| pg_expand_sql(self.rt, query))
            .flatten();
        let query = expanded.as_deref().unwrap_or(query);
        let (inferred_oids, sql) = if query.contains("::") {
            (
                infer_pg_cast_param_type_oids(query),
                rewrite_pg_parameter_casts(query),
            )
        } else {
            (Vec::new(), query.to_owned())
        };
        let sql = format!("{scope}{sql}");
        let metadata = scope
            .is_empty()
            .then(|| MetadataQuery::parse(query))
            .flatten();
        let plan = (!sql.is_empty() && metadata.is_none()).then(|| {
            let body = if sets_local_tenant(&sql) {
                "BEGIN"
            } else {
                locking_select(&sql).map_or(sql.as_str(), |lock| lock.body)
            };
            self.reg.prepare(self.rt, body)
        });
        let prepared = match plan.transpose() {
            Ok(p) => p,
            Err(err) => {
                let message = err.to_string();
                let code = if classify_sqlstate(&message) == "42P10" {
                    "42P10"
                } else {
                    "42601"
                };
                return Err((code, message));
            }
        };
        let count = metadata.map_or_else(
            || prepared.map_or(0, |q| q.parameter_count),
            MetadataQuery::arity,
        );
        if param_type_oids.len() < count {
            let fill = if metadata.is_some() {
                PgOid::Text
            } else {
                PgOid::Unknown
            }
            .as_u32();
            param_type_oids.resize(count, fill);
        }
        let unknown = PgOid::Unknown.as_u32();
        for (idx, oid) in inferred_oids {
            if let Some(slot) = param_type_oids.get_mut(idx) {
                if *slot == 0 || *slot == unknown {
                    *slot = oid;
                }
            }
        }
        let mut result_columns = metadata.and_then(MetadataQuery::describe);
        if let Some(plan) = prepared {
            execute_with_pg_auth_context(self.auth, || {
                self.reg.with_shape(plan.id, |shape| {
                    if param_type_oids
                        .iter()
                        .any(|&oid| oid == 0 || oid == unknown)
                    {
                        super::parameters::infer_param_oids(self.rt, shape, &mut param_type_oids);
                    }
                    result_columns = super::returning::describe(self.rt, shape)
                        .or_else(|| {
                            locking_select(query)?;
                            super::returning::describe_table_fields(self.rt, shape)
                        })
                        .or_else(|| {
                            super::returning::describe_parameter_projection(shape, &param_type_oids)
                        });
                })
            });
        }
        Ok(PgPreparedStatement {
            metadata,
            plan: PgPlan {
                param_type_oids: param_type_oids.into(),
                sql,
                prepared_id: prepared.map(|q| q.id),
                result_columns,
                conflict_columns: None,
                ddl_epoch,
                text,
            },
        })
    }
    fn refresh_plan(&self, plan: &mut PgPlan) -> Result<(), (&'static str, String)> {
        if plan.prepared_id.is_none() || transaction_status() == TransactionStatus::Failed {
            return Ok(());
        }
        for _ in 0..MAX_REPLANS {
            if plan.ddl_epoch == self.rt.ddl_epoch() {
                return Ok(());
            }
            let mut fresh = self
                .plan_statement(plan.text.clone(), plan.param_type_oids.to_vec())?
                .plan;
            fresh.param_type_oids = plan.param_type_oids.clone();
            let kept = self.keep_told_columns(plan, &mut fresh);
            if kept.is_ok() && fresh.ddl_epoch == self.rt.ddl_epoch() {
                *plan = fresh;
                return Ok(());
            }
            if let Some(id) = fresh.prepared_id {
                self.reg.release(id);
            }
            if fresh.ddl_epoch == self.rt.ddl_epoch() {
                return kept;
            }
        }
        Err(("XX000", NEEDS_REPLAN.to_string()))
    }
    fn keep_told_columns(
        &self,
        old: &PgPlan,
        fresh: &mut PgPlan,
    ) -> Result<(), (&'static str, String)> {
        let Some(id) = fresh.prepared_id else {
            return Ok(());
        };
        let classify = |m: String| (classify_sqlstate(&m), m);
        let same = |a: &[ColumnDescriptor], b: &[ColumnDescriptor]| {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|(x, y)| x.name == y.name && x.type_oid == y.type_oid)
        };
        let unchanged = if let Some(told) = &old.conflict_columns {
            let insert = self
                .reg
                .insert_on_conflict_do_select(id)
                .ok_or_else(|| ("26000", "prepared statement does not exist".to_string()))?;
            let now = insert_conflict_columns(self.rt, self.auth, &insert)
                .map_err(|e| classify(e.to_string()))?;
            fresh.conflict_columns = Some(told.clone());
            same(told, &now)
        } else if let Some(told) = &old.result_columns {
            let mut now = fresh.result_columns.take();
            let mut refused = None;
            if now.is_none() {
                execute_with_pg_auth_context(self.auth, || {
                    self.reg.with_shape(id, |shape| {
                        now = super::returning::describe_table_fields(self.rt, shape);
                        if now.is_none() {
                            refused = self.rt.check_query_privilege(shape).err();
                        }
                    })
                });
            }
            if let Some(message) = refused {
                return Err(classify(message));
            }
            fresh.result_columns = Some(told.clone());
            now.is_some_and(|now| same(told, &now))
        } else {
            self.reg.with_shape(id, |shape| {
                if !matches!(shape, QueryExpr::Insert(_)) {
                    fresh.result_columns = None;
                }
            });
            true
        };
        if unchanged {
            Ok(())
        } else {
            Err((
                "0A000",
                "cached plan must not change result type".to_string(),
            ))
        }
    }
    fn describe_table_fields(&self, id: PreparedId) -> Option<Vec<ColumnDescriptor>> {
        execute_with_pg_auth_context(self.auth, || {
            let mut cols = None;
            self.reg.with_shape(id, |shape| {
                cols = super::returning::describe_table_fields(self.rt, shape);
            });
            cols
        })
    }
    fn run_plan(
        &self,
        plan: &mut PgPlan,
        params: &[ParamValue],
        describe_only: bool,
    ) -> Result<OwnedQueryResult, (&'static str, String)> {
        let shared = plan.prepared_id;
        for _ in 0..MAX_REPLANS {
            let before = plan.prepared_id;
            self.refresh_plan(plan)?;
            if let Some(id) = before.filter(|_| before != shared && before != plan.prepared_id) {
                self.reg.release(id);
            }
            let id = plan
                .prepared_id
                .ok_or_else(|| ("26000", "prepared statement does not exist".to_string()))?;
            let sql = if describe_only {
                locking_select(&plan.sql).map_or(plan.sql.as_str(), |lock| lock.body)
            } else {
                plan.sql.as_str()
            };
            match self.execute_query_result(id, sql, params) {
                Err(m) if m.strip_prefix("query error: ").unwrap_or(&m) == NEEDS_REPLAN => {}
                Err(m) => return Err((classify_sqlstate(&m), m)),
                Ok(r) => return Ok(r),
            }
        }
        Err(("XX000", NEEDS_REPLAN.to_string()))
    }
    fn read_metadata(
        &self,
        query: MetadataQuery,
        portal: &PgPortal,
    ) -> Result<OwnedQueryResult, String> {
        crate::bail_if!(
            transaction_status() == TransactionStatus::Failed,
            FAILED_TRANSACTION.to_string()
        );
        execute_with_pg_auth_context(self.auth, || {
            own_catalog_result(
                self.rt,
                &portal.plan.sql,
                query.read(self.rt, &portal.params)?,
            )
        })
        .map_err(|e| e.to_string())
    }
    fn execute_query_result(
        &self,
        prepared_id: PreparedId,
        sql: &str,
        params: &[ParamValue],
    ) -> Result<OwnedQueryResult, String> {
        let (rt, auth) = self.cat();
        if let Some(res) = recover_failed_transaction(rt, auth, sql) {
            return res.map_err(|e| e.to_string());
        }
        if SESSION.try_with(Session::is_read_only).unwrap_or(false) {
            crate::bail_if!(
                locking_select(sql).is_some(),
                crate::RedDBError::read_only(
                    "cannot execute SELECT FOR UPDATE in a read-only session"
                )
                .to_string()
            );
            crate::runtime::query_request::check_session_read_only_sql(sql, None)
                .map_err(|e| e.to_string())?;
        }
        if let Some(res) = execute_temporary(rt, auth, sql, params) {
            return res.map_err(|e| e.to_string());
        }
        if sets_local_tenant(sql) {
            return execute_with_pg_auth_context(auth, || {
                rt.execute_query(sql).and_then(|r| rt.own_query_result(r))
            })
            .map_err(|e| e.to_string());
        }
        if matches!(params.len(), 1 | 3)
            && !rt.has_cluster_coordinator()
            && sql
                .trim_start()
                .get(..6)
                .is_some_and(|p| p.eq_ignore_ascii_case("select"))
            && transaction_status() != TransactionStatus::Failed
            && locking_select(sql).is_none()
            && pg_scalar_select_param_index(sql).is_none()
            && self.reg.ddl_epoch(prepared_id) == Some(rt.ddl_epoch())
        {
            let fast = run_pg_blocking(auth, || {
                let res = if params.len() == 1 {
                    let v = Value::from(params[0].clone());
                    rt.try_fast_param_indexed_lookup(sql, std::slice::from_ref(&v))
                } else {
                    let vs = [
                        Value::from(params[0].clone()),
                        Value::from(params[1].clone()),
                        Value::from(params[2].clone()),
                    ];
                    rt.try_fast_param_range_limit_lookup(sql, &vs)
                };
                res.map(|r| r.and_then(|r| rt.own_query_result(r)))
            });
            if let Some(res) = fast {
                return res.map_err(|e| e.to_string());
            }
        }
        let executor = QueryRequestExecutor::new(rt, &self.reg);
        let bound = executor
            .bind(QueryRequest::prepared(prepared_id, params.to_vec()).pinned())
            .map_err(|e| e.to_string())?;
        if let Some(lock) = locking_select(sql) {
            let expr = bound.prepared_expr().ok_or("missing locking query plan")?;
            return run_pg_blocking(auth, || exec_locking_select(rt, expr, &lock))
                .map_err(|e| e.to_string());
        }
        if pg_scalar_select_param_index(sql).is_some() {
            let values: Vec<_> = params.iter().cloned().map(Value::from).collect();
            if let Some(res) = try_execute_pg_scalar_select(sql, &values) {
                return rt.own_query_result(res).map_err(|e| e.to_string());
            }
        }
        if params.is_empty() {
            let cat = execute_with_pg_auth_context(auth, || translate_pg_catalog_query(rt, sql));
            return match cat {
                Ok(Some(res)) => own_catalog_result(rt, sql, res).map_err(|e| e.to_string()),
                Ok(None) => run_pg_blocking(auth, || {
                    if matches!(
                        bound.prepared_expr(),
                        Some(
                            QueryExpr::Function(_)
                                | QueryExpr::Table(_)
                                | QueryExpr::Graph(_)
                                | QueryExpr::Path(_)
                                | QueryExpr::Join(_)
                                | QueryExpr::Vector(_)
                                | QueryExpr::Hybrid(_)
                                | QueryExpr::Insert(_)
                                | QueryExpr::Update(_)
                                | QueryExpr::Delete(_)
                                | QueryExpr::QueueCommand(_)
                                | QueryExpr::KvCommand(_)
                                | QueryExpr::SearchCommand(_)
                                | QueryExpr::Ask(_)
                        )
                    ) {
                        executor.execute_bound(bound)
                    } else {
                        rt.execute_client_query_under_commit_policy(sql)
                            .and_then(|r| rt.own_query_result(r))
                    }
                })
                .map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
        }
        run_pg_blocking(auth, || executor.execute_bound(bound)).map_err(|e| e.to_string())
    }
}

fn own_catalog_result(
    rt: &RedDBRuntime,
    sql: &str,
    result: UnifiedResult,
) -> crate::RedDBResult<OwnedQueryResult> {
    rt.own_query_result(RuntimeQueryResult::select(
        sql.to_string(),
        QueryMode::Sql,
        "select",
        "pg-catalog",
        result,
    ))
}

fn missing_prepared_statement(name: &str) -> String {
    if name.is_empty() {
        "unnamed prepared statement does not exist".to_owned()
    } else {
        format!("prepared statement {name:?} does not exist")
    }
}

fn bind_pg_params(
    stmt: &PgPreparedStatement,
    msg: &BindMessage,
) -> Result<Vec<ParamValue>, String> {
    crate::bail_if!(
        !matches!(msg.param_format_codes.len(), 0 | 1)
            && msg.param_format_codes.len() != msg.params.len(),
        "Bind format count must be 0, 1, or match parameter count".to_string()
    );
    msg.params
        .iter()
        .enumerate()
        .map(|(idx, param)| {
            let oid = stmt
                .plan
                .param_type_oids
                .get(idx)
                .copied()
                .unwrap_or(PgOid::Unknown.as_u32());
            let format_code = match msg.param_format_codes.as_slice() {
                [] => 0,
                [format] => *format,
                formats => formats[idx],
            };
            pg_param_to_param_value(oid, format_code, param.as_deref())
        })
        .collect()
}

struct PgLockingSelect<'a> {
    body: &'a str,
    relation: Option<String>,
    nowait: bool,
}

fn locking_select(sql: &str) -> Option<PgLockingSelect<'_>> {
    use reddb_rql::lexer::{Lexer, Token};
    let sql = sql.trim().trim_end_matches(';').trim_end();
    if !sql.get(..6)?.eq_ignore_ascii_case("select")
        || !sql
            .as_bytes()
            .windows(3)
            .any(|word| word.eq_ignore_ascii_case(b"for"))
    {
        return None;
    }
    let tokens = Lexer::new(sql).tokenize().ok()?;
    let (_, mut tokens) = tokens.split_last()?;
    let nowait =
        matches!(&tokens.last()?.token, Token::Ident(word) if word.eq_ignore_ascii_case("NOWAIT"));
    if nowait {
        tokens = &tokens[..tokens.len() - 1];
    }
    let relation = match tokens {
        [rest @ .., of, name] if of.token == Token::Of => {
            let name = pg_ident_name(&name.token)?;
            tokens = rest;
            Some(name)
        }
        _ => None,
    };
    let prefix = match tokens {
        [.., prefix, no, key, strength]
            if prefix.token == Token::For
                && matches!(&no.token, Token::Ident(word) if word.eq_ignore_ascii_case("NO"))
                && key.token == Token::Key
                && strength.token == Token::Update =>
        {
            prefix
        }
        [.., prefix, strength] if prefix.token == Token::For && strength.token == Token::Update => {
            prefix
        }
        _ => return None,
    };
    Some(PgLockingSelect {
        body: &sql[..prefix.start.offset as usize],
        relation,
        nowait,
    })
}

fn references_temporary_table(sql: &str) -> bool {
    SESSION
        .try_with(|session| {
            session.temporary.get().is_some_and(|tables| {
                tables
                    .lock()
                    .expect("session temporary tables")
                    .mentions(sql)
            })
        })
        .unwrap_or(false)
}

fn exec_locking_select(
    runtime: &RedDBRuntime,
    expr: &QueryExpr,
    lock: &PgLockingSelect<'_>,
) -> crate::RedDBResult<OwnedQueryResult> {
    runtime
        .select_for_update(expr, lock.relation.as_deref(), lock.nowait)
        .and_then(|mut result| {
            result.query = lock.body.to_string();
            runtime.own_query_result(result)
        })
}

fn execute_temporary(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    sql: &str,
    params: &[ParamValue],
) -> Option<crate::RedDBResult<OwnedQueryResult>> {
    use crate::runtime::temporary_tables::TemporaryTables;
    if !TemporaryTables::may_create(sql) && !references_temporary_table(sql) {
        return None;
    }
    SESSION
        .try_with(|session| {
            let tables = session.temporary.get_or_init(Mutex::default);
            run_pg_blocking(auth_context, || {
                let values = params.iter().cloned().map(Value::from).collect::<Vec<_>>();
                tables
                    .lock()
                    .expect("session temporary tables")
                    .try_execute(runtime, sql, &values)?
                    .map(|result| runtime.own_query_result(result))
                    .transpose()
            })
            .transpose()
        })
        .ok()
        .flatten()
}

fn try_execute_pg_scalar_select(sql: &str, params: &[Value]) -> Option<RuntimeQueryResult> {
    let index = pg_scalar_select_param_index(sql)?;
    let value = params.get(index)?.clone();
    let mut result = UnifiedResult::with_columns(vec!["?column?".to_string()]);
    let mut record = UnifiedRecord::new();
    record.set("?column?", value);
    result.push(record);
    Some(RuntimeQueryResult::select(
        sql.to_string(),
        QueryMode::Sql,
        "select",
        "pg-wire",
        result,
    ))
}

fn pg_scalar_select_param_index(sql: &str) -> Option<usize> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if !trimmed.get(..7)?.eq_ignore_ascii_case("select ") {
        return None;
    }
    let body = &trimmed[7..];
    let param = if body
        .get(..5)
        .is_some_and(|s| s.eq_ignore_ascii_case("cast("))
    {
        let inner = body[5..].strip_suffix(')')?;
        let end = inner
            .as_bytes()
            .windows(4)
            .position(|s| s.eq_ignore_ascii_case(b" as "))?;
        &inner[..end]
    } else {
        body.trim()
    };
    let digits = param.strip_prefix('$')?;
    let n = digits.parse::<usize>().ok()?;
    n.checked_sub(1)
}

fn skip_pg_single_quoted_string(bytes: &[u8], mut pos: usize) -> usize {
    pos += 1;
    while pos < bytes.len() {
        if bytes[pos] == b'\'' {
            pos += 1;
            if pos < bytes.len() && bytes[pos] == b'\'' {
                pos += 1;
                continue;
            }
            break;
        }
        pos += 1;
    }
    pos
}

fn for_each_pg_param_cast(sql: &str, mut f: impl FnMut(usize, usize, usize, usize)) {
    let bytes = sql.as_bytes();
    let mut pos = 0;
    while pos < bytes.len() {
        if bytes[pos] == b'\'' {
            pos = skip_pg_single_quoted_string(bytes, pos);
            continue;
        }
        if bytes[pos] != b'$' {
            pos += 1;
            continue;
        }
        let param_start = pos;
        pos += 1;
        let digits_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if digits_start == pos {
            continue;
        }
        if pos + 2 <= bytes.len() && &bytes[pos..pos + 2] == b"::" {
            let param_end = pos;
            pos += 2;
            let type_start = pos;
            pos = pg_parameter_cast_end(bytes, pos);
            if type_start != pos {
                f(param_start, param_end, type_start, pos);
            }
        }
    }
}

pub(crate) fn rewrite_pg_parameter_casts(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0;
    for_each_pg_param_cast(sql, |param_start, param_end, _, cast_end| {
        out.push_str(&sql[cursor..param_start]);
        out.push_str(&sql[param_start..param_end]);
        cursor = cast_end;
    });
    out.push_str(&sql[cursor..]);
    out
}

pub(crate) fn infer_pg_cast_param_type_oids(sql: &str) -> Vec<(usize, u32)> {
    let mut out = Vec::new();
    for_each_pg_param_cast(sql, |param_start, param_end, type_start, cast_end| {
        if let Some(idx) = sql[param_start + 1..param_end]
            .parse::<usize>()
            .ok()
            .and_then(|i| i.checked_sub(1))
        {
            if let Some(oid) = pg_cast_type_oid(&sql[type_start..cast_end]) {
                out.push((idx, oid));
            }
        }
    });
    out
}

fn match_ascii_keyword_word(bytes: &[u8], mut pos: usize, word: &[u8]) -> Option<usize> {
    let ws_start = pos;
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
        pos += 1;
    }
    if pos == ws_start || pos + word.len() > bytes.len() {
        return None;
    }
    if !bytes[pos..pos + word.len()].eq_ignore_ascii_case(word) {
        return None;
    }
    let after = pos + word.len();
    if after < bytes.len() && (bytes[after].is_ascii_alphanumeric() || bytes[after] == b'_') {
        return None;
    }
    Some(after)
}

fn pg_parameter_cast_end(bytes: &[u8], mut pos: usize) -> usize {
    let start = pos;
    while pos < bytes.len()
        && (bytes[pos].is_ascii_alphanumeric() || matches!(bytes[pos], b'_' | b'.'))
    {
        pos += 1;
    }
    if pos == start {
        return pos;
    }
    let head = &bytes[start..pos];
    let short_head = head.rsplit(|b| *b == b'.').next().unwrap_or(head);
    if short_head.eq_ignore_ascii_case(b"double") {
        if let Some(next) = match_ascii_keyword_word(bytes, pos, b"precision") {
            pos = next;
        }
    } else if short_head.eq_ignore_ascii_case(b"character") {
        if let Some(next) = match_ascii_keyword_word(bytes, pos, b"varying") {
            pos = next;
        }
    }
    if pos < bytes.len() && bytes[pos] == b'(' {
        let mut scan = pos + 1;
        let mut saw_digit = false;
        while scan < bytes.len() {
            match bytes[scan] {
                b'0'..=b'9' => {
                    saw_digit = true;
                    scan += 1;
                }
                b',' | b' ' | b'\t' => scan += 1,
                b')' if saw_digit => {
                    pos = scan + 1;
                    break;
                }
                _ => break,
            }
        }
    }
    if short_head.eq_ignore_ascii_case(b"timestamp") || short_head.eq_ignore_ascii_case(b"time") {
        if let Some(after_q) = match_ascii_keyword_word(bytes, pos, b"with")
            .or_else(|| match_ascii_keyword_word(bytes, pos, b"without"))
        {
            if let Some(after_time) = match_ascii_keyword_word(bytes, after_q, b"time") {
                if let Some(after_zone) = match_ascii_keyword_word(bytes, after_time, b"zone") {
                    pos = after_zone;
                }
            }
        }
    }
    if bytes[pos..].starts_with(b"[]") {
        pos += 2;
    }
    pos
}

pub(super) fn pg_cast_type_oid(ty: &str) -> Option<u32> {
    let trimmed = ty.trim();
    if let Some(element) = trimmed.strip_suffix("[]") {
        return super::types::pg_array_oid(pg_cast_type_oid(element)?);
    }
    let parsed = reddb_types::SqlTypeName::parse_declared(trimmed);
    let normalized = parsed
        .name
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    let short = normalized.rsplit('.').next().unwrap_or(normalized.as_str());
    let oid = match short {
        "bool" | "boolean" => PgOid::Bool,
        "int2" | "smallint" | "smallserial" | "serial2" => PgOid::Int2,
        "int" | "int4" | "integer" | "serial" | "serial4" => PgOid::Int4,
        "int8" | "bigint" | "bigserial" | "serial8" => PgOid::Int8,
        "float4" | "real" => PgOid::Float4,
        "float" | "float8" | "double" | "double precision" | "doubleprecision" => PgOid::Float8,
        "numeric" | "decimal" => PgOid::Numeric,
        "bytea" | "blob" | "bytes" => PgOid::Bytea,
        "json" => PgOid::Json,
        "jsonb" => PgOid::Jsonb,
        "text" | "string" => PgOid::Text,
        "varchar" | "character varying" | "char" | "character" | "bpchar" => PgOid::Varchar,
        "uuid" => PgOid::Uuid,
        "date" => PgOid::Date,
        "time" | "time without time zone" | "time with time zone" | "timetz" => PgOid::Time,
        "timestamp" | "timestamp without time zone" => PgOid::Timestamp,
        "timestamptz"
        | "timestampz"
        | "timestamp with time zone"
        | "timestamp_ms"
        | "timestampms" => PgOid::TimestampTz,
        "vector" => PgOid::Vector,
        _ => return None,
    };
    Some(oid.as_u32())
}

pub(crate) fn is_row_returning_query(sql: &str) -> bool {
    let s = sql.trim_start();
    ["select", "with", "ask", "search", "vector", "hybrid"]
        .iter()
        .any(|p| s.get(..p.len()).is_some_and(|h| h.eq_ignore_ascii_case(p)))
}

fn is_ask_query(sql: &str) -> bool {
    sql.trim_start()
        .get(..3)
        .is_some_and(|h| h.eq_ignore_ascii_case("ask"))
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
        let context = super::scram::authenticate(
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

fn pg_ident_name(token: &reddb_rql::Token) -> Option<String> {
    match token {
        reddb_rql::Token::Ident(n) => Some(n.to_ascii_lowercase()),
        reddb_rql::Token::QuotedIdent(n) => Some(n.clone()),
        _ => None,
    }
}

fn pg_quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn pg_quoted_table_cols(
    rt: &RedDBRuntime,
    table: &str,
    qual: Option<&str>,
    allow_empty: bool,
) -> Option<String> {
    let contract = rt.db().collection_contract_arc(table)?;
    let cols = &contract.table_def.as_ref()?.columns;
    if !allow_empty && cols.is_empty() {
        return None;
    }
    let pfx = qual
        .map(|q| format!("{}.", pg_quote_ident(q)))
        .unwrap_or_default();
    Some(
        cols.iter()
            .map(|c| format!("{pfx}{}", pg_quote_ident(&c.name)))
            .collect::<Vec<_>>()
            .join(", "),
    )
}

fn pg_expand_sql(rt: &RedDBRuntime, sql: &str) -> Option<String> {
    pg_insert_columns(rt, sql)
        .or_else(|| pg_declared_table_star(rt, sql))
        .or_else(|| pg_qualified_wildcards(rt, sql))
}

fn pg_insert_columns(runtime: &RedDBRuntime, sql: &str) -> Option<String> {
    use reddb_rql::{Lexer, Token};
    if !sql
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("insert"))
    {
        return None;
    }
    let rest = sql[6..].trim_start();
    if let Some(after_into) = rest
        .get(..4)
        .filter(|p| p.eq_ignore_ascii_case("into"))
        .map(|_| rest[4..].trim_start())
    {
        if after_into
            .as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
        {
            let id_end = after_into
                .bytes()
                .position(|b| !(b.is_ascii_alphanumeric() || b == b'_' || b == b'.'))
                .unwrap_or(after_into.len());
            if after_into[id_end..].trim_start().starts_with('(') {
                return None;
            }
        }
    }
    let mut tokens = Lexer::new(sql);
    if tokens.next_token().ok()?.token != Token::Insert
        || tokens.next_token().ok()?.token != Token::Into
    {
        return None;
    }
    let name = pg_ident_name(&tokens.next_token().ok()?.token)?;
    let values = tokens.next_token().ok()?;
    if values.token != Token::Values {
        return None;
    }
    let columns = pg_quoted_table_cols(runtime, &name, None, true)?;
    let (prefix, suffix) = sql.split_at_checked(values.start.offset as usize)?;
    Some(format!("{prefix}({columns}) {suffix}"))
}

fn pg_declared_table_star(runtime: &RedDBRuntime, sql: &str) -> Option<String> {
    use reddb_rql::{Lexer, Token};
    if !sql.contains('*') || locking_select(sql).is_some() {
        return None;
    }
    let tokens = Lexer::new(sql).tokenize().ok()?;
    let [select, star, from, ..] = tokens.as_slice() else {
        return None;
    };
    if select.token != Token::Select || star.token != Token::Star || from.token != Token::From {
        return None;
    }
    let QueryExpr::Table(query) = reddb_rql::modes::parse_multi(sql).ok()? else {
        return None;
    };
    if !matches!(query.source, None | Some(TableSource::Name(_))) {
        return None;
    }
    let projection = pg_quoted_table_cols(runtime, &query.table, None, false)?;
    let mut expanded = sql.to_owned();
    expanded.replace_range(
        star.start.offset as usize..star.end.offset as usize,
        &projection,
    );
    Some(expanded)
}

fn pg_qualified_wildcards(runtime: &RedDBRuntime, sql: &str) -> Option<String> {
    use reddb_rql::{Lexer, Token};
    if !sql.contains('*') {
        return None;
    }
    let tokens = Lexer::new(sql).tokenize().ok()?;
    if !matches!(tokens.first()?.token, Token::Select) {
        return None;
    }
    let mut depth = 0usize;
    let mut stars = Vec::new();
    for parts in tokens.windows(5) {
        let [previous, name, dot, star, next] = parts else {
            continue;
        };
        match previous.token {
            Token::LParen => depth = depth.checked_add(1)?,
            Token::RParen => depth = depth.checked_sub(1)?,
            Token::From if depth == 0 => break,
            _ => {}
        }
        if depth != 0
            || !matches!(
                previous.token,
                Token::Select | Token::Distinct | Token::Comma
            )
            || dot.token != Token::Dot
            || star.token != Token::Star
            || !matches!(next.token, Token::Comma | Token::From)
        {
            continue;
        }
        let Some(qualifier) = pg_ident_name(&name.token) else {
            continue;
        };
        stars.push((
            name.start.offset as usize..star.end.offset as usize,
            qualifier,
        ));
    }
    if stars.is_empty() {
        return None;
    }
    let mut shape_sql = sql.to_owned();
    for (span, _) in stars.iter().rev() {
        shape_sql.replace_range(span.clone(), "1");
    }
    let syntax = locking_select(&shape_sql).map_or(shape_sql.as_str(), |lock| lock.body);
    let shape = reddb_rql::modes::parse_multi(syntax).ok()?;
    let mut nodes = vec![&shape];
    let mut inputs = Vec::new();
    while let Some(node) = nodes.pop() {
        match node {
            QueryExpr::Join(join) => nodes.extend([join.left.as_ref(), join.right.as_ref()]),
            QueryExpr::Table(t) if matches!(t.source, None | Some(TableSource::Name(_))) => {
                inputs.push(t)
            }
            _ => return None,
        }
    }
    let mut output = sql.to_owned();
    for (span, qualifier) in stars.into_iter().rev() {
        let mut matches = inputs
            .iter()
            .filter(|table| table.alias.as_ref().unwrap_or(&table.table) == &qualifier);
        let table = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        let columns = pg_quoted_table_cols(runtime, &table.table, Some(&qualifier), false)?;
        output.replace_range(span, &columns);
    }
    Some(output)
}

pub(crate) fn pg_query_body(mut sql: &str) -> Result<&str, &'static str> {
    loop {
        sql = sql.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == ';');
        if let Some(comment) = sql.strip_prefix("--") {
            sql = comment.find(['\r', '\n']).map_or("", |end| &comment[end..]);
        } else if let Some(comment) = sql.strip_prefix("/*") {
            let bytes = comment.as_bytes();
            let mut depth = 1;
            let mut pos = 0;
            while depth > 0 {
                match bytes.get(pos..pos + 2) {
                    Some(b"/*") => {
                        depth += 1;
                        pos += 2;
                    }
                    Some(b"*/") => {
                        depth -= 1;
                        pos += 2;
                    }
                    Some(_) => pos += 1,
                    None => return Err("unterminated /* comment"),
                }
            }
            sql = &comment[pos..];
        } else {
            return Ok(sql);
        }
    }
}

pub(crate) fn pg_prepared_body(sql: &str) -> Result<&str, &'static str> {
    let query = pg_query_body(sql)?;
    if !query.contains(';') {
        return Ok(query);
    }
    let statements = pg_query_statements(query);
    if let [statement] = statements.as_slice() {
        Ok(statement.trim_end())
    } else {
        Err("cannot insert multiple commands into a prepared statement")
    }
}

pub(crate) fn pg_query_statements<'a>(body: &'a str) -> Vec<&'a str> {
    let mut statements = Vec::new();
    let mut push = |slice: Option<&'a str>| {
        if let Some(stmt) = slice.filter(|s| !pg_query_body(s).is_ok_and(str::is_empty)) {
            statements.push(stmt);
        }
    };
    if body.contains(';') {
        if let Ok(tokens) = reddb_rql::Lexer::new(body).tokenize() {
            let mut start = 0;
            for token in tokens {
                if token.token == reddb_rql::Token::Semi {
                    let end = token.start.offset as usize;
                    push(body.get(start..end));
                    start = end + 1;
                }
            }
            push(body.get(start..));
        }
    }
    if statements.is_empty() {
        statements.push(body);
    }
    statements
}

const RO_WRITE_REJECTED: &str =
    "read-only violation: session is in read-only mode; write statement rejected";

async fn emit_query_outcome(
    stream: &mut PgCommandStream,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: crate::RedDBResult<OwnedQueryResult>,
) -> Result<(), PgWireError> {
    match result {
        Ok(result) => emit_success_result(stream, catalog, &result).await,
        Err(error) => {
            send_error(
                stream,
                classify_sqlstate(&error.to_string()),
                &crate::api::client_facing_message(&error),
            )
            .await
        }
    }
}

fn sql_execute_params(
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    expressions: &str,
    oids: &[u32],
) -> Result<Vec<ParamValue>, (&'static str, String)> {
    use reddb_rql::ast::SelectItem;
    let expression = reddb_rql::modes::parse_multi(&format!("SELECT {expressions}"))
        .map_err(|error| ("42601", error.to_string()))?;
    let QueryExpr::Table(mut query) = expression else {
        return Err(("42601", "EXECUTE requires scalar arguments".into()));
    };
    crate::bail_if!(
        !crate::runtime::query_exec::table_query_is_storage_free(&query)
            || query.select_items.len() != oids.len()
            || query.where_expr.is_some()
            || query.limit.is_some()
            || query.offset.is_some(),
        (
            "42601",
            "EXECUTE arguments must match the prepared parameters".into(),
        )
    );
    let labels: Vec<_> = (0..oids.len())
        .map(|index| format!("arg_{index}"))
        .collect();
    for (item, label) in query.select_items.iter_mut().zip(&labels) {
        let SelectItem::Expr { alias, .. } = item else {
            return Err(("42601", "EXECUTE requires scalar arguments".into()));
        };
        *alias = Some(label.clone());
    }
    let result = run_pg_blocking(auth, || runtime.execute_query_expr(QueryExpr::Table(query)))
        .map_err(|err| {
            let message = err.to_string();
            (classify_sqlstate(&message), message)
        })?;
    let [row] = result.result.records.as_slice() else {
        return Err(("22023", "EXECUTE arguments must produce one row".into()));
    };
    labels
        .iter()
        .zip(oids)
        .map(|(label, oid)| {
            let bytes = row.get(label).and_then(value_to_pg_wire_bytes);
            pg_param_to_param_value(*oid, 0, bytes.as_deref()).map_err(|message| ("22023", message))
        })
        .collect()
}

fn sets_local_tenant(sql: &str) -> bool {
    !matches!(
        crate::runtime::impl_core::parse_set_local_tenant(sql),
        Ok(None)
    )
}

pub(crate) fn is_reddb_set(sql: &str) -> bool {
    let mut lexer = reddb_rql::Lexer::new(sql);
    let mut word = || {
        lexer
            .next_token()
            .map(|token| token.token.to_string().to_ascii_uppercase())
            .unwrap_or_default()
    };
    if word() != "SET" {
        return false;
    }
    match word().as_str() {
        "CONFIG" | "SECRET" | "KV" => true,
        "LOCAL" => word() == "TENANT",
        _ => false,
    }
}

pub(crate) fn pg_session_compat_command_tag(sql: &str) -> Option<&'static str> {
    let lower = sql.trim().trim_end_matches(';').to_ascii_lowercase();
    if lower.starts_with("set ") && !is_reddb_set(sql) {
        return Some("SET");
    }
    None
}

pub(crate) fn parse_pg_bool_setting(value: Option<&str>) -> bool {
    value.map(str::trim).is_some_and(|raw| {
        raw.eq_ignore_ascii_case("on")
            || raw.eq_ignore_ascii_case("true")
            || raw == "1"
            || raw.eq_ignore_ascii_case("yes")
    })
}

fn is_pg_copy_from(sql: &str) -> bool {
    use reddb_rql::{Lexer, Token};
    Lexer::new(sql).tokenize().is_ok_and(|tokens| {
        tokens.first().is_some_and(|t| {
            matches!(&t.token, Token::Ident(w) if w.eq_ignore_ascii_case("COPY"))
                || t.token.to_string().eq_ignore_ascii_case("COPY")
        }) && tokens.iter().any(|t| t.token == Token::From)
    })
}

fn is_pg_publication_ddl(sql: &str) -> bool {
    use reddb_rql::{Lexer, Token};
    Lexer::new(sql).tokenize().is_ok_and(|tokens| {
        tokens
            .first()
            .is_some_and(|t| matches!(t.token, Token::Create | Token::Drop | Token::Alter))
            && tokens.iter().any(
                |t| matches!(&t.token, Token::Ident(w) if w.eq_ignore_ascii_case("PUBLICATION")),
            )
    })
}

fn col_desc(name: String, type_oid: u32) -> ColumnDescriptor {
    ColumnDescriptor {
        name,
        type_oid,
        type_size: -1,
        type_mod: -1,
        ..Default::default()
    }
}

async fn emit_insert_conflict_description(
    stream: &mut PgCommandStream,
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    insert: &InsertQuery,
) -> Result<Option<Arc<[ColumnDescriptor]>>, PgWireError> {
    match insert_conflict_columns(runtime, auth_context, insert) {
        Ok(descriptors) => {
            send_msg(stream, BackendMessage::RowDescription(descriptors.clone())).await?;
            Ok(Some(descriptors.into()))
        }
        Err(error) => {
            let message = error.to_string();
            send_error(stream, classify_sqlstate(&message), &message).await?;
            Ok(None)
        }
    }
}

fn insert_conflict_columns(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    insert: &InsertQuery,
) -> crate::RedDBResult<Vec<ColumnDescriptor>> {
    execute_with_pg_auth_context(auth_context, || {
        let clause = insert
            .on_conflict
            .as_ref()
            .expect("prepared DO SELECT has conflict clause");
        let names = runtime.validate_insert_conflict_select(insert, clause)?;
        let contract = runtime.db().collection_contract_arc(&insert.table);
        let declared = contract
            .as_deref()
            .map(|c| c.declared_columns.as_slice())
            .unwrap_or_default();
        Ok::<_, crate::RedDBError>(
            names
                .into_iter()
                .map(|name| {
                    let type_oid = match name.as_str() {
                        "rid" | "created_at" | "updated_at" => PgOid::Int8.as_u32(),
                        _ => declared
                            .iter()
                            .find(|c| c.name == name)
                            .map_or(PgOid::Text.as_u32(), |c| {
                                super::catalog_views::pg_type_oid(&c.data_type)
                            }),
                    };
                    col_desc(name, type_oid)
                })
                .collect(),
        )
    })
}

async fn emit_success_result<S: AsyncWrite + Unpin>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
) -> Result<(), PgWireError> {
    emit_result_frames(stream, catalog, result, true).await
}

async fn emit_result_frames<S: AsyncWrite + Unpin>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
    include_row_desc: bool,
) -> Result<(), PgWireError> {
    let tag = if result.statement == "ask" {
        let row = ask_query_result_to_pg_wire_row(result)
            .ok_or_else(|| PgWireError::Protocol("ASK result missing row body".to_string()))?;
        if include_row_desc {
            emit_ask_row_description(stream).await?;
        }
        send_msg(stream, BackendMessage::DataRow(row.cells)).await?;
        "SELECT 1".to_string()
    } else {
        if result_returns_rows(result) {
            if include_row_desc {
                emit_result_row_description(stream, catalog, result).await?;
            }
            emit_result_data_rows_range(stream, &result.result, 0, result.result.records.len())
                .await?;
        }
        result_command_tag(result)
    };
    send_msg(stream, BackendMessage::CommandComplete(tag)).await
}

#[derive(Debug, Clone, Copy)]
enum RowPortalCommand {
    Select,
    Insert,
    Update,
    Delete,
}

impl RowPortalCommand {
    fn tag(self, rows: usize) -> String {
        match self {
            Self::Select => format!("SELECT {rows}"),
            Self::Insert => format!("INSERT 0 {rows}"),
            Self::Update => format!("UPDATE {rows}"),
            Self::Delete => format!("DELETE {rows}"),
        }
    }
}

enum PortalExecution {
    Complete { rows: Option<RowPortalCommand> },
    Suspended { next_row_offset: usize },
}

async fn emit_portal_execution<S: AsyncWrite + Unpin>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
    row_description_sent: bool,
    row_offset: usize,
    max_rows: u32,
    result_columns: Option<&[ColumnDescriptor]>,
) -> Result<PortalExecution, String> {
    if result.statement != "ask" && result_returns_rows(result) {
        return emit_row_returning_portal_execution(
            stream,
            catalog,
            result,
            row_description_sent,
            row_offset,
            max_rows,
            result_columns,
        )
        .await;
    }
    emit_result_frames(stream, catalog, result, !row_description_sent)
        .await
        .map_err(|err| err.to_string())?;
    Ok(PortalExecution::Complete { rows: None })
}

async fn emit_row_returning_portal_execution<S: AsyncWrite + Unpin>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
    row_description_sent: bool,
    row_offset: usize,
    max_rows: u32,
    result_columns: Option<&[ColumnDescriptor]>,
) -> Result<PortalExecution, String> {
    fn to_s(err: impl std::fmt::Display) -> String {
        err.to_string()
    }
    if !row_description_sent && result_columns.is_none() && result.statement_type != "insert" {
        emit_result_row_description(stream, catalog, result)
            .await
            .map_err(to_s)?;
    }
    let remaining = result.result.records.len().saturating_sub(row_offset);
    let rows_to_emit = if max_rows == 0 {
        remaining
    } else {
        remaining.min(max_rows as usize)
    };
    if let Some(columns) = result_columns {
        let mut send = AdaptiveWireSendBuf::new();
        send.reserve_batch(rows_to_emit.saturating_mul(columns.len().saturating_mul(16).max(32)));
        for row in result
            .result
            .records
            .iter()
            .skip(row_offset)
            .take(rows_to_emit)
        {
            let fields = columns.iter().map(|col| (Some(col), row.get(&col.name)));
            super::returning::append_encoded_row(send.as_mut_vec(), fields)?;
            if send.len() >= WIRE_BUF_MAX {
                send.flush_chunk(stream).await.map_err(to_s)?;
            }
        }
        send.flush_chunk(stream).await.map_err(to_s)?;
    } else {
        emit_result_data_rows_range(stream, &result.result, row_offset, rows_to_emit)
            .await
            .map_err(to_s)?;
    }
    let next_row_offset = row_offset + rows_to_emit;
    if max_rows > 0 && rows_to_emit == max_rows as usize {
        send_msg(stream, BackendMessage::PortalSuspended)
            .await
            .map_err(to_s)?;
        Ok(PortalExecution::Suspended { next_row_offset })
    } else {
        let command = match result.statement_type {
            "insert" => RowPortalCommand::Insert,
            "update" => RowPortalCommand::Update,
            "delete" => RowPortalCommand::Delete,
            _ => RowPortalCommand::Select,
        };
        send_msg(
            stream,
            BackendMessage::CommandComplete(command.tag(rows_to_emit)),
        )
        .await
        .map_err(to_s)?;
        Ok(PortalExecution::Complete {
            rows: Some(command),
        })
    }
}

async fn emit_row_description_for_result(
    stream: &mut PgCommandStream,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &RuntimeQueryResult,
) -> Result<(), PgWireError> {
    if result.statement == "ask" {
        emit_ask_row_description(stream).await
    } else if result_returns_rows(result) {
        emit_result_row_description(stream, catalog, result).await
    } else {
        send_msg(stream, BackendMessage::NoData).await
    }
}

fn result_returns_rows(result: &RuntimeQueryResult) -> bool {
    result.statement_type == "select"
        || (!result.result.columns.is_empty()
            && matches!(
                result.statement_type,
                "insert" | "update" | "delete" | "merge"
            ))
}

fn result_command_tag(result: &RuntimeQueryResult) -> String {
    match result.statement_type {
        "select" => format!("SELECT {}", result.result.records.len()),
        "insert" => format!("INSERT 0 {}", result.affected_rows),
        "update" => format!("UPDATE {}", result.affected_rows),
        "delete" => format!("DELETE {}", result.affected_rows),
        "merge" => format!("MERGE {}", result.affected_rows),
        "create table as populated" => format!("SELECT {}", result.affected_rows),
        "rollback_to_savepoint" => "ROLLBACK".into(),
        "release_savepoint" => "RELEASE".into(),
        "set_local_tenant" | "set_config" | "set_secret" | "set_kv" => "SET".into(),
        other => other.to_uppercase(),
    }
}

fn effective_result_columns(result: &UnifiedResult) -> Cow<'_, [String]> {
    if result.columns.is_empty() {
        Cow::Owned(
            result
                .records
                .first()
                .map(|r| {
                    r.column_names()
                        .into_iter()
                        .map(|k| k.to_string())
                        .collect()
                })
                .unwrap_or_default(),
        )
    } else {
        Cow::Borrowed(&result.columns)
    }
}

pub(super) async fn emit_result_row_description<S: AsyncWrite + Unpin>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    response: &RuntimeQueryResult,
) -> Result<(), PgWireError> {
    let result = &response.result;
    if response.statement_type == "select" && result.records.is_empty() {
        let (runtime, auth) = catalog;
        let columns = execute_with_pg_auth_context(auth, || {
            let shape = reddb_rql::modes::parse_multi(&response.query).ok()?;
            let columns = super::returning::describe_table_fields(runtime, &shape)?;
            (result.columns.is_empty()
                || result
                    .columns
                    .iter()
                    .eq(columns.iter().map(|column| &column.name)))
            .then_some(columns)
        });
        if let Some(columns) = columns {
            return send_msg(stream, BackendMessage::RowDescription(columns)).await;
        }
    }
    let columns = effective_result_columns(result);
    let mut descriptors: Vec<ColumnDescriptor> = columns
        .iter()
        .enumerate()
        .map(|(index, col)| {
            let oid = result
                .records
                .iter()
                .filter_map(|row| result_column_value(row, index, col))
                .find(|value| !matches!(value, Value::Null))
                .map(PgOid::from_value)
                .unwrap_or(PgOid::Text);
            col_desc(col.clone(), oid.as_u32())
        })
        .collect();
    if response.statement == "join" && columns.iter().any(|name| name.contains('.')) {
        if let Ok(QueryExpr::Join(join)) = reddb_rql::modes::parse_multi(&response.query) {
            if join.return_items.len() == descriptors.len() {
                for (descriptor, item) in descriptors.iter_mut().zip(&join.return_items) {
                    if let reddb_rql::ast::SelectItem::Expr {
                        expr:
                            reddb_rql::ast::Expr::Column {
                                field: reddb_rql::ast::FieldRef::TableColumn { column, .. },
                                ..
                            },
                        alias: None,
                    } = item
                    {
                        descriptor.name.clone_from(column);
                    }
                }
            }
        }
    }
    send_msg(stream, BackendMessage::RowDescription(descriptors)).await
}

pub(super) async fn emit_result_data_rows_range<S: AsyncWrite + Unpin>(
    stream: &mut S,
    result: &UnifiedResult,
    row_offset: usize,
    row_count: usize,
) -> Result<(), PgWireError> {
    let columns = effective_result_columns(result);
    let mut send = AdaptiveWireSendBuf::new();
    send.reserve_batch(row_count.saturating_mul(columns.len().saturating_mul(16).max(32)));
    for record in result.records.iter().skip(row_offset).take(row_count) {
        let fields = columns
            .iter()
            .enumerate()
            .map(|(index, col)| (None, result_column_value(record, index, col)));
        super::returning::append_encoded_row(send.as_mut_vec(), fields)
            .map_err(PgWireError::Protocol)?;
        if send.len() >= WIRE_BUF_MAX {
            send.flush_chunk(stream).await?;
        }
    }
    send.flush_chunk(stream).await?;
    Ok(())
}

async fn emit_ask_row_description<S: AsyncWrite + Unpin>(
    stream: &mut S,
) -> Result<(), PgWireError> {
    let descriptors = crate::runtime::ai::pg_wire_ask_row_encoder::columns()
        .iter()
        .map(|col| col_desc(col.name.to_string(), col.oid.as_u32()))
        .collect();
    send_msg(stream, BackendMessage::RowDescription(descriptors)).await
}

fn ask_query_result_to_pg_wire_row(result: &RuntimeQueryResult) -> Option<AskRow> {
    if result.statement != "ask" {
        return None;
    }
    let ask = crate::presentation::query_result::ask_result_from_unified_result(&result.result)?;
    Some(crate::runtime::ai::pg_wire_ask_row_encoder::encode(&ask))
}

fn result_column_value<'a>(
    record: &'a UnifiedRecord,
    index: usize,
    label: &str,
) -> Option<&'a Value> {
    if record
        .columns()
        .get(index)
        .is_some_and(|name| &**name == label)
    {
        if let Some(value) = record.schema_values().get(index) {
            return Some(value);
        }
    }
    record.get(label)
}

fn transaction_status() -> TransactionStatus {
    SESSION
        .try_with(Session::status)
        .unwrap_or(TransactionStatus::Idle)
}

const FAILED_TRANSACTION: &str =
    "current transaction is aborted, commands ignored until end of transaction block";

fn recover_failed_transaction(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    sql: &str,
) -> Option<Result<OwnedQueryResult, crate::RedDBError>> {
    if transaction_status() != TransactionStatus::Failed {
        return None;
    }
    use reddb_rql::ast::TxnControl;
    let sql = match reddb_rql::modes::parse_multi(sql) {
        Ok(QueryExpr::TransactionControl(TxnControl::Commit | TxnControl::Rollback)) => "ROLLBACK",
        Ok(QueryExpr::TransactionControl(TxnControl::RollbackToSavepoint(_))) => sql,
        _ => return Some(Err(crate::RedDBError::Query(FAILED_TRANSACTION.into()))),
    };
    let result = run_pg_blocking(auth_context, || {
        runtime
            .execute_client_query(sql)
            .and_then(|result| runtime.own_query_result(result))
    });
    if result.is_ok() {
        SESSION.with(|session| session.failed.store(false, Ordering::Relaxed));
    }
    Some(result)
}

pub(super) async fn send_error<S: AsyncWrite + Unpin>(
    stream: &mut S,
    code: &str,
    message: &str,
) -> Result<(), PgWireError> {
    if transaction_status() == TransactionStatus::InTransaction {
        SESSION.with(|session| session.failed.store(true, Ordering::Relaxed));
    }
    send_msg(
        stream,
        BackendMessage::ErrorResponse {
            severity: "ERROR".into(),
            code: code.to_string(),
            message: message.to_string(),
        },
    )
    .await
}

fn definition_sqlstate(detail: &str) -> Option<&'static str> {
    let (exists, missing) = if detail.starts_with("schema ") {
        ("42P06", "3F000")
    } else if detail.starts_with("policy ") || detail.starts_with("server ") {
        ("42710", "42704")
    } else if detail.starts_with("foreign table ") {
        ("42P07", "42704")
    } else if detail.starts_with("savepoint ") {
        ("XX000", "3B001")
    } else if detail.starts_with("fdw object '") || detail.starts_with("fdw wrapper '") {
        return Some("42704");
    } else if detail.starts_with("fdw option '") {
        return Some("HV002");
    } else if detail.starts_with("view ") && detail.contains(" is not materialized") {
        return Some("0A000");
    } else {
        return None;
    };
    if detail.ends_with(" already exists") {
        Some(exists)
    } else if detail.ends_with(" does not exist") {
        Some(missing)
    } else {
        None
    }
}

pub(crate) fn classify_sqlstate(msg: &str) -> &'static str {
    if msg.starts_with("commit_uncertain: ") {
        return "XX000";
    }
    if msg.starts_with("read-only violation:") {
        return "25006";
    }
    if msg.ends_with("CREATE INDEX CONCURRENTLY cannot run inside a transaction block") {
        return "25001";
    }
    if msg.ends_with("retry CREATE INDEX CONCURRENTLY") {
        return "40001";
    }
    if msg.contains("CREATE INDEX CONCURRENTLY supports only") {
        return "0A000";
    }
    if msg.ends_with("could not obtain row lock") {
        return "55P03";
    }
    if msg.ends_with("concurrent row change during locking lookup") {
        return "40001";
    }
    if msg.ends_with("FOR UPDATE requires SELECT * on one declared table") {
        return "0A000";
    }
    let lower = msg.to_ascii_lowercase();
    if msg.contains(FAILED_TRANSACTION) {
        return "25P02";
    }
    if lower.contains("duration:query_cancelled:request_deadline") {
        return "57014";
    }
    let detail = lower.strip_prefix("query error: ").unwrap_or(&lower);
    let definition = lower.strip_prefix("not found: ").unwrap_or(detail);
    if let Some(code) = definition_sqlstate(definition) {
        code
    } else if detail.starts_with("temporary tables do not support ") {
        "0A000"
    } else if detail.starts_with("foreign key violation:") {
        "23503"
    } else if detail.starts_with("cannot insert a non-default value into identity column '")
        || detail.starts_with("cannot update identity column '")
    {
        "428C9"
    } else if detail.starts_with("identity sequence for '") && detail.ends_with("' is exhausted") {
        "2200H"
    } else if matches!(
        detail,
        "on conflict do update cannot affect a row twice"
            | "scalar subquery returned more than one row"
            | "merge command cannot affect row a second time"
    ) {
        "21000"
    } else if detail.starts_with("serialization conflict:") {
        "40001"
    } else if detail.starts_with("batch insert violates uniqueness rule '")
        || ((detail.starts_with("primary key '") || detail.starts_with("unique constraint '"))
            && detail.contains("' violated on collection '"))
        || detail.starts_with("duplicate key violates ")
        || (detail.starts_with("cannot create unique index '")
            && detail.contains(" share the same ("))
    {
        "23505"
    } else if detail.starts_with("missing required column '")
        || (detail.starts_with("column '")
            && (detail.ends_with("' cannot be null") || detail.contains("' can't be not null: ")))
        || (detail.starts_with("primary key '") && detail.contains("' requires non-null column '"))
    {
        "23502"
    } else if detail.starts_with("column '") && detail.ends_with(": check constraint violated") {
        "23514"
    } else if detail == "division by zero" {
        "22012"
    } else if detail.starts_with("numeric overflow in ")
        || detail.ends_with(" failed: numeric overflow")
    {
        "22003"
    } else if detail == "invalid regular expression" {
        "2201B"
    } else if matches!(
        detail,
        "field position must not be zero" | "character number must be positive"
    ) {
        "22023"
    } else if matches!(
        detail,
        "null character not permitted"
            | "requested character not valid for encoding"
            | "requested character too large for encoding"
    ) {
        "54000"
    } else if detail == "operator ~ requires text operands"
        || detail.starts_with("nullif cannot compare arguments of types ")
        || detail.starts_with("operator isdistinctfrom not defined for ")
        || detail.starts_with("operator isnotdistinctfrom not defined for ")
        || detail.starts_with("unary neg not defined for ")
    {
        "42883"
    } else if detail.starts_with("join aggregate column ") && detail.ends_with(" is ambiguous") {
        "42702"
    } else if detail.starts_with("join aggregate column ")
        && detail.contains(" must appear in group by")
    {
        "42803"
    } else if detail == "cannot determine type of empty array" {
        "42P18"
    } else if detail == "array function requires an array argument" {
        "42883"
    } else if detail == "multidimensional arrays are unsupported" {
        "0A000"
    } else if detail == "having requires a boolean expression"
        || detail == "where requires a boolean expression"
        || detail == "array elements have incompatible types"
        || detail.starts_with("greatest cannot compare arguments of types ")
        || detail.starts_with("least cannot compare arguments of types ")
        || lower.contains("filter requires a boolean expression")
    {
        "42804"
    } else if detail == "duplicate column in create table as" {
        "42701"
    } else if lower.contains("aggregate functions are not allowed in filter")
        || detail == "aggregate functions are not allowed in where"
        || detail.starts_with("subquery uses ungrouped column ")
    {
        "42803"
    } else if lower.contains("filter requires an aggregate function") {
        "42809"
    } else if detail.starts_with("join aggregate column ") && detail.ends_with(" does not exist") {
        "42703"
    } else if lower.contains("order by position ") && lower.contains(" is not in the select list") {
        "42P10"
    } else if detail.starts_with("function ") && detail.ends_with(" does not exist") {
        "42883"
    } else if lower.contains("not found") || lower.contains("does not exist") {
        "42P01"
    } else if lower.contains("parse") || lower.contains("expected") || lower.contains("syntax") {
        "42601"
    } else if lower.contains("already exists") {
        "42P07"
    } else if lower.contains("permission") || lower.contains("auth") {
        "28000"
    } else {
        "XX000"
    }
}

#[cfg(test)]
mod tests {
    mod redwire_parity;
    use super::*;
    use crate::api::RedDBOptions;
    use crate::auth::{AuthConfig, AuthStore, UserAttributes, UserId};
    use crate::runtime::RuntimeQueryResult;
    use crate::storage::query::unified::UnifiedResult;
    use reddb_rql::modes::QueryMode;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    type PgFrame = (u8, Vec<u8>);
    struct PgClient {
        io: tokio::io::DuplexStream,
        task: tokio::task::JoinHandle<Result<(), PgWireError>>,
    }
    impl PgClient {
        async fn connect(rt: &Arc<RedDBRuntime>) -> Self {
            Self::connect_with(
                rt,
                &[("user", "reddb")],
                Default::default(),
                Default::default(),
                64 * 1024,
            )
            .await
            .0
        }
        async fn connect_params(
            rt: &Arc<RedDBRuntime>,
            params: &[(&str, &str)],
        ) -> (Self, Vec<PgFrame>) {
            Self::connect_with(
                rt,
                params,
                Default::default(),
                Default::default(),
                64 * 1024,
            )
            .await
        }
        async fn connect_with(
            rt: &Arc<RedDBRuntime>,
            params: &[(&str, &str)],
            cfg: PgWireConfig,
            sessions: Arc<Mutex<Sessions>>,
            buf: usize,
        ) -> (Self, Vec<PgFrame>) {
            let (server, mut io) = tokio::io::duplex(buf);
            let task = tokio::spawn(handle_connection(
                server,
                Arc::clone(rt),
                Arc::new(cfg),
                None,
                sessions,
            ));
            write_startup_params(&mut io, params).await;
            let startup = read_until_ready(&mut io).await;
            (Self { io, task }, startup)
        }
        async fn connect_auth(
            rt: &Arc<RedDBRuntime>,
            params: &[(&str, &str)],
            pass: &str,
            peer: Option<std::net::IpAddr>,
        ) -> (Self, Vec<PgFrame>) {
            let (server, mut io) = tokio::io::duplex(64 * 1024);
            let task = tokio::spawn(crate::wire::admission::with_connection_peer(
                peer,
                handle_connection(
                    server,
                    Arc::clone(rt),
                    Default::default(),
                    None,
                    Default::default(),
                ),
            ));
            write_startup_params(&mut io, params).await;
            let (tag, body) = read_backend_frame(&mut io).await;
            assert_eq!(tag, b'R');
            assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 3);
            write_frontend_frame(&mut io, b'p', cstring_body(pass)).await;
            let startup = read_until_ready(&mut io).await;
            (Self { io, task }, startup)
        }
        async fn q(&mut self, sql: &str) -> Vec<PgFrame> {
            write_frontend_frame(&mut self.io, b'Q', cstring_body(sql)).await;
            read_until_ready(&mut self.io).await
        }
        async fn ok_q(&mut self, sql: &str) -> Vec<PgFrame> {
            let f = self.q(sql).await;
            assert!(!has_tag(&f, b'E'), "{sql}: {f:?}");
            f
        }
        async fn err_q(&mut self, sql: &str, code: &str) -> Vec<PgFrame> {
            let f = self.q(sql).await;
            assert_eq!(err_code(&f), Some(code), "{sql}");
            f
        }
        async fn send(&mut self, tag: u8, body: Vec<u8>) {
            write_frontend_frame(&mut self.io, tag, body).await;
        }
        async fn frame(&mut self) -> PgFrame {
            read_backend_frame(&mut self.io).await
        }
        async fn ready(&mut self) -> Vec<PgFrame> {
            read_until_ready(&mut self.io).await
        }
        async fn ex(&mut self, frames: Vec<PgFrame>) -> (String, Vec<PgFrame>) {
            exchange(&mut self.io, frames).await
        }
        async fn ex_tags(&mut self, frames: Vec<PgFrame>, want: &str) -> Vec<PgFrame> {
            let (tags, ans) = self.ex(frames).await;
            assert_eq!(tags, want);
            ans
        }
        async fn ex_err(
            &mut self,
            frames: Vec<PgFrame>,
            want_tags: &str,
            code: &str,
        ) -> Vec<PgFrame> {
            let ans = self.ex_tags(frames, want_tags).await;
            assert_eq!(err_code(&ans), Some(code));
            ans
        }
        async fn close(mut self) {
            self.send(b'X', Vec::new()).await;
            self.task.await.unwrap().unwrap();
        }
        async fn drop_wait(self) {
            drop(self.io);
            self.task.await.unwrap().unwrap();
        }
    }
    fn pf(s: &str, q: &str, oids: &[u32]) -> PgFrame {
        (b'P', parse_body(s, q, oids))
    }
    fn bf(p: &str, s: &str, params: &[Option<&[u8]>]) -> PgFrame {
        (b'B', bind_body(p, s, &[], params, &[]))
    }
    fn df(t: u8, n: &str) -> PgFrame {
        (b'D', describe_body(t, n))
    }
    fn ef(p: &str, max: u32) -> PgFrame {
        (b'E', execute_body(p, max))
    }
    fn qf(sql: &str) -> PgFrame {
        (b'Q', cstring_body(sql))
    }
    fn tags_of(frames: &[PgFrame]) -> String {
        frames.iter().map(|(t, _)| char::from(*t)).collect()
    }
    fn err_field(frames: &[PgFrame], field: u8) -> Option<&str> {
        frames
            .iter()
            .find(|(t, _)| *t == b'E')
            .and_then(|(_, b)| error_response_field(b, field))
    }
    fn err_code(frames: &[PgFrame]) -> Option<&str> {
        err_field(frames, b'C')
    }
    fn has_tag(frames: &[PgFrame], want: u8) -> bool {
        frames.iter().any(|(t, _)| *t == want)
    }
    fn has_param(frames: &[PgFrame], kv: &[u8]) -> bool {
        frames.iter().any(|(t, b)| *t == b'S' && b.as_slice() == kv)
    }
    fn col_names(body: &[u8]) -> Vec<String> {
        decode_row_description(body)
            .into_iter()
            .map(|(n, _)| n)
            .collect()
    }
    fn row_of(frames: &[PgFrame]) -> Vec<Option<Vec<u8>>> {
        decode_data_row(&frames.iter().find(|(t, _)| *t == b'D').unwrap().1)
    }
    fn cols_of(frames: &[PgFrame]) -> Vec<String> {
        col_names(&frames.iter().find(|(t, _)| *t == b'T').unwrap().1)
    }
    fn strict_auth(user: &str, pass: &str, role: Role) -> Arc<AuthStore> {
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        auth.create_user(user, pass, role).unwrap();
        auth
    }
    fn attach_policy(auth: &AuthStore, user: &str, id: &str, json: &str) {
        auth.put_policy(crate::auth::policies::Policy::from_json_str(json).unwrap())
            .unwrap();
        auth.attach_policy(
            crate::auth::store::PrincipalRef::User(UserId::platform(user)),
            id,
        )
        .unwrap();
    }
    fn pbe(stmt: &str, sql: &str, oids: &[u32], params: &[Option<&[u8]>]) -> Vec<PgFrame> {
        vec![pf(stmt, sql, oids), bf("", stmt, params), ef("", 0)]
    }
    #[test]
    fn a_broken_rule_has_the_code_of_postgresql() {
        let rt = session_runtime(&[
            "CREATE TABLE pk (id INTEGER PRIMARY KEY, v INTEGER)",
            "CREATE TABLE con (id INTEGER UNIQUE, v INTEGER)",
            "CREATE TABLE bt (id INTEGER, v INTEGER)",
            "CREATE UNIQUE INDEX bt_id ON bt (id) USING BTREE",
            "CREATE TABLE ha (id INTEGER, v INTEGER)",
            "CREATE UNIQUE INDEX ha_id ON ha (id) USING HASH",
            "CREATE TABLE twice (id INTEGER, v INTEGER)",
            "INSERT INTO twice (id, v) VALUES (1, 1), (1, 2)",
            "CREATE TABLE filled (id INTEGER, v INTEGER NOT NULL CHECK (v > 0))",
            "INSERT INTO filled (id, v) VALUES (1, 1)",
            "CREATE TABLE child (id INTEGER, p INTEGER, FOREIGN KEY (p) REFERENCES pk (id))",
            "CREATE TABLE gaps (id INTEGER, v INTEGER)",
            "INSERT INTO gaps (id) VALUES (1)",
        ]);
        let check = |sql: &str, code: &str| {
            let err = rt.execute_query(sql).expect_err(sql).to_string();
            assert_eq!(classify_sqlstate(&err), code);
        };
        for (sql, code) in [
            ("CREATE UNIQUE INDEX t ON twice (id) USING BTREE", "23505"),
            ("CREATE UNIQUE INDEX t ON twice (id) USING HASH", "23505"),
            ("INSERT INTO filled (id) VALUES (2)", "23502"),
            ("INSERT INTO filled (id, v) VALUES (2, NULL)", "23502"),
            ("UPDATE filled SET v = NULL WHERE id = 1", "23502"),
            ("INSERT INTO pk (id, v) VALUES (NULL, 1)", "23502"),
            ("INSERT INTO pk (v) VALUES (1)", "23502"),
            ("INSERT INTO child (id, p) VALUES (1, 77)", "23503"),
            ("INSERT INTO filled (id, v) VALUES (2, -1)", "23514"),
            ("UPDATE filled SET v = -1 WHERE id = 1", "23514"),
            ("ALTER TABLE gaps ALTER COLUMN v SET NOT NULL", "23502"),
            ("ALTER TABLE gaps ADD COLUMN w INTEGER NOT NULL", "23502"),
        ] {
            check(sql, code);
        }
        for table in ["pk", "con", "bt", "ha"] {
            rt.exec(&format!(
                "INSERT INTO {table} (id, v) VALUES (1, 1), (2, 2)"
            ));
            for sql in [
                format!("INSERT INTO {table} (id, v) VALUES (1, 5)"),
                format!("INSERT INTO {table} (id, v) VALUES (5, 5), (1, 5)"),
                format!("INSERT INTO {table} (id, v) VALUES (6, 5), (6, 5)"),
                format!("INSERT INTO {table} (id, v) SELECT id, v FROM twice"),
                format!("UPDATE {table} SET id = 1 WHERE id = 2"),
            ] {
                check(&sql, "23505");
            }
        }
    }
    #[test]
    fn mistakes_in_definitions_name_their_reason_and_code() {
        let rt = session_runtime(&[
            "CREATE TABLE t (id INTEGER)",
            "CREATE VIEW v AS SELECT id FROM t",
            "CREATE SCHEMA s",
            "CREATE SEQUENCE q",
        ]);
        for (sql, code, reason) in [
            (
                "CREATE VIEW v AS SELECT id FROM t",
                "42P07",
                "view v already exists",
            ),
            ("DROP VIEW nothing", "42P01", "view nothing does not exist"),
            (
                "REFRESH MATERIALIZED VIEW nothing",
                "42P01",
                "view nothing does not exist",
            ),
            (
                "REFRESH MATERIALIZED VIEW v",
                "0A000",
                "view v is not materialized",
            ),
            ("CREATE SCHEMA s", "42P06", "schema s already exists"),
            (
                "DROP SCHEMA nothing",
                "3F000",
                "schema nothing does not exist",
            ),
            ("CREATE SEQUENCE q", "42P07", "sequence q already exists"),
            (
                "DROP SEQUENCE nothing",
                "42P01",
                "sequence nothing does not exist",
            ),
            (
                "DROP POLICY nothing ON t",
                "42704",
                "policy nothing on t does not exist",
            ),
            (
                "CREATE SERVER f FOREIGN DATA WRAPPER nothing",
                "42704",
                "FDW wrapper 'nothing' is not registered",
            ),
            (
                "CREATE SERVER f FOREIGN DATA WRAPPER csv",
                "HV002",
                "FDW option 'base_path' is required",
            ),
            (
                "DROP SERVER nothing",
                "42704",
                "server nothing does not exist",
            ),
            (
                "CREATE FOREIGN TABLE f (id INTEGER) SERVER nothing",
                "42704",
                "server 'nothing'",
            ),
            (
                "DROP FOREIGN TABLE nothing",
                "42704",
                "foreign table nothing does not exist",
            ),
        ] {
            let err = rt.execute_query(sql).expect_err(sql);
            assert!(crate::api::client_facing_message(&err).contains(reason));
            assert_eq!(classify_sqlstate(&err.to_string()), code);
        }
        assert_eq!(
            classify_sqlstate("query error: savepoint nothing does not exist"),
            "3B001"
        );
    }
    #[test]
    fn stored_write_error_does_not_invite_a_repeat() {
        for detail in ["observed=0 required=1", "serialization conflict:"] {
            let error = crate::api::RedDBError::CommitUncertain {
                lsn: 7,
                detail: detail.to_string(),
            };
            assert_eq!(classify_sqlstate(&error.to_string()), "XX000");
        }
    }
    #[tokio::test]
    async fn dex_statement_description_precedes_empty_execute() {
        let rt = session_runtime(&["CREATE TABLE connector (id TEXT PRIMARY KEY, config BYTEA)"]);
        let mut pg = PgClient::connect(&rt).await;
        let q = "SELECT id, config FROM connector WHERE id = $1;";
        pg.ex_tags(vec![pf("", q, &[]), df(b'S', "")], "1tTZ").await;
        pg.ex_tags(run_statement("", &[Some(b"local")]), "2CZ")
            .await;
        pg.close().await;
    }
    #[test]
    fn prepared_body_preserves_literals_and_rejects_multiple_commands() {
        let sql = "insert into migrations (num, at) values ($1, now())";
        assert_eq!(pg_prepared_body(&format!("{sql};")).unwrap(), sql);
        assert_eq!(
            pg_prepared_body(" /* prefix */ select ';' ; -- trailing").unwrap(),
            "select ';'"
        );
        assert_eq!(pg_prepared_body("select 'é;é'").unwrap(), "select 'é;é'");
        assert!(pg_prepared_body("select 1; select 2;").is_err());
        assert!(pg_prepared_body("/* open").is_err());
    }
    #[tokio::test]
    async fn writes_wait_for_the_commit_policy_in_both_query_protocols() {
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "1"),
        ]) {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let rt = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(dir.path().join("data.rdb"))
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .unwrap(),
        );
        rt.exec("CREATE TABLE waits (id INTEGER)");
        let mut pg = PgClient::connect(&rt).await;
        let waits = |sql: &str| {
            sql.starts_with("COMMIT") || sql.starts_with("DELETE") || sql.contains("alone")
        };
        for extended in [false, true] {
            for sql in [
                "INSERT INTO waits (id) VALUES (1) /* alone */",
                "BEGIN",
                "INSERT INTO waits (id) VALUES (2)",
                "SELECT id FROM waits",
                "COMMIT",
                "DELETE FROM waits WHERE id = 2",
                "SELECT id FROM waits",
            ] {
                let frames = if extended {
                    pg.ex(pbe("", sql, &[], &[])).await.1
                } else {
                    pg.q(sql).await
                };
                let error = err_field(&frames, b'M');
                assert_eq!(error.is_some(), waits(sql));
                if let Some(error) = error {
                    assert!(error.contains("is stored on this server"));
                }
                if sql == "COMMIT" {
                    assert_eq!(frames.last().unwrap().1, b"I");
                }
            }
        }
        pg.send(b'Q', cstring_body("COPY waits FROM STDIN")).await;
        assert_eq!(pg.frame().await.0, b'G');
        pg.send(b'd', b"7\n8\n".to_vec()).await;
        pg.send(b'c', Vec::new()).await;
        let frames = pg.ready().await;
        assert_eq!(frames[0].0, b'E');
        assert!(err_field(&frames, b'M')
            .unwrap()
            .contains("is stored on this server"));
        assert_eq!(rt.exec("SELECT id FROM waits").result.records.len(), 4);
        pg.close().await;
    }
    #[tokio::test]
    async fn pg_temporary_tables_shadow_and_disappear_with_the_connection() {
        async fn ok(pg: &mut PgClient, sql: &str) -> Vec<PgFrame> {
            let mut f = pg.ok_q(sql).await;
            assert_eq!(f.pop().unwrap().0, b'Z');
            f
        }
        fn row(frames: &[PgFrame], expected: u8) {
            let rows: Vec<_> = frames.iter().filter(|(t, _)| *t == b'D').collect();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, [0, 1, 0, 0, 0, 1, expected]);
        }
        let rt = session_runtime(&[
            "CREATE TABLE shared_name (n INT)",
            "CREATE TABLE persistent_only (n INT)",
            "INSERT INTO shared_name (n) VALUES (7)",
        ]);
        let (mut a, mut b) = (PgClient::connect(&rt).await, PgClient::connect(&rt).await);
        let f = ok(&mut a, "CREATE TEMP TABLE shared_name (n INT)").await;
        assert!(f.iter().any(|(t, b)| *t == b'C' && b == b"CREATE TABLE\0"));
        ok(&mut a, "INSERT INTO SHARED_NAME VALUES (1)").await;
        row(&ok(&mut b, "SELECT n FROM shared_name").await, b'7');
        ok(
            &mut b,
            "CREATE TEMPORARY TABLE IF NOT EXISTS shared_name (n INT)",
        )
        .await;
        ok(&mut b, "INSERT INTO shared_name VALUES (2)").await;
        row(&ok(&mut a, "SELECT * FROM SHARED_NAME").await, b'1');
        row(&ok(&mut b, "SELECT n FROM shared_name").await, b'2');
        for (sql, tag, check_sql, val) in [
            (
                "CREATE TEMP TABLE copied AS SELECT * FROM shared_name",
                b"SELECT 1\0".as_slice(),
                Some("SELECT n FROM copied"),
                b'1',
            ),
            (
                "CREATE TEMP TABLE empty_copy AS SELECT n + 1 AS next_n FROM persistent_only",
                b"SELECT 0\0",
                None,
                0,
            ),
            (
                "CREATE TEMP TABLE IF NOT EXISTS copied AS SELECT 1 / 0 AS n",
                b"CREATE TABLE AS\0",
                Some("SELECT n FROM copied"),
                b'1',
            ),
            (
                "CREATE TEMP TABLE typed_null AS SELECT NULL::INT AS n;",
                b"SELECT 1\0",
                None,
                0,
            ),
        ] {
            assert_eq!(ok(&mut a, sql).await, vec![(b'C', tag.to_vec())]);
            if let Some(q) = check_sql {
                row(&ok(&mut a, q).await, val);
            } else if sql.contains("empty_copy") {
                ok(&mut a, "INSERT INTO empty_copy VALUES (4)").await;
                row(&ok(&mut a, "SELECT next_n + 1 FROM empty_copy").await, b'5');
            }
        }
        for sql in [
            "COPY shared_name FROM STDIN WITH (FORMAT csv)",
            "SELECT a.n FROM shared_name a JOIN persistent_only b ON a.n=b.n",
            "SELECT n FROM persistent_only ORDER BY (SELECT n FROM shared_name)",
        ] {
            assert_eq!(tags_of(&a.err_q(sql, "0A000").await), "EZ");
        }
        ok(&mut a, "BEGIN").await;
        let f = a.err_q("INSERT INTO shared_name VALUES (9)", "0A000").await;
        assert_eq!(tags_of(&f), "EZ");
        ok(&mut a, "ROLLBACK").await;
        row(&ok(&mut a, "SELECT n FROM shared_name").await, b'1');
        ok(&mut a, "DROP TABLE shared_name").await;
        row(&ok(&mut a, "SELECT n FROM shared_name").await, b'7');
        b.drop_wait().await;
        let mut c = PgClient::connect(&rt).await;
        row(&ok(&mut c, "SELECT n FROM shared_name").await, b'7');
        a.drop_wait().await;
        c.drop_wait().await;
    }
    #[tokio::test]
    async fn pg_transactions_are_session_scoped_and_report_failed_state() {
        let rt = session_runtime(&["CREATE TABLE session_tx (id INT)"]);
        let sessions = Arc::new(Mutex::new(Sessions::default()));
        let mut a = PgClient::connect_with(
            &rt,
            &[("user", "reddb")],
            Default::default(),
            sessions.clone(),
            8192,
        )
        .await
        .0;
        let mut b = PgClient::connect_with(
            &rt,
            &[("user", "reddb")],
            Default::default(),
            sessions,
            8192,
        )
        .await
        .0;
        async fn q(pg: &mut PgClient, sql: &str, status: u8) -> Vec<PgFrame> {
            let f = pg.q(sql).await;
            assert_eq!(f.last().unwrap(), &(b'Z', vec![status]));
            f
        }
        for c in [&mut a, &mut b] {
            assert_eq!(q(c, "BEGIN", b'T').await[0].0, b'C');
        }
        q(&mut a, "SAVEPOINT here", b'T').await;
        q(&mut a, "SELECT * FROM absent_table", b'E').await;
        assert_eq!(err_code(&q(&mut a, "SELECT 1", b'E').await), Some("25P02"));
        q(&mut a, "ROLLBACK TO SAVEPOINT here", b'T').await;
        q(&mut a, "INSERT INTO session_tx (id) VALUES (7)", b'T').await;
        q(&mut a, "ROLLBACK TO here", b'T').await;
        assert!(!has_tag(
            &q(&mut a, "SELECT id FROM session_tx", b'T').await,
            b'D'
        ));
        q(&mut a, "RELEASE SAVEPOINT here", b'T').await;
        q(&mut a, "INSERT INTO session_tx (id) VALUES (9)", b'T').await;
        a.drop_wait().await;
        q(&mut b, "ROLLBACK", b'I').await;
        assert!(!has_tag(
            &q(&mut b, "SELECT id FROM session_tx", b'I').await,
            b'D'
        ));
        b.drop_wait().await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn negotiated_backend_key_cancels_only_the_running_query() {
        use super::super::protocol::PG_CANCEL_REQUEST;
        use std::time::Duration;
        let rt = session_runtime(&[
            "CREATE TABLE cancel_test (id INT)",
            "INSERT INTO cancel_test (id) VALUES (1)",
        ]);
        let config = Arc::new(PgWireConfig::default());
        let sessions = Arc::new(Mutex::new(Sessions::default()));
        let (io, mut client) = tokio::io::duplex(4096);
        let server = tokio::spawn(handle_connection(
            io,
            rt.clone(),
            config.clone(),
            None,
            sessions.clone(),
        ));
        write_startup_version(
            &mut client,
            PG_PROTOCOL_V3_2 + 1,
            &[("user", "reddb"), ("_pq_.extra", "1")],
        )
        .await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(frames[0].0, b'v');
        assert_eq!(&frames[0].1[..4], &PG_PROTOCOL_V3_2.to_be_bytes());
        assert_eq!(&frames[0].1[4..], b"\0\0\0\x01_pq_.extra\0");
        let (_, key_data) = frames.iter().find(|(tag, _)| *tag == b'K').unwrap();
        assert_eq!(key_data.len(), 4 + 32);
        let cancel = |key: Vec<u8>| {
            let (io, mut out) = tokio::io::duplex(512);
            let handler = tokio::spawn(handle_connection(
                io,
                rt.clone(),
                config.clone(),
                None,
                sessions.clone(),
            ));
            async move {
                out.write_u32(8 + key.len() as u32).await.unwrap();
                out.write_u32(PG_CANCEL_REQUEST).await.unwrap();
                out.write_all(&key).await.unwrap();
                assert_eq!(out.read(&mut [0u8]).await.unwrap(), 0);
                handler.await.unwrap().unwrap();
            }
        };
        cancel(key_data.clone()).await;
        let (started, wait) = tokio::sync::oneshot::channel();
        let started = Mutex::new(Some(started));
        let (release, resume) = std::sync::mpsc::channel();
        let resume = Mutex::new(resume);
        rt.index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |table, _| {
                if table == "cancel_test" {
                    if let Some(sender) = started.lock().unwrap().take() {
                        sender.send(()).unwrap();
                        resume
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(10))
                            .unwrap();
                    }
                }
            })));
        write_frontend_frame(
            &mut client,
            b'Q',
            cstring_body("DELETE FROM cancel_test WHERE id = 1"),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .unwrap()
            .unwrap();
        cancel(key_data.clone()).await;
        release.send(()).unwrap();
        let frames = read_until_ready(&mut client).await;
        assert_eq!(frames[0].0, b'E');
        assert_eq!(err_code(&frames), Some("57014"));
        write_frontend_frame(
            &mut client,
            b'Q',
            cstring_body("SELECT id FROM cancel_test"),
        )
        .await;
        let frames = read_until_ready(&mut client).await;
        assert!(frames.iter().any(|(t, d)| *t == b'D' && d.ends_with(b"1")));
        drop(client);
        server.await.unwrap().unwrap();
    }
    async fn expect_auth_err(
        runtime: Arc<RedDBRuntime>,
        config: PgWireConfig,
        username: &str,
        password: Option<&str>,
        code: &str,
    ) {
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(handle_connection(
            server_io,
            runtime,
            Arc::new(config),
            None,
            Default::default(),
        ));
        write_startup_params(&mut client_io, &[("user", username)]).await;
        if let Some(password) = password {
            let (tag, body) = read_backend_frame(&mut client_io).await;
            assert_eq!(tag, b'R');
            assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 3);
            write_frontend_frame(&mut client_io, b'p', cstring_body(password)).await;
        }
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'E');
        assert_eq!(error_response_field(&body, b'C'), Some(code));
        assert_eq!(client_io.read(&mut [0u8; 1]).await.unwrap(), 0);
        server.await.unwrap().unwrap();
    }
    async fn assert_pg_password_rejected(auth: Arc<AuthStore>, username: &str, password: &str) {
        let runtime = Arc::new(RedDBRuntime::mem());
        runtime.set_auth_store(auth);
        expect_auth_err(
            runtime,
            Default::default(),
            username,
            Some(password),
            "28P01",
        )
        .await;
    }
    #[tokio::test]
    async fn response_writer_releases_execution_slot_before_socket_write() {
        let runtime = RedDBRuntime::mem();
        runtime.configure_execution_admission(1, 0, 100);
        let admission = runtime.execution_admission();
        let permit = admission.acquire().await.unwrap();
        assert_eq!(admission.active(), 1);
        let (mut server_io, mut client_io) = tokio::io::duplex(64);
        let mut writer = ExecutionResponseWriter::new(&mut server_io, Some(permit));
        writer.write_all(b"ok").await.unwrap();
        assert_eq!(admission.active(), 0);
        let mut received = [0_u8; 2];
        client_io.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"ok");
    }
    #[tokio::test]
    async fn enabled_auth_store_rejects_bad_pgwire_password_with_28p01() {
        assert_pg_password_rejected(
            strict_auth("alice", "secret", Role::Write),
            "alice",
            "wrong",
        )
        .await;
    }
    async fn pg_scram_bad_proof(
        runtime: Arc<RedDBRuntime>,
        peer: std::net::IpAddr,
        username: &str,
    ) -> (bool, String) {
        let cfg = Arc::new(PgWireConfig {
            scram_auth: true,
            ..Default::default()
        });
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(crate::wire::admission::with_connection_peer(
            Some(peer),
            async move {
                let _ = handle_connection(server_io, runtime, cfg, None, Default::default()).await;
            },
        ));
        write_startup_params(&mut client_io, &[("user", username)]).await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        if tag == b'E' {
            server.await.unwrap();
            return (
                false,
                error_response_field(&body, b'C').unwrap().to_string(),
            );
        }
        assert_eq!(tag, b'R');
        assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 10);
        let first = b"n,,n=,r=clientnonce";
        let mut initial = b"SCRAM-SHA-256\0".to_vec();
        initial.extend_from_slice(&(first.len() as i32).to_be_bytes());
        initial.extend_from_slice(first);
        write_frontend_frame(&mut client_io, b'p', initial).await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'R');
        assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 11);
        let nonce = std::str::from_utf8(&body[4..])
            .unwrap()
            .split(',')
            .find_map(|a| a.strip_prefix("r="))
            .unwrap();
        let proof = reddb_types::encoding::base64_encode(&[0; 32]);
        write_frontend_frame(
            &mut client_io,
            b'p',
            format!("c=biws,r={nonce},p={proof}").into_bytes(),
        )
        .await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'E');
        server.await.unwrap();
        (true, error_response_field(&body, b'C').unwrap().to_string())
    }
    #[tokio::test]
    async fn pgwire_scram_failures_are_guarded_before_the_sasl_exchange() {
        use crate::auth::login_guard::{
            AccountGuardConfig, LoginGuard, LoginGuardConfig, SourceBanConfig,
        };
        let auth = strict_auth("alice", "secret", Role::Write);
        let runtime = Arc::new(RedDBRuntime::mem());
        runtime.set_auth_store(auth.clone());
        let sixty = std::time::Duration::from_secs(60);
        auth.set_login_guard(LoginGuard::new(LoginGuardConfig {
            source: SourceBanConfig {
                enabled: true,
                max_retry: 2,
                ..Default::default()
            },
            account: AccountGuardConfig {
                delay_threshold: 1,
                min_delay: sixty,
                max_delay: sixty,
                ..Default::default()
            },
            ..Default::default()
        }));
        let (attacker, other): (std::net::IpAddr, std::net::IpAddr) = (
            "203.0.113.5".parse().unwrap(),
            "203.0.113.6".parse().unwrap(),
        );
        for (peer, user, saw_sasl, code) in [
            (attacker, "alice", true, "28P01"),
            (attacker, "alice", false, "53400"),
            (other, "alice", true, "28P01"),
            (attacker, "nobody", true, "28P01"),
            (attacker, "carol", false, "53400"),
            (other, "carol", true, "28P01"),
        ] {
            assert_eq!(
                pg_scram_bad_proof(runtime.clone(), peer, user).await,
                (saw_sasl, code.to_string())
            );
        }
    }
    #[tokio::test]
    async fn pgwire_cleartext_delay_refuses_before_the_hash() {
        use crate::auth::login_guard::{
            AccountDelayMode, AccountGuardConfig, LoginGuard, LoginGuardConfig,
        };
        let auth = strict_auth("alice", "secret", Role::Write);
        let runtime = Arc::new(RedDBRuntime::mem());
        runtime.set_auth_store(auth.clone());
        let sixty = std::time::Duration::from_secs(60);
        auth.set_login_guard(LoginGuard::new(LoginGuardConfig {
            account: AccountGuardConfig {
                delay_mode: AccountDelayMode::On,
                delay_threshold: 1,
                min_delay: sixty,
                max_delay: sixty,
                ..Default::default()
            },
            ..Default::default()
        }));
        expect_auth_err(
            runtime.clone(),
            Default::default(),
            "alice",
            Some("wrong"),
            "28P01",
        )
        .await;
        let hashes = auth.password_verification_count();
        expect_auth_err(
            runtime,
            Default::default(),
            "alice",
            Some("secret"),
            "53400",
        )
        .await;
        assert_eq!(auth.password_verification_count(), hashes);
    }
    #[tokio::test]
    async fn pgwire_rejects_expired_accounts() {
        let auth = strict_auth("alice", "secret", Role::Write);
        auth.set_user_attributes(
            &UserId::platform("alice"),
            UserAttributes {
                valid_until: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        assert_pg_password_rejected(auth, "alice", "secret").await;
    }
    #[tokio::test]
    async fn pgwire_rejects_accounts_at_connection_limit() {
        let auth = strict_auth("alice", "secret", Role::Write);
        let id = UserId::platform("alice");
        auth.set_user_attributes(
            &id,
            UserAttributes {
                connection_limit: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        let _held = auth.acquire_connection_lease(&id).unwrap();
        assert_pg_password_rejected(auth, "alice", "secret").await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b172_pgwire_policies_use_the_connection_address() {
        let auth = strict_auth("alice", "secret", Role::Write);
        let rt = session_runtime(&[
            "CREATE TABLE b172 (id INT, note TEXT)",
            "INSERT INTO b172 (id, note) VALUES (1, 'canary')",
        ]);
        attach_policy(
            &auth,
            "alice",
            "net",
            r#"{"id":"net","version":1,"statements":[
            {"effect":"allow","actions":["*"],"resources":["*"]},
            {"effect":"deny","actions":["select"],"resources":["table:b172"],
             "condition":{"source_ip":["127.0.0.2"]}}]}"#,
        );
        rt.set_auth_store(auth);
        for (peer, allowed) in [
            (Some("127.0.0.1"), true),
            (Some("127.0.0.2"), false),
            (None, false),
            (Some("127.0.0.1"), true),
        ] {
            let (mut pg, _) = PgClient::connect_auth(
                &rt,
                &[("user", "alice")],
                "secret",
                peer.map(|ip| ip.parse().unwrap()),
            )
            .await;
            let seen = pg
                .q("SELECT note FROM b172")
                .await
                .iter()
                .any(|(_, b)| b.windows(6).any(|p| p == b"canary"));
            assert_eq!(seen, allowed);
            pg.close().await;
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pgwire_closes_the_connections_of_a_changed_user() {
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        let rt = session_runtime(&["CREATE TABLE kept (id INT)"]);
        rt.set_auth_store(Arc::clone(&auth));
        let cases = crate::auth::store::LOGIN_ENDINGS
            .into_iter()
            .flat_map(|ending| [(ending, false), (ending, true)]);
        for ((name, end_login), in_tx) in cases {
            let _ = auth.delete_user("alice");
            auth.create_user("alice", "secret", Role::Write).unwrap();
            let (mut pg, _) =
                PgClient::connect_auth(&rt, &[("user", "alice")], "secret", None).await;
            if in_tx {
                for sql in ["BEGIN", "INSERT INTO kept (id) VALUES (1)"] {
                    pg.ok_q(sql).await;
                }
            }
            end_login(&auth);
            let (tag, body) = tokio::time::timeout(std::time::Duration::from_secs(30), pg.frame())
                .await
                .unwrap_or_else(|_| panic!("{name}"));
            assert_eq!(tag, b'E');
            assert!(String::from_utf8_lossy(&body).contains("57P01"));
            pg.task.await.unwrap().unwrap();
            assert!(rt.exec("SELECT id FROM kept").result.records.is_empty());
        }
    }
    #[tokio::test]
    async fn pgwire_password_auth_installs_statement_identity() {
        let rt = Arc::new(RedDBRuntime::mem());
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        auth.create_user_in_tenant(Some("acme"), "alice", "secret", Role::Write)
            .unwrap();
        rt.set_auth_store(auth);
        let (mut pg, _) = PgClient::connect_auth(
            &rt,
            &[("user", "alice"), ("tenant", "acme")],
            "secret",
            None,
        )
        .await;
        let frames = pg
            .q("SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_TENANT()")
            .await;
        assert_eq!(tags_of(&frames), "TDCZ");
        let cells = decode_data_row(&frames[1].1);
        assert_eq!(cells[0].as_deref(), Some(b"alice".as_slice()));
        assert_eq!(cells[1].as_deref(), Some(b"write".as_slice()));
        assert_eq!(cells[2].as_deref(), Some(b"acme".as_slice()));
        pg.close().await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn catalog_views_name_only_what_the_user_may_read() {
        const VIEWS: [(&str, &str); 6] = [
            ("pg_catalog.pg_tables", "shown"),
            ("information_schema.tables", "shown"),
            ("information_schema.columns", "shown_note"),
            ("pg_catalog.pg_indexes", "shown_index"),
            ("pg_catalog.pg_class", "shown_index"),
            ("pg_catalog.pg_attribute", "shown_note"),
        ];
        const HAS_COLUMN: &str = "SELECT count(*) FROM INFORMATION_SCHEMA.columns \
            WHERE table_schema = CURRENT_SCHEMA() AND table_name = $1 AND column_name = $2";
        let auth = strict_auth("reader", "secret", Role::Write);
        let rt = session_runtime(&[
            "CREATE TABLE shown (id INTEGER PRIMARY KEY, shown_note TEXT, denied_note TEXT)",
            "CREATE INDEX shown_index ON shown (shown_note) USING HASH",
            "CREATE TABLE hidden (id INTEGER PRIMARY KEY, hidden_note TEXT)",
            "CREATE INDEX hidden_index ON hidden (hidden_note) USING HASH",
            "CREATE POLICY every_row ON shown FOR SELECT USING (id > 0)",
            "ALTER TABLE shown ENABLE ROW LEVEL SECURITY",
        ]);
        for (user, role) in [("stranger", Role::Write), ("chief", Role::Admin)] {
            auth.create_user_in_tenant(Some("acme"), user, "secret", role)
                .unwrap();
        }
        attach_policy(
            &auth,
            "reader",
            "one-table",
            r#"{"id":"one-table","version":1,"statements":[
            {"effect":"allow","actions":["select"],"resources":["table:shown"]},
            {"effect":"deny","actions":["select"],"resources":["column:shown.denied_note"]}]}"#,
        );
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        rt.set_auth_store(auth);
        for (user, tenant, reads) in [
            ("reader", None, true),
            ("stranger", Some("acme"), false),
            ("chief", Some("acme"), false),
        ] {
            let mut startup = vec![("user", user)];
            startup.extend(tenant.map(|t| ("tenant", t)));
            let (mut pg, _) = PgClient::connect_auth(&rt, &startup, "secret", None).await;
            for extended in [false, true] {
                for (view, name) in VIEWS {
                    let seen =
                        read_as_text(&mut pg.io, &format!("SELECT * FROM {view}"), extended, &[])
                            .await;
                    let seen = seen.unwrap_or_else(|| panic!("{user}, {extended}, {view}"));
                    assert_eq!(seen.contains(name), reads);
                    assert!(!seen.contains("hidden"));
                    assert!(!seen.contains("denied_note"));
                }
                let seen = read_as_text(
                    &mut pg.io,
                    "SELECT nspname FROM pg_catalog.pg_namespace",
                    extended,
                    &[],
                )
                .await;
                assert!(seen.is_some_and(|s| s.contains("red")));
            }
            for (table, column, there) in [
                ("shown", "shown_note", reads),
                ("hidden", "hidden_note", false),
            ] {
                let seen = read_as_text(&mut pg.io, HAS_COLUMN, true, &[table, column]).await;
                assert_eq!(seen.as_deref(), Some(if there { "1" } else { "0" }));
            }
            pg.close().await;
        }
    }
    async fn read_as_text<S: AsyncRead + AsyncWrite + Unpin>(
        client: &mut S,
        sql: &str,
        extended: bool,
        params: &[&str],
    ) -> Option<String> {
        if extended {
            let params: Vec<_> = params.iter().map(|v| Some(v.as_bytes())).collect();
            for (tag, body) in pbe("", sql, &[], &params) {
                write_frontend_frame(client, tag, body).await;
            }
            write_frontend_frame(client, b'S', Vec::new()).await;
        } else {
            write_frontend_frame(client, b'Q', cstring_body(sql)).await;
        }
        let frames = read_until_ready(client).await;
        if has_tag(&frames, b'E') {
            return None;
        }
        let cells: Vec<_> = frames
            .iter()
            .filter(|(t, _)| *t == b'D')
            .flat_map(|(_, b)| decode_data_row(b))
            .flatten()
            .map(|c| String::from_utf8_lossy(&c).into_owned())
            .collect();
        Some(cells.join(" "))
    }
    #[tokio::test]
    async fn buffered_stream_flushes_replies_before_waiting_for_input() {
        let runtime = Arc::new(RedDBRuntime::mem());
        let (io, mut client) = tokio::io::duplex(8192);
        let server = tokio::spawn(handle_connection(
            tokio::io::BufStream::new(io),
            runtime,
            Default::default(),
            None,
            Default::default(),
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            write_startup(&mut client).await;
            read_until_ready(&mut client).await;
            write_frontend_frame(&mut client, b'P', parse_body("n", "SELECT 42", &[])).await;
            write_frontend_frame(&mut client, b'H', vec![]).await;
            assert_eq!(read_backend_frame(&mut client).await, (b'1', vec![]));
            write_frontend_frame(&mut client, b'S', vec![]).await;
            assert_eq!(read_backend_frame(&mut client).await, (b'Z', b"I".to_vec()));
            write_frontend_frame(&mut client, b'X', vec![]).await;
        })
        .await
        .unwrap();
        server.await.unwrap().unwrap();
    }
    #[tokio::test]
    async fn extended_query_errors_discard_the_batch_until_sync() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        let (_, f) = pg
            .ex(vec![pf("p", "SELECT $1::int", &[0]), df(b'S', "p")])
            .await;
        assert_eq!(f[1], (b't', vec![0, 1, 0, 0, 0, 23]));
        for (frame, sqlstate) in [
            (bf("", "p", &[]), "08P01"),
            (df(b'P', "missing"), "34000"),
            (ef("missing", 0), "34000"),
        ] {
            pg.ex_err(vec![frame, pf("ignored", "", &[])], "EZ", sqlstate)
                .await;
        }
        assert_eq!(tags_of(&pg.q("SELECT 1").await), "TDCZ");
        pg.close().await;
    }
    #[tokio::test]
    async fn empty_query_cycles_keep_the_session_usable() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        for sql in ["-- ping", " ; /* a /* nested */ b */ ; -- tail\r\n"] {
            assert_eq!(pg.q(sql).await, [(b'I', vec![]), (b'Z', vec![b'I'])]);
        }
        let f = pg
            .ex_tags(
                vec![
                    pf("probe", "/* valid */", &[]),
                    df(b'S', "probe"),
                    bf("p", "probe", &[]),
                    df(b'P', "p"),
                    ef("p", 0),
                ],
                "1tn2nIZ",
            )
            .await;
        assert_eq!(f[1].1, [0, 0]);
        pg.err_q("/* unfinished", "42601").await;
        assert_eq!(tags_of(&pg.q("-- health\rSELECT 1").await), "TDCZ");
        pg.close().await;
    }
    #[tokio::test]
    async fn extended_names_follow_postgres_lifetimes() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        let orig = pf("known", "SELECT $1", &[23]);
        let repl = pf("known", "SELECT $1 AS replacement", &[23]);
        pg.ex_err(vec![orig, repl.clone()], "1EZ", "42P05").await;
        let (_, f) = pg.ex(vec![df(b'S', "known")]).await;
        assert_eq!(
            decode_row_description(&f[1].1),
            vec![("?column?".into(), 23)]
        );
        let bind = bf("p", "known", &[Some(b"42")]);
        pg.ex_err(vec![bind.clone(), bind, ef("p", 0)], "2EZ", "42P03")
            .await;
        let f = pg
            .ex_tags(
                vec![
                    (b'C', describe_body(b'S', "known")),
                    repl,
                    bf("", "known", &[Some(b"7")]),
                    df(b'P', ""),
                    ef("", 0),
                ],
                "312TDCZ",
            )
            .await;
        assert_eq!(
            decode_row_description(&f[3].1),
            vec![("replacement".into(), 23)]
        );
        assert_eq!(decode_data_row(&f[4].1), vec![Some(b"7".to_vec())]);
        for reset in [b'P', b'Q'] {
            pg.send(b'P', parse_body("", "SELECT $1", &[23])).await;
            if reset == b'P' {
                let (_, f) = pg.ex(vec![pf("", "SELECT 1; SELECT 2", &[])]).await;
                assert_eq!(err_code(&f), Some("42601"));
                assert_eq!(
                    err_field(&f, b'M'),
                    Some("cannot insert multiple commands into a prepared statement")
                );
            } else {
                pg.q("SELECT 1").await;
            }
            let (_, f) = pg.ex(vec![bf("", "", &[Some(b"7")])]).await;
            assert_eq!(err_code(&f), Some("26000"));
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn extended_portal_resumes_at_exact_limit_without_replaying_rows() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        for explicit in [false, true] {
            if explicit {
                assert_eq!(
                    pg.q("BEGIN").await.last().map(|f| f.1.as_slice()),
                    Some(b"T".as_slice())
                );
            }
            for (t, b) in [
                pf("", "SELECT $1", &[23]),
                bf("", "", &[Some(b"42")]),
                ef("", 1),
            ] {
                pg.send(t, b).await;
            }
            assert_eq!(pg.frame().await, (b'1', vec![]));
            assert_eq!(pg.frame().await, (b'2', vec![]));
            let (tag, body) = pg.frame().await;
            assert_eq!(tag, b'D');
            assert_eq!(decode_data_row(&body), vec![Some(b"42".to_vec())]);
            assert_eq!(pg.frame().await, (b's', vec![]));
            if explicit {
                pg.send(b'S', vec![]).await;
                assert_eq!(pg.frame().await, (b'Z', b"T".to_vec()));
            }
            for _ in 0..2 {
                pg.send(b'E', execute_body("", 1)).await;
                assert_eq!(pg.frame().await, (b'C', b"SELECT 0\0".to_vec()));
            }
            if explicit {
                pg.q("ROLLBACK").await;
            }
            pg.send(b'S', vec![]).await;
            assert_eq!(pg.frame().await, (b'Z', b"I".to_vec()));
            pg.ex_err(vec![ef("", 1)], "EZ", "34000").await;
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn extended_parameter_projection_describes_only_on_request() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        let f = pg
            .ex_tags(pbe("", "SELECT $1", &[23], &[Some(b"42")]), "12DCZ")
            .await;
        assert_eq!(decode_data_row(&f[2].1), vec![Some(b"42".to_vec())]);
        assert_eq!(decode_command_complete(&f[3].1), "SELECT 1");
        let f = pg
            .ex_tags(
                vec![
                    df(b'S', ""),
                    (
                        b'B',
                        bind_body("", "", &[1], &[Some(&42i32.to_be_bytes())], &[1]),
                    ),
                    df(b'P', ""),
                    ef("", 0),
                ],
                "tT2TDCZ",
            )
            .await;
        assert_eq!(f[0].1, [0, 1, 0, 0, 0, 23]);
        for (i, fmt) in [(1, [0, 0]), (3, [0, 1])] {
            assert_eq!(
                decode_row_description(&f[i].1),
                vec![("?column?".to_owned(), 23)]
            );
            assert!(f[i].1.ends_with(&fmt));
        }
        assert_eq!(
            decode_data_row(&f[4].1),
            vec![Some(42i32.to_be_bytes().to_vec())]
        );
        pg.close().await;
    }
    #[tokio::test]
    async fn extended_parse_bind_execute_returns_rows() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        let f = pg
            .ex_tags(
                vec![
                    pf("", "SELECT 1 ORDER BY 2", &[]),
                    bf("", "", &[]),
                    df(b'P', ""),
                    ef("", 0),
                ],
                "EZ",
            )
            .await;
        assert!(f[0].1.windows(7).any(|field| field == b"C42P10\0"));
        let f = pg
            .ex_tags(
                vec![
                    pf("", "SELECT $1::int", &[PgOid::Int4.as_u32()]),
                    (
                        b'B',
                        bind_body("", "", &[0], &[Some(b"42".as_slice())], &[]),
                    ),
                    df(b'P', ""),
                    ef("", 0),
                ],
                "12TDCZ",
            )
            .await;
        assert_eq!(decode_row_description(&f[2].1).len(), 1);
        assert_eq!(decode_data_row(&f[3].1), vec![Some(b"42".to_vec())]);
        assert_eq!(decode_command_complete(&f[4].1), "SELECT 1");
        pg.close().await;
    }
    #[tokio::test]
    async fn failed_bind_does_not_execute_the_previous_unnamed_portal() {
        let rt = session_runtime(&["CREATE TABLE bind_rows (n INT)"]);
        let mut pg = PgClient::connect(&rt).await;
        let ins = pf(
            "",
            "INSERT INTO bind_rows (n) VALUES ($1)",
            &[PgOid::Int4.as_u32()],
        );
        pg.ex_tags(
            vec![
                ins,
                (b'B', bind_body("", "", &[0], &[Some(b" +17 ")], &[])),
                ef("", 0),
            ],
            "12CZ",
        )
        .await;
        pg.ex_err(
            vec![
                (b'B', bind_body("", "", &[0], &[Some(b"4 2")], &[])),
                ef("", 0),
            ],
            "EZ",
            "22023",
        )
        .await;
        pg.ex_err(vec![ef("", 0)], "EZ", "34000").await;
        let result = rt.exec("SELECT n FROM bind_rows");
        let [row] = result.result.records.as_slice() else {
            panic!()
        };
        assert_eq!(row.get("n"), Some(&Value::Integer(17)));
        pg.close().await;
    }
    async fn exchange(
        client: &mut tokio::io::DuplexStream,
        frames: Vec<PgFrame>,
    ) -> (String, Vec<PgFrame>) {
        for (tag, body) in frames {
            write_frontend_frame(client, tag, body).await;
        }
        write_frontend_frame(client, b'S', Vec::new()).await;
        let answer = read_until_ready(client).await;
        (tags_of(&answer), answer)
    }
    fn run_statement(name: &str, params: &[Option<&[u8]>]) -> Vec<PgFrame> {
        vec![bf("", name, params), ef("", 0)]
    }
    fn session_runtime(statements: &[&str]) -> Arc<RedDBRuntime> {
        let runtime = Arc::new(RedDBRuntime::mem());
        change(&runtime, statements);
        runtime
    }
    fn change(runtime: &RedDBRuntime, statements: &[&str]) {
        for statement in statements {
            runtime.exec(statement);
        }
    }
    #[tokio::test]
    async fn prepared_statements_run_after_other_definitions_change() {
        let rt = session_runtime(&[
            "CREATE TABLE people (id INT, name TEXT)",
            "INSERT INTO people (id, name) VALUES (1, 'ada')",
        ]);
        let mut pg = PgClient::connect(&rt).await;
        pg.ex_tags(
            vec![
                pf("read", "SELECT id, name FROM people WHERE id = $1", &[23]),
                df(b'S', "read"),
                pf(
                    "write",
                    "INSERT INTO people (id, name) VALUES ($1, 'x')",
                    &[23],
                ),
                qf("PREPARE by_sql AS SELECT name FROM people WHERE id = 1"),
            ],
            "1tT1CZ",
        )
        .await;
        pg.ready().await;
        for (round, stmt) in [
            "CREATE TABLE another (id INT)",
            "CREATE INDEX people_id ON people (id) USING HASH",
            "ALTER TABLE people ADD COLUMN age INT",
            "DROP TABLE another",
        ]
        .into_iter()
        .enumerate()
        {
            change(&rt, &[stmt]);
            for _ in 0..2 {
                let ans = pg
                    .ex_tags(run_statement("read", &[Some(b"1")]), "2DCZ")
                    .await;
                assert_eq!(
                    decode_data_row(&ans[1].1),
                    [Some(b"1".to_vec()), Some(b"ada".to_vec())]
                );
            }
            let id = (round + 10).to_string();
            pg.ex_tags(run_statement("write", &[Some(id.as_bytes())]), "2CZ")
                .await;
            assert_eq!(tags_of(&pg.q("EXECUTE by_sql").await), "TDCZ");
        }
        assert_eq!(
            rt.exec("SELECT COUNT(*) AS n FROM people").result.records[0].get("n"),
            Some(&Value::Integer(5))
        );
        pg.close().await;
    }
    #[tokio::test]
    async fn a_prepared_statement_with_other_columns_is_refused_before_it_runs() {
        let rt = session_runtime(&[
            "CREATE TABLE people (id INT, name TEXT)",
            "INSERT INTO people (id, name) VALUES (1, 'ada')",
        ]);
        let mut pg = PgClient::connect(&rt).await;
        pg.ex_tags(
            vec![
                pf(
                    "gone",
                    "DELETE FROM people WHERE id = $1 RETURNING *",
                    &[23],
                ),
                df(b'S', "gone"),
                pf("read", "SELECT name FROM people", &[]),
                df(b'S', "read"),
                pf("untold", "SELECT * FROM people", &[]),
            ],
            "1tT1tT1Z",
        )
        .await;
        change(&rt, &["ALTER TABLE people ADD COLUMN age INT"]);
        let refused = |ans: &[PgFrame]| {
            assert_eq!(
                err_field(ans, b'M'),
                Some("cached plan must not change result type")
            );
        };
        refused(
            &pg.ex_err(run_statement("gone", &[Some(b"1")]), "EZ", "0A000")
                .await,
        );
        let ans = pg.ex_tags(run_statement("untold", &[]), "2TDCZ").await;
        assert_eq!(col_names(&ans[1].1), ["id", "name", "age"]);
        pg.ex_tags(run_statement("read", &[]), "2DCZ").await;
        change(
            &rt,
            &[
                "DROP TABLE people",
                "CREATE TABLE people (id INT, name INT)",
                "INSERT INTO people (id, name) VALUES (1, 7)",
            ],
        );
        refused(&pg.ex_err(run_statement("read", &[]), "EZ", "0A000").await);
        pg.close().await;
    }
    #[tokio::test]
    async fn a_prepared_insert_tells_the_columns_of_returning_star() {
        let rt =
            session_runtime(&["CREATE TABLE people (id INT PRIMARY KEY, name TEXT, note TEXT)"]);
        let mut pg = PgClient::connect(&rt).await;
        for (stmt, runs) in [
            (
                "INSERT INTO people (id, name) VALUES ($1, $2) \
                 ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name RETURNING *",
                &[("1", "ada"), ("1", "eve")][..],
            ),
            (
                "INSERT INTO people (id, name) VALUES ($1, $2) RETURNING *",
                &[("2", "bob")],
            ),
        ] {
            for target in [b'S', b'P'] {
                for (id, name) in runs {
                    let id = if target == b'S' {
                        (*id).to_string()
                    } else {
                        format!("1{id}")
                    };
                    let mut frames =
                        run_statement("", &[Some(id.as_bytes()), Some(name.as_bytes())]);
                    frames.insert(usize::from(target == b'P'), df(target, ""));
                    frames.insert(0, pf("", stmt, &[23, 25]));
                    let ans = pg
                        .ex_tags(frames, if target == b'S' { "1tT2DCZ" } else { "12TDCZ" })
                        .await;
                    assert_eq!(cols_of(&ans), ["id", "name", "note"]);
                    assert_eq!(
                        row_of(&ans),
                        [
                            Some(id.as_bytes().to_vec()),
                            Some(name.as_bytes().to_vec()),
                            None
                        ]
                    );
                }
            }
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn a_prepared_insert_follows_the_order_of_the_new_columns() {
        let rt = session_runtime(&["CREATE TABLE pairs (a TEXT, b TEXT)"]);
        let mut pg = PgClient::connect(&rt).await;
        pg.ex(vec![pf(
            "put",
            "INSERT INTO pairs VALUES ($1, $2)",
            &[25, 25],
        )])
        .await;
        change(
            &rt,
            &["DROP TABLE pairs", "CREATE TABLE pairs (b TEXT, a TEXT)"],
        );
        pg.ex_tags(
            run_statement("put", &[Some(b"first"), Some(b"second")]),
            "2CZ",
        )
        .await;
        let rows = rt.exec("SELECT a, b FROM pairs");
        assert_eq!(rows.result.records[0].get("b"), Some(&Value::text("first")));
        assert_eq!(
            rows.result.records[0].get("a"),
            Some(&Value::text("second"))
        );
        pg.close().await;
    }
    #[tokio::test]
    async fn a_prepared_statement_runs_in_the_tenant_that_it_names() {
        let rt = session_runtime(&[
            "CREATE TABLE ten (id INT, org TEXT, val TEXT)",
            "INSERT INTO ten (id, org, val) VALUES (1, 'acme', 'A'), (2, 'globex', 'G')",
            "ALTER TABLE ten ENABLE TENANCY ON (org)",
        ]);
        let mut pg = PgClient::connect(&rt).await;
        for (tenant, id, val) in [("acme", "1", "A"), ("globex", "2", "G")] {
            let row = [id, tenant, val].map(|v| Some(v.as_bytes().to_vec()));
            let within = |s: &str| format!("WITHIN TENANT '{tenant}' {s}");
            for (stmt, params) in [
                (within("SELECT * FROM ten"), &[][..]),
                (within("SELECT * FROM ten WHERE id IN (1, 2)"), &[]),
                (
                    within("SELECT * FROM ten WHERE id = $1::int"),
                    &[Some(id.as_bytes())],
                ),
            ] {
                let mut frames = vec![pf("", &stmt, &[]), df(b'S', "")];
                frames.extend(run_statement("", params));
                let ans = pg.ex_tags(frames, "1tT2DCZ").await;
                assert_eq!(col_names(&ans[2].1), ["id", "org", "val"]);
                assert_eq!(decode_data_row(&ans[4].1), row);
            }
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn a_portal_keeps_the_rows_it_has_read() {
        let rt = session_runtime(&[
            "CREATE TABLE counted (id INT)",
            "INSERT INTO counted (id) VALUES (1), (2), (3)",
        ]);
        let mut pg = PgClient::connect(&rt).await;
        pg.q("BEGIN").await;
        pg.ex_tags(
            vec![
                pf("all", "SELECT id FROM counted ORDER BY id", &[]),
                bf("cursor", "all", &[]),
                df(b'P', "cursor"),
                ef("cursor", 1),
            ],
            "12TDsZ",
        )
        .await;
        change(&rt, &["CREATE TABLE another (id INT)"]);
        let ans = pg.ex_tags(vec![ef("cursor", 0)], "DDCZ").await;
        assert_eq!(decode_data_row(&ans[1].1), [Some(b"3".to_vec())]);
        pg.close().await;
    }
    #[test]
    fn prepared_pg_utility_statements_preserve_ddl_and_transactions() {
        let runtime = RedDBRuntime::mem();
        let ctx = PgCtx::new(&runtime, None);
        let exec = |sql: &str, params: Vec<ParamValue>| {
            let p = ctx.reg.prepare(&runtime, sql).unwrap();
            ctx.execute_query_result(p.id, sql, &params)
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
        };
        exec("CREATE TABLE pg_utilities (id INT)", vec![]);
        exec("BEGIN", vec![]);
        exec(
            "INSERT INTO pg_utilities (id) VALUES ($1)",
            vec![ParamValue::Int64(1)],
        );
        exec("SAVEPOINT before_second", vec![]);
        exec(
            "INSERT INTO pg_utilities (id) VALUES ($1)",
            vec![ParamValue::Int64(2)],
        );
        exec("ROLLBACK TO SAVEPOINT before_second", vec![]);
        exec("COMMIT", vec![]);
        let res = exec("SELECT id FROM pg_utilities", vec![]);
        assert_eq!(res.result.records.len(), 1);
        assert_eq!(res.result.records[0].get("id"), Some(&Value::Integer(1)));
        exec("DROP TABLE pg_utilities", vec![]);
        assert!(runtime
            .db()
            .store()
            .get_collection("pg_utilities")
            .is_none());
    }
    #[tokio::test]
    async fn extended_table_projection_honors_binary_bind_even_for_empty_results() {
        let rt = session_runtime(&[
            "CREATE TABLE pg_binary (id INTEGER PRIMARY KEY)",
            "INSERT INTO pg_binary (id) VALUES (42)",
        ]);
        let mut pg = PgClient::connect(&rt).await;
        let oid = PgOid::Int4.as_u32();
        pg.send(
            b'P',
            parse_body("s", "SELECT id FROM pg_binary WHERE id = $1", &[oid]),
        )
        .await;
        for id in [b"42", b"43"] {
            let f = pg
                .ex_tags(
                    vec![
                        (b'B', bind_body("", "s", &[], &[Some(id.as_slice())], &[1])),
                        df(b'P', ""),
                        ef("", 0),
                    ],
                    if id == b"42" { "12TDCZ" } else { "2TCZ" },
                )
                .await;
            let desc = if id == b"42" {
                assert_eq!(
                    decode_data_row(&f[3].1),
                    [Some(42i32.to_be_bytes().to_vec())]
                );
                &f[2].1
            } else {
                &f[1].1
            };
            assert_eq!(decode_row_description(desc), [("id".to_owned(), oid)]);
            assert!(desc.ends_with(&1i16.to_be_bytes()));
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn extended_repeated_execute_parses_prepared_shape_once() {
        let rt = session_runtime(&[
            "CREATE TABLE pg_parse_once (id INT)",
            "INSERT INTO pg_parse_once (id) VALUES (42)",
        ]);
        let mut st = PgState::new(&rt, None);
        let (mut server_io, _client_io) = tokio::io::duplex(64 * 1024);
        st.handle_parse(
            &mut server_io,
            ParseMessage {
                statement: "parse_once_stmt".into(),
                query: "SELECT id FROM pg_parse_once WHERE id = $1".into(),
                param_type_oids: vec![PgOid::Int4.as_u32()],
            },
        )
        .await
        .unwrap();
        assert_eq!(st.ctx.reg.parse_count(), 1);
        st.handle_bind(
            &mut server_io,
            BindMessage {
                portal: "parse_once_portal".into(),
                statement: "parse_once_stmt".into(),
                param_format_codes: vec![0],
                params: vec![Some(b"42".to_vec())],
                result_format_codes: vec![],
            },
        )
        .await
        .unwrap();
        let mut server_io = ExecutionResponseWriter::new(server_io, None);
        for _ in 0..2 {
            st.handle_execute(
                &mut server_io,
                ExecuteMessage {
                    portal: "parse_once_portal".into(),
                    max_rows: 0,
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(st.ctx.reg.parse_count(), 1);
    }
    #[tokio::test]
    async fn non_loopback_plaintext_refuses_cleartext_password_without_tls() {
        let runtime = Arc::new(RedDBRuntime::mem());
        runtime.set_auth_store(strict_auth("alice", "secret", Role::Write));
        let cfg = PgWireConfig {
            bind_addr: "0.0.0.0:5432".into(),
            ..Default::default()
        };
        expect_auth_err(runtime, cfg, "alice", None, "28000").await;
    }
    #[test]
    fn scalar_parameter_detection_preserves_case_whitespace_and_utf8() {
        for (sql, index) in [
            ("sElEcT $1", Some(0)),
            (" SELECT   $2 ; ", Some(1)),
            ("SeLeCt CaSt($3 As bigint)", Some(2)),
            ("SELECT $0", None),
            ("SELECT 価格 FROM t WHERE id = $1", None),
            ("SELECT $1 FROM t", None),
            ("SELECT '$1'", None),
            ("SELECT $1 + $2", None),
        ] {
            assert_eq!(pg_scalar_select_param_index(sql), index);
        }
    }
    #[test]
    fn infer_pg_cast_param_type_oids_from_parameter_casts() {
        assert_eq!(
            infer_pg_cast_param_type_oids("INSERT INTO t (id, name) VALUES ($1::int, $2::text)"),
            vec![(0, PgOid::Int4.as_u32()), (1, PgOid::Text.as_u32())]
        );
        assert_eq!(
            infer_pg_cast_param_type_oids("SEARCH SIMILAR [1.0] COLLECTION v LIMIT $1::int8"),
            vec![(0, PgOid::Int8.as_u32())]
        );
    }
    #[test]
    fn pg_session_compat_accepts_driver_setup_set_commands() {
        assert_eq!(
            pg_session_compat_command_tag("SET extra_float_digits = 3"),
            Some("SET")
        );
        assert_eq!(
            pg_session_compat_command_tag("SET application_name = 'pgjdbc'"),
            Some("SET")
        );
        assert_eq!(pg_session_compat_command_tag("SELECT 1"), None);
    }
    #[tokio::test]
    async fn set_config_changes_the_setting() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        for (n, set) in ["SET", "set", "SET /* a comment */"]
            .into_iter()
            .enumerate()
        {
            let f = pg
                .q(&format!("{set} CONFIG probe.key{n} = 'value{n}'"))
                .await;
            assert_eq!(f[0], (b'C', b"SET\0".to_vec()));
            assert!(format!("{:?}", rt.exec("SHOW CONFIG probe").result.records)
                .contains(&format!("value{n}")));
        }
        for sql in [
            "SET CONFIG probe.key",
            "SET SECRET probe.key",
            "SET /* a comment */ LOCAL TENANT 'acme'",
        ] {
            assert_eq!(pg.q(sql).await[0].0, b'E');
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn local_tenant_lasts_until_the_transaction_ends() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        for prepared in [false, true] {
            for (sql, expected) in [
                ("SET LOCAL TENANT 'acme'", "error"),
                ("BEGIN", "BEGIN"),
                ("SET LOCAL TENANT 'acme'", "SET"),
                ("SELECT CURRENT_TENANT() AS tenant", "acme"),
                ("SET LOCAL TENANT = 'globex'", "SET"),
                ("SELECT CURRENT_TENANT() AS tenant", "globex"),
                ("COMMIT", "COMMIT"),
                ("SELECT CURRENT_TENANT() AS tenant", ""),
                ("BEGIN", "BEGIN"),
                ("SET LOCAL TENANT 'acme'", "SET"),
                ("ROLLBACK", "ROLLBACK"),
                ("SELECT CURRENT_TENANT() AS tenant", ""),
                ("BEGIN", "BEGIN"),
                ("SET LOCAL TENANT 'acme'", "SET"),
                ("SET LOCAL TENANT acme", "error"),
                ("SELECT CURRENT_TENANT() AS tenant", "error"),
                ("COMMIT", "ROLLBACK"),
                ("SELECT CURRENT_TENANT() AS tenant", ""),
            ] {
                let frames = if prepared {
                    pg.ex(vec![
                        pf("", sql, &[]),
                        bf("", "", &[]),
                        df(b'P', ""),
                        ef("", 0),
                    ])
                    .await
                    .1
                } else {
                    pg.q(sql).await
                };
                let answer = frames
                    .iter()
                    .find_map(|(tag, body)| match tag {
                        b'E' => Some("error".to_owned()),
                        b'D' => Some(
                            decode_data_row(body)
                                .swap_remove(0)
                                .map(|v| String::from_utf8(v).unwrap())
                                .unwrap_or_default(),
                        ),
                        b'C' => Some(String::from_utf8_lossy(&body[..body.len() - 1]).into_owned()),
                        _ => None,
                    })
                    .unwrap_or_default();
                assert_eq!(answer, expected);
            }
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn nullable_timestamp_row_description_preserves_type_in_both_row_orders() {
        let runtime = RedDBRuntime::mem();
        let timestamp = Value::TimestampMs(1_796_650_225_123);
        for (cells, null_index) in [
            ([Value::Null, timestamp.clone()], 1),
            ([timestamp, Value::Null], 2),
        ] {
            let mut result = UnifiedResult::with_columns(vec!["last_login".into()]);
            for cell in cells {
                let mut record = UnifiedRecord::new();
                record.set("last_login", cell);
                result.push(record);
            }
            let qr = RuntimeQueryResult::select(
                "SELECT last_login FROM logins".into(),
                QueryMode::Sql,
                "select",
                "runtime",
                result,
            );
            let mut out = Vec::new();
            emit_success_result(&mut out, (&runtime, None), &qr)
                .await
                .unwrap();
            let frames = decode_frames(&out);
            assert_eq!(frames.iter().map(|(t, _)| *t).collect::<Vec<_>>(), b"TDDC");
            let columns = decode_row_description(frames[0].1);
            let idx = columns.iter().position(|(n, _)| n == "last_login").unwrap();
            assert_eq!(columns[idx].1, PgOid::TimestampTz.as_u32());
            assert_eq!(decode_data_row(frames[null_index].1)[idx], None);
            assert!(decode_data_row(frames[3 - null_index].1)[idx].is_some());
        }
    }
    #[tokio::test]
    async fn ask_success_result_uses_canonical_pg_wire_row_shape() {
        let cols = [
            "answer",
            "provider",
            "model",
            "prompt_tokens",
            "completion_tokens",
            "sources_count",
            "sources_flat",
            "citations",
            "validation",
        ];
        let mut result =
            UnifiedResult::with_columns(cols.into_iter().map(str::to_string).collect());
        let mut record = UnifiedRecord::new();
        for (k, v) in [
            ("answer", Value::text("Deploy failed [^1].")),
            ("provider", Value::text("openai")),
            ("model", Value::text("gpt-4o-mini")),
            ("prompt_tokens", Value::Integer(11)),
            ("completion_tokens", Value::Integer(7)),
            ("sources_flat", Value::Json(br#"[{"urn":"urn:reddb:row:deployments:1","kind":"row","collection":"deployments","id":"1"}]"#.to_vec())),
            ("citations", Value::Json(br#"[{"marker":1,"urn":"urn:reddb:row:deployments:1"}]"#.to_vec())),
            ("validation", Value::Json(br#"{"ok":true,"warnings":[],"errors":[]}"#.to_vec())),
        ] {
            record.set(k, v);
        }
        result.push(record);
        let qr = RuntimeQueryResult::select(
            "ASK 'why did deploy fail?'".into(),
            QueryMode::Sql,
            "ask",
            "runtime-ai",
            result,
        );
        let mut out = Vec::new();
        let rt = RedDBRuntime::mem();
        emit_success_result(&mut out, (&rt, None), &qr)
            .await
            .unwrap();
        let frames = decode_frames(&out);
        assert_eq!(frames.iter().map(|(t, _)| *t).collect::<Vec<_>>(), b"TDC");
        let expected_cols: Vec<_> = [
            ("answer", PgOid::Text),
            ("cache_hit", PgOid::Bool),
            ("citations", PgOid::Jsonb),
            ("completion_tokens", PgOid::Int8),
            ("cost_usd", PgOid::Numeric),
            ("mode", PgOid::Text),
            ("model", PgOid::Text),
            ("prompt_tokens", PgOid::Int8),
            ("provider", PgOid::Text),
            ("retry_count", PgOid::Int8),
            ("sources_flat", PgOid::Jsonb),
            ("validation", PgOid::Jsonb),
        ]
        .into_iter()
        .map(|(n, o)| (n.to_string(), o.as_u32()))
        .collect();
        assert_eq!(decode_row_description(frames[0].1), expected_cols);
        let cells = decode_data_row(frames[1].1);
        assert_eq!(cells.len(), 12);
        for (i, want) in [
            (0, b"Deploy failed [^1].".as_slice()),
            (1, b"f"),
            (4, b"0"),
            (5, b"strict"),
            (9, b"0"),
        ] {
            assert_eq!(cells[i].as_deref(), Some(want));
        }
        assert!(std::str::from_utf8(cells[10].as_deref().unwrap())
            .unwrap()
            .contains(r#""payload""#));
        assert_eq!(decode_command_complete(frames[2].1), "SELECT 1");
    }
    fn decode_frames(bytes: &[u8]) -> Vec<(u8, &[u8])> {
        let mut pos = 0;
        let mut frames = Vec::new();
        while pos < bytes.len() {
            let tag = bytes[pos];
            let len = u32::from_be_bytes(bytes[pos + 1..pos + 5].try_into().unwrap()) as usize;
            let body_end = pos + 1 + len;
            frames.push((tag, &bytes[pos + 5..body_end]));
            pos = body_end;
        }
        frames
    }
    fn decode_row_description(body: &[u8]) -> Vec<(String, u32)> {
        let count = i16::from_be_bytes([body[0], body[1]]) as usize;
        let mut pos = 2;
        let mut columns = Vec::with_capacity(count);
        for _ in 0..count {
            let end = body[pos..].iter().position(|&b| b == 0).unwrap() + pos;
            let name = std::str::from_utf8(&body[pos..end]).unwrap().to_string();
            pos = end + 7;
            let oid = u32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
            pos += 12;
            columns.push((name, oid));
        }
        columns
    }
    fn decode_data_row(body: &[u8]) -> Vec<Option<Vec<u8>>> {
        let count = i16::from_be_bytes([body[0], body[1]]) as usize;
        let mut pos = 2;
        let mut cells = Vec::with_capacity(count);
        for _ in 0..count {
            let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if len < 0 {
                cells.push(None);
            } else {
                let len = len as usize;
                cells.push(Some(body[pos..pos + len].to_vec()));
                pos += len;
            }
        }
        cells
    }
    fn decode_command_complete(body: &[u8]) -> &str {
        let nul = body.iter().position(|&b| b == 0).unwrap_or(body.len());
        std::str::from_utf8(&body[..nul]).unwrap()
    }
    async fn write_startup<W: AsyncWrite + Unpin>(stream: &mut W) {
        write_startup_params(stream, &[("user", "reddb")]).await;
    }
    async fn write_startup_params<W: AsyncWrite + Unpin>(stream: &mut W, params: &[(&str, &str)]) {
        write_startup_version(stream, super::super::protocol::PG_PROTOCOL_V3, params).await;
    }
    async fn write_startup_version<W: AsyncWrite + Unpin>(
        stream: &mut W,
        version: u32,
        params: &[(&str, &str)],
    ) {
        let mut payload = version.to_be_bytes().to_vec();
        for (name, value) in params {
            push_pg_cstring(&mut payload, name);
            push_pg_cstring(&mut payload, value);
        }
        payload.push(0);
        stream
            .write_all(&((payload.len() + 4) as u32).to_be_bytes())
            .await
            .unwrap();
        stream.write_all(&payload).await.unwrap();
    }
    fn cstring_body(value: &str) -> Vec<u8> {
        let mut out = Vec::new();
        push_pg_cstring(&mut out, value);
        out
    }
    fn error_response_field(body: &[u8], field_tag: u8) -> Option<&str> {
        let mut pos = 0;
        while pos < body.len() && body[pos] != 0 {
            let tag = body[pos];
            pos += 1;
            let end = body[pos..].iter().position(|&b| b == 0)? + pos;
            if tag == field_tag {
                return std::str::from_utf8(&body[pos..end]).ok();
            }
            pos = end + 1;
        }
        None
    }
    async fn write_frontend_frame<W: AsyncWrite + Unpin>(
        stream: &mut W,
        tag: u8,
        payload: Vec<u8>,
    ) {
        stream.write_all(&[tag]).await.unwrap();
        stream
            .write_all(&((payload.len() + 4) as u32).to_be_bytes())
            .await
            .unwrap();
        stream.write_all(&payload).await.unwrap();
    }
    async fn read_backend_frame<R: AsyncRead + Unpin>(stream: &mut R) -> PgFrame {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).await.unwrap();
        (hdr[0], body)
    }
    async fn read_until_ready<R: AsyncRead + Unpin>(stream: &mut R) -> Vec<PgFrame> {
        let mut frames = Vec::new();
        loop {
            let frame = read_backend_frame(stream).await;
            let done = frame.0 == b'Z';
            frames.push(frame);
            if done {
                return frames;
            }
        }
    }
    fn parse_body(statement: &str, query: &str, oids: &[u32]) -> Vec<u8> {
        let mut out = Vec::new();
        push_pg_cstring(&mut out, statement);
        push_pg_cstring(&mut out, query);
        out.extend_from_slice(&(oids.len() as i16).to_be_bytes());
        for oid in oids {
            out.extend_from_slice(&oid.to_be_bytes());
        }
        out
    }
    fn bind_body(
        portal: &str,
        statement: &str,
        formats: &[i16],
        params: &[Option<&[u8]>],
        result_formats: &[i16],
    ) -> Vec<u8> {
        let mut out = Vec::new();
        let push_i16s = |out: &mut Vec<u8>, s: &[i16]| {
            out.extend_from_slice(&(s.len() as i16).to_be_bytes());
            for v in s {
                out.extend_from_slice(&v.to_be_bytes());
            }
        };
        push_pg_cstring(&mut out, portal);
        push_pg_cstring(&mut out, statement);
        push_i16s(&mut out, formats);
        out.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for p in params {
            match p {
                Some(bytes) => {
                    out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    out.extend_from_slice(bytes);
                }
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        push_i16s(&mut out, result_formats);
        out
    }
    fn describe_body(target: u8, name: &str) -> Vec<u8> {
        let mut out = vec![target];
        push_pg_cstring(&mut out, name);
        out
    }
    fn execute_body(portal: &str, max_rows: u32) -> Vec<u8> {
        let mut out = Vec::new();
        push_pg_cstring(&mut out, portal);
        out.extend_from_slice(&max_rows.to_be_bytes());
        out
    }
    fn push_pg_cstring(out: &mut Vec<u8>, value: &str) {
        out.extend_from_slice(value.as_bytes());
        out.push(0);
    }
    #[tokio::test]
    async fn buffered_pgwire_emits_500_rows_intact() {
        let rt = session_runtime(&["CREATE TABLE pg_buf_rows (id BIGINT PRIMARY KEY, v INTEGER)"]);
        let vals = (1..=500)
            .map(|i| format!("({i}, {})", i * 10))
            .collect::<Vec<_>>()
            .join(", ");
        rt.exec(&format!("INSERT INTO pg_buf_rows (id, v) VALUES {vals}"));
        let (mut pg, _) = PgClient::connect_with(
            &rt,
            &[("user", "reddb")],
            Default::default(),
            Default::default(),
            256 * 1024,
        )
        .await;
        let frames = pg.q("SELECT id, v FROM pg_buf_rows ORDER BY id").await;
        assert_eq!(frames.iter().filter(|(t, _)| *t == b'D').count(), 500);
        assert!(frames
            .iter()
            .any(|(t, b)| *t == b'C' && b == b"SELECT 500\0"));
        pg.close().await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pgwire_wires_pre_auth_and_transaction_admission_gate_without_deadlock_or_idle_hold() {
        let rt = Arc::new(RedDBRuntime::mem());
        rt.set_execution_admission_gate_disabled(false);
        rt.configure_transaction_admission(1, 0, 2);
        let mut pg = PgClient::connect(&rt).await;
        let adm = rt.execution_admission();
        let pre = adm.pre_auth().snapshot();
        assert_eq!((pre.admitted_total, pre.active), (1, 0));
        assert!(has_tag(&pg.q("SELECT 1").await, b'D'));
        let txn = adm.transaction_gate().snapshot();
        assert_eq!((txn.admitted_total, txn.active), (1, 0));
        pg.q("BEGIN").await;
        assert_eq!(adm.transaction_gate().snapshot().active, 1);
        assert!(has_tag(&pg.q("SELECT 2").await, b'D'));
        pg.q("COMMIT").await;
        let txn = adm.transaction_gate().snapshot();
        assert_eq!((txn.active, txn.admitted_total), (0, 2));
        let held = adm.transaction_gate().acquire().await.unwrap();
        let sat = pg.err_q("SELECT 3", "53000").await;
        assert!(err_field(&sat, b'M')
            .unwrap()
            .contains("transaction_queue_full"));
        assert_eq!(adm.transaction_gate().snapshot().rejected_total, 1);
        rt.set_execution_admission_gate_disabled(true);
        assert!(has_tag(&pg.q("SELECT 4").await, b'D'));
        drop(held);
        pg.close().await;
    }
    #[tokio::test]
    async fn b118a_pgwire_default_transaction_read_only_enforces_25006_and_isolates_rw_sibling() {
        const RO_ON: &[u8] = b"default_transaction_read_only\0on\0";
        const RO_OFF: &[u8] = b"default_transaction_read_only\0off\0";
        let rt = session_runtime(&[
            "CREATE TABLE pg_b118a (id INTEGER PRIMARY KEY, name TEXT)",
            "INSERT INTO pg_b118a (id, name) VALUES (1, 'seed')",
        ]);
        let (mut ro, startup) = PgClient::connect_params(
            &rt,
            &[("user", "reddb"), ("default_transaction_read_only", "on")],
        )
        .await;
        assert!(has_param(&startup, RO_ON));
        for sql in [
            "SHOW default_transaction_read_only",
            "SHOW transaction_read_only",
        ] {
            assert_eq!(row_of(&ro.q(sql).await), vec![Some(b"on".to_vec())]);
        }
        for sql in [
            "SELECT id, name FROM pg_b118a WHERE id = 1",
            "BEGIN READ ONLY",
            "SELECT COUNT(*) FROM pg_b118a",
            "COMMIT",
        ] {
            ro.ok_q(sql).await;
        }
        let (_, ext_sel) = ro
            .ex(pbe(
                "ro_sel",
                "SELECT name FROM pg_b118a WHERE id = $1",
                &[23],
                &[Some(b"1")],
            ))
            .await;
        assert!(has_tag(&ext_sel, b'D') && !has_tag(&ext_sel, b'E'));
        for sql in [
            "INSERT INTO pg_b118a (id, name) VALUES (2, 'blocked')",
            "UPDATE pg_b118a SET name = 'mut' WHERE id = 1",
            "DELETE FROM pg_b118a WHERE id = 1",
            "CREATE TABLE pg_b118a_blocked (id INTEGER PRIMARY KEY)",
            "BEGIN READ WRITE",
            "START TRANSACTION READ WRITE",
            "SET TRANSACTION READ WRITE",
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
            "SET default_transaction_read_only = off",
            "COPY pg_b118a FROM STDIN",
            "SELECT * FROM pg_b118a WHERE id = 1 FOR UPDATE",
        ] {
            ro.err_q(sql, "25006").await;
        }
        assert!(has_param(
            &ro.q("RESET default_transaction_read_only").await,
            RO_ON
        ));
        ro.err_q(
            "INSERT INTO pg_b118a (id, name) VALUES (98, 'still-blocked')",
            "25006",
        )
        .await;
        let (_, ext_ins) = ro
            .ex(pbe(
                "ro_ins",
                "INSERT INTO pg_b118a (id, name) VALUES ($1, $2)",
                &[23, 25],
                &[Some(b"99"), Some(b"nope")],
            ))
            .await;
        assert_eq!(err_code(&ext_ins), Some("25006"));
        let (mut rw, rw_startup) = PgClient::connect_params(&rt, &[("user", "reddb")]).await;
        assert!(has_param(&rw_startup, RO_OFF));
        rw.ok_q("INSERT INTO pg_b118a (id, name) VALUES (2, 'rw-ok')")
            .await;
        assert!(has_param(
            &rw.q("SET default_transaction_read_only = on").await,
            RO_ON
        ));
        rw.err_q(
            "INSERT INTO pg_b118a (id, name) VALUES (3, 'temp-blocked')",
            "25006",
        )
        .await;
        assert!(has_param(
            &rw.q("SET default_transaction_read_only = off").await,
            RO_OFF
        ));
        rw.ok_q("INSERT INTO pg_b118a (id, name) VALUES (3, 'rw-restored')")
            .await;
        assert_eq!(
            rt.exec("SELECT COUNT(*) AS n FROM pg_b118a").result.records[0].get("n"),
            Some(&Value::Integer(3))
        );
        ro.close().await;
        rw.close().await;
    }
    #[tokio::test]
    async fn b126_pgwire_read_only_replication_slots_reject_create_and_drop() {
        let dir = tempfile::tempdir().unwrap();
        let rt = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(dir.path().join("primary.rdb"))
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .unwrap(),
        );
        let auth = strict_auth("slot_admin", "secret", Role::Admin);
        attach_policy(
            &auth,
            "slot_admin",
            "b126_replication",
            r#"{"id":"b126_replication","version":1,"statements":[{"effect":"allow","actions":["cluster:replication:stream"],"resources":["cluster:replication"]}]}"#,
        );
        rt.set_auth_store(auth);
        let connect = |read_only: bool| {
            let rt = Arc::clone(&rt);
            async move {
                let mut params = vec![("user", "slot_admin"), ("replication", "database")];
                if read_only {
                    params.push(("default_transaction_read_only", "on"));
                }
                let (pg, startup) = PgClient::connect_auth(&rt, &params, "secret", None).await;
                assert!(!has_tag(&startup, b'E'));
                if read_only {
                    assert!(has_param(&startup, b"default_transaction_read_only\0on\0"));
                }
                pg
            }
        };
        let create_slot = |slot: &str| {
            format!("CREATE_REPLICATION_SLOT {slot} LOGICAL pgoutput NOEXPORT_SNAPSHOT")
        };
        let mut rw = connect(false).await;
        assert!(has_tag(&rw.q(&create_slot("b126_existing")).await, b'C'));
        let mut ro = connect(true).await;
        assert!(has_tag(&ro.q("IDENTIFY_SYSTEM").await, b'D'));
        ro.err_q(&create_slot("b126_new"), "25006").await;
        ro.err_q("DROP_REPLICATION_SLOT b126_existing", "25006")
            .await;
        assert!(has_tag(&rw.q(&create_slot("b126_new")).await, b'C'));
        assert!(has_tag(
            &rw.q("DROP_REPLICATION_SLOT b126_existing").await,
            b'C'
        ));
        for (slot, begin_sql) in [
            (
                "b126_txn",
                "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ",
            ),
            ("b126_regular", "BEGIN READ ONLY"),
        ] {
            assert!(has_tag(&rw.q(&create_slot(slot)).await, b'C'));
            assert!(has_tag(&rw.q(begin_sql).await, b'C'));
            rw.err_q(&format!("DROP_REPLICATION_SLOT {slot}"), "25006")
                .await;
            assert!(has_tag(&rw.q("ROLLBACK").await, b'C'));
            assert!(has_tag(
                &rw.q(&format!("DROP_REPLICATION_SLOT {slot}")).await,
                b'C'
            ));
        }
        ro.close().await;
        rw.close().await;
    }
}
