//! PostgreSQL wire-protocol listener (Phase 3.1 PG parity).
//!
//! Accepts TCP connections from PG-compatible clients, drives the startup
//! handshake, and routes simple/extended-query frames into the existing
//! `RedDBRuntime::execute_query` path. Results are adapted back into PG
//! `RowDescription` + `DataRow` frames via `types::value_to_pg_wire_bytes`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

use super::catalog_views::{translate_pg_catalog_query, MetadataQuery};
use super::protocol::{
    read_frame, read_frame_after_tag, read_startup, write_frame, write_raw_byte, BackendMessage,
    ColumnDescriptor, DescribeTarget, FrontendMessage, PgWireError, TransactionStatus,
};
use super::session::{Session, Sessions, SESSION};
use super::types::{pg_param_to_param_value, value_to_pg_wire_bytes, PgOid};
use crate::auth::Role;
use crate::runtime::node_load_telemetry::ConnectionTransport;
use crate::runtime::query_request::{
    ParamValue, PreparedId, PreparedRegistry, QueryRequest, QueryRequestExecutor, MAX_REPLANS,
    NEEDS_REPLAN,
};
use crate::runtime::session_isolation::{parse_isolation_command, parse_level, IsolationCommand};
use crate::runtime::RedDBRuntime;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use reddb_rql::ast::QueryExpr;
use reddb_types::Value;

/// Startup-tuned configuration for the PG wire listener.
#[derive(Debug, Clone)]
pub struct PgWireConfig {
    /// TCP bind address ("host:port"). The caller is responsible for
    /// keeping this disjoint from the native wire / gRPC / HTTP listeners.
    pub bind_addr: String,
    /// PG version string sent back in `ParameterStatus`. Many drivers
    /// sniff this to enable/disable features. RedDB advertises a
    /// recent-enough version to get the broadest client support.
    pub server_version: String,
    /// Require a SCRAM proof when the listener has an enabled auth store.
    pub scram_auth: bool,
    /// Optional TLS material. When set, an `SSLRequest` is answered with
    /// `'S'` and the connection is upgraded via a rustls handshake before
    /// the startup flow continues over the encrypted stream. The cert/key
    /// surface is the *same* [`WireTlsConfig`] the native RedWire listener
    /// uses — the two transports share one cert config rather than
    /// inventing a parallel one. `None` leaves the historical behaviour:
    /// `SSLRequest` is declined with `'N'` and clients continue in
    /// plaintext.
    pub tls: Option<crate::wire::tls::WireTlsConfig>,
}

/// The authenticated identity resolved during the PG-Wire startup
/// handshake. Installed as the thread-local execution identity for the
/// duration of each statement so every query dispatched over this
/// connection flows through the same IAM/policy gates as native
/// transports. `None` connections (loopback trust) run under the ambient
/// embedded identity, preserving the pre-auth behaviour.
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

/// What the text of a client means under the definitions of `ddl_epoch`.
#[derive(Debug, Clone)]
struct PgPlan {
    /// The text as the client sent it.
    text: Arc<str>,
    param_type_oids: Arc<[u32]>,
    /// The text to run, with the columns of `*` and of an `INSERT` written out.
    sql: String,
    prepared_id: Option<PreparedId>,
    result_columns: Option<Vec<ColumnDescriptor>>,
    /// The columns that Describe sent for `ON CONFLICT DO SELECT`.
    conflict_columns: Option<Arc<[ColumnDescriptor]>>,
    ddl_epoch: u64,
}

#[derive(Debug, Clone)]
struct PgPortal {
    metadata: Option<MetadataQuery>,
    plan: PgPlan,
    params: Vec<ParamValue>,
    row_description_sent: bool,
    result: Option<crate::runtime::OwnedQueryResult>,
    row_offset: usize,
    completed_rows: Option<RowPortalCommand>,
}

impl Default for PgWireConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:5432".to_string(),
            server_version: "15.0 (RedDB 3.1)".to_string(),
            scram_auth: false,
            tls: None,
        }
    }
}

/// Run a synchronous, possibly long-parking runtime call without
/// monopolising the async worker thread.
///
/// `QUEUE READ … WAIT <budget>` parks the calling thread on a condvar
/// for up to the wait budget. Doing that directly on a tokio worker
/// holds the worker for the whole budget, which serialises every other
/// connection's query behind the parked waiter — a producer's
/// `QUEUE PUSH` could not run to notify the waiter, so an enqueue during
/// a WAIT would never be delivered — and it stalls the runtime's timer
/// driver. `block_in_place` hands the remaining tasks on this worker to
/// a sibling worker for the duration while keeping the current OS thread
/// — and therefore the per-connection thread-locals `execute_query`
/// relies on (current tenant, connection id, transaction context) —
/// intact, which `spawn_blocking` would not.
///
/// `block_in_place` panics on a current-thread runtime, so we fall back
/// to a direct call there: a single-threaded runtime has no sibling
/// worker to hand work to and nothing else to starve (e.g. the
/// `#[tokio::test]` harnesses that drive one connection at a time).
pub(super) fn run_runtime_blocking<T>(f: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    let running = SESSION.try_with(Session::begin).ok();
    let _scope = running.as_ref().map(|query| query.token.install());
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(f),
        _ => f(),
    }
}

/// Runs a short statement on this network thread. It gives the thread away
/// itself if it has to wait.
fn run_directly<T>(f: impl FnOnce() -> T) -> T {
    let running = SESSION.try_with(Session::begin).ok();
    let _scope = running.as_ref().map(|query| query.token.install());
    crate::runtime::direct_run::run(f, |f| f())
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

/// Whether this message runs a statement and so counts for the quota per caller.
/// Fetching more rows of a portal does not count again.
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

async fn acquire_pg_pre_auth(
    runtime: &RedDBRuntime,
) -> Result<Option<crate::transport::execution_admission::PreAuthPermit>, &'static str> {
    use crate::transport::execution_admission::ExecutionAdmissionError;

    let admission = runtime.execution_admission();
    let gate = admission.pre_auth();
    if !gate.is_enabled() {
        return Ok(None);
    }
    if let Some(permit) = gate.try_acquire() {
        return Ok(Some(permit));
    }
    match tokio::time::timeout(runtime.execution_queue_timeout(), gate.acquire()).await {
        Ok(Ok(permit)) => Ok(Some(permit)),
        Ok(Err(ExecutionAdmissionError::QueueFull)) => Err(
            "pre_auth_storm_shed: too many concurrent authentication handshakes; retryable=true",
        ),
        Ok(Err(ExecutionAdmissionError::Closed)) => {
            Err("execution_admission_closed: pre-auth admission is unavailable")
        }
        Err(_) => {
            gate.record_timeout_shed();
            Err("pre_auth_storm_shed: deadline expired waiting for authentication handshake slot; retryable=true")
        }
    }
}

async fn acquire_pg_transaction(
    runtime: &RedDBRuntime,
) -> Result<Option<crate::transport::execution_admission::TransactionPermit>, &'static str> {
    use crate::transport::execution_admission::ExecutionAdmissionError;

    let admission = runtime.execution_admission();
    let gate = admission.transaction_gate();
    if !gate.is_enabled() {
        return Ok(None);
    }
    if let Some(permit) = gate.try_acquire() {
        return Ok(Some(permit));
    }
    match tokio::time::timeout(runtime.execution_queue_timeout(), gate.acquire()).await {
        Ok(Ok(permit)) => Ok(Some(permit)),
        Ok(Err(ExecutionAdmissionError::QueueFull)) => {
            Err("transaction_queue_full: transaction admission queue is full; retryable=true")
        }
        Ok(Err(ExecutionAdmissionError::Closed)) => {
            Err("execution_admission_closed: transaction admission is unavailable")
        }
        Err(_) => {
            gate.record_timeout_rejection();
            Err("transaction_queue_full: deadline expired waiting for transaction admission; retryable=true")
        }
    }
}

async fn acquire_pg_execution(
    runtime: &RedDBRuntime,
    latency_sensitive: bool,
) -> Result<crate::transport::execution_admission::ExecutionPermit, &'static str> {
    use crate::transport::execution_admission::ExecutionAdmissionError;

    let admission = runtime.execution_admission();
    if let Some(permit) = admission.try_acquire_classified(latency_sensitive) {
        return Ok(permit);
    }
    match tokio::time::timeout(
        runtime.execution_queue_timeout(),
        admission.acquire_classified(latency_sensitive),
    )
    .await
    {
        Ok(Ok(permit)) => Ok(permit),
        Ok(Err(ExecutionAdmissionError::QueueFull)) => {
            Err("execution_queue_full: engine execution queue is full; retryable=true")
        }
        Ok(Err(ExecutionAdmissionError::Closed)) => {
            Err("execution_admission_closed: engine execution admission is unavailable")
        }
        Err(_) => Err(
            "execution_queue_timeout: deadline expired while waiting to execute; retryable=true",
        ),
    }
}

/// Holds the execution slot only until the response starts. PG handlers do
/// all synchronous engine work before their first write; releasing at that
/// boundary prevents a slow client from occupying engine capacity while rows
/// drain through the socket.
struct ExecutionResponseWriter<'a, S> {
    inner: &'a mut S,
    permit: Option<crate::transport::execution_admission::ExecutionPermit>,
}

impl<'a, S> ExecutionResponseWriter<'a, S> {
    fn new(
        inner: &'a mut S,
        permit: Option<crate::transport::execution_admission::ExecutionPermit>,
    ) -> Self {
        Self { inner, permit }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for ExecutionResponseWriter<'_, S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut *self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for ExecutionResponseWriter<'_, S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut *self.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        drop(self.permit.take());
        std::pin::Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

/// Run `f` with the authenticated PG-Wire identity installed as the
/// thread-local execution identity, restoring the prior state afterwards.
///
/// The runtime's query dispatch resolves `CURRENT_USER/ROLE/TENANT` and
/// folds RLS/IAM policies from these thread-locals, so installing them
/// here is what makes PG-Wire statements transport-invariant with the
/// native wire. A `None` context leaves the ambient identity untouched.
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

/// RAII guard that installs the PG-Wire auth identity + tenant on the
/// current thread and restores the previous state on drop, so pooled
/// runtime threads never leak an identity across statements.
struct PgAuthContextGuard {
    previous_principal: Option<crate::auth::UserId>,
    previous_identity: Option<(String, Role)>,
    previous_tenant: Option<String>,
}

impl PgAuthContextGuard {
    fn install(auth_context: &PgAuthContext) -> Self {
        let previous_tenant = crate::runtime::execution_context::current_tenant();
        let previous_principal = crate::runtime::execution_context::current_auth_principal();
        let previous_identity = crate::runtime::execution_context::current_auth_identity();
        match &auth_context.tenant {
            Some(tenant) => crate::runtime::execution_context::set_current_tenant(tenant.clone()),
            None => crate::runtime::execution_context::clear_current_tenant(),
        }
        crate::runtime::execution_context::set_current_auth_principal(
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
                crate::runtime::execution_context::set_current_auth_principal(principal, role)
            }
            _ => crate::runtime::execution_context::clear_current_auth_identity(),
        }
        match self.previous_tenant.take() {
            Some(tenant) => crate::runtime::execution_context::set_current_tenant(tenant),
            None => crate::runtime::execution_context::clear_current_tenant(),
        }
    }
}

/// Whether `bind_addr` ("host:port") resolves to a loopback host. Trust
/// authentication survives only for loopback binds with no credentials
/// configured; every other bind requires a verified password.
fn is_loopback_bind(bind_addr: &str) -> bool {
    crate::transport::is_loopback_bind(bind_addr)
}

/// Extract the cleartext password from a `PasswordMessage` payload (a
/// single NUL-terminated C-string), returning `None` on malformed input.
fn password_from_message(payload: &[u8]) -> Option<String> {
    let nul = payload.iter().position(|&b| b == 0)?;
    std::str::from_utf8(&payload[..nul])
        .ok()
        .map(|password| password.to_string())
}

/// Spawn the PG wire listener. Blocks until the listener errors out.
/// Each connection is handled in its own tokio task.
pub async fn start_pg_wire_listener(
    config: PgWireConfig,
    runtime: Arc<RedDBRuntime>,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(&config.bind_addr).await?;
    start_pg_wire_listener_on(listener, config, runtime).await
}

/// Serve PostgreSQL wire traffic on a listener bound during node bootstrap.
pub async fn start_pg_wire_listener_on(
    listener: TcpListener,
    config: PgWireConfig,
    runtime: Arc<RedDBRuntime>,
) -> Result<(), Box<dyn std::error::Error>> {
    // Posture: with no auth store enabled, PG-Wire falls back to trust
    // auth for loopback binds only (see `authenticate_startup`). Surface a
    // startup warning whenever that fallback is active so an operator never
    // exposes an unauthenticated listener without noticing.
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
    // Build the shared TLS acceptor once, up front, so a bad cert/key
    // fails the whole listener rather than every individual connection.
    // The acceptor is cheap to clone (an `Arc` internally) and is handed
    // to each connection so `SSLRequest` can be answered with `'S'` and
    // the rustls handshake performed before the startup flow resumes.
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
        // Bound concurrent sessions. Without this the accept loop spawned a
        // task per connection with no ceiling, so an unauthenticated peer
        // could exhaust descriptors before presenting a credential.
        let Some(permit) = admission.try_admit() else {
            telemetry.reject(transport);
            continue;
        };
        // Small result/control frames must not wait for a client's delayed ACK
        // before the next frame (notably ReadyForQuery) can leave the server.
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
            let session = handle_connection(stream, rt, cfg, acceptor, sessions);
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

/// Drive one connection's lifetime: SSL negotiation → startup →
/// authentication → query loop.
///
/// The first frame may be `SSLRequest` / `GSSENCRequest` (pre-auth
/// negotiation) or a plain `Startup`. When a TLS acceptor is present an
/// `SSLRequest` is answered with `'S'` and the socket is upgraded via a
/// rustls handshake; the rest of the session (a fresh `Startup`,
/// authentication, and the query loop) then runs over the encrypted
/// stream. Without an acceptor — or for `GSSENCRequest`, which we never
/// support — the request is declined with `'N'` and the client continues
/// in plaintext on the same socket.
async fn handle_connection<S>(
    stream: S,
    runtime: Arc<RedDBRuntime>,
    config: Arc<PgWireConfig>,
    tls_acceptor: Option<(tokio_rustls::TlsAcceptor, Option<Vec<u8>>)>,
    sessions: Arc<Mutex<Sessions>>,
) -> Result<(), PgWireError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    use crate::wire::admission::with_handshake_deadline;
    use tokio::io::{AsyncBufReadExt, BufReader};
    // Peek one byte without reading past the plaintext/TLS boundary.
    let mut stream = BufReader::with_capacity(1, stream);
    if with_handshake_deadline(stream.fill_buf()).await??.first() == Some(&0x16) {
        let (acceptor, binding) =
            tls_acceptor.ok_or_else(|| PgWireError::Protocol("TLS is disabled".into()))?;
        let tls = with_handshake_deadline(acceptor.accept(stream)).await??;
        if tls.get_ref().1.alpn_protocol() != Some(b"postgresql") {
            return Err(PgWireError::Protocol(
                "direct TLS requires postgresql ALPN".into(),
            ));
        }
        return serve_session_after_tls(tls, runtime, config, sessions, binding.as_deref()).await;
    }
    // Bound the whole pre-session negotiation. `read_startup` and the rustls
    // handshake both block on the peer, and neither had a deadline: a client
    // that connected and sent nothing (or stalled mid-handshake) pinned a
    // task and a connection slot indefinitely, before any credential was
    // presented. The loop below can iterate (SSLRequest/GSSENCRequest are
    // declined and the client retries), so each read is bounded rather than
    // the loop as a whole.
    loop {
        let startup = crate::wire::admission::with_handshake_deadline(read_startup(&mut stream))
            .await
            .map_err(PgWireError::from)??;
        match startup {
            FrontendMessage::SslRequest => {
                if let Some((acceptor, binding)) = tls_acceptor.as_ref() {
                    // 'S' = SSL supported. Perform the rustls handshake and
                    // hand the encrypted stream to the session driver.
                    write_raw_byte(&mut stream, b'S').await?;
                    let tls_stream =
                        crate::wire::admission::with_handshake_deadline(acceptor.accept(stream))
                            .await??;
                    return serve_session_after_tls(
                        tls_stream,
                        runtime,
                        config,
                        sessions,
                        binding.as_deref(),
                    )
                    .await;
                }
                // 'N' = not supported — client continues in plaintext and
                // re-sends a normal Startup on the same socket.
                write_raw_byte(&mut stream, b'N').await?;
                continue;
            }
            FrontendMessage::GssEncRequest => {
                // GSSAPI encryption is never offered; decline and let the
                // client retry with SSLRequest or plaintext Startup.
                write_raw_byte(&mut stream, b'N').await?;
                continue;
            }
            FrontendMessage::Startup(params) => {
                if stream.buffer().is_empty() {
                    return run_pg_session(
                        stream.into_inner(),
                        runtime,
                        config,
                        None,
                        params,
                        sessions,
                    )
                    .await;
                }
                return run_pg_session(stream, runtime, config, None, params, sessions).await;
            }
            FrontendMessage::CancelRequest { pid, key } => {
                sessions
                    .lock()
                    .expect("PG session registry")
                    .cancel(pid, &key);
                return Ok(());
            }
            FrontendMessage::UnsupportedVersion(v) => return reject_version(&mut stream, v).await,
            other => {
                return Err(PgWireError::Protocol(format!(
                    "unexpected startup frame: {other:?}"
                )));
            }
        }
    }
}

/// Continue the startup flow after a successful TLS upgrade. The client
/// now sends a fresh `Startup` over the encrypted stream; a second
/// `SSLRequest` / `GSSENCRequest` cannot be honoured (no nested
/// encryption) and is declined with `'N'`.
async fn serve_session_after_tls<S>(
    mut stream: tokio_rustls::server::TlsStream<S>,
    runtime: Arc<RedDBRuntime>,
    config: Arc<PgWireConfig>,
    sessions: Arc<Mutex<Sessions>>,
    binding: Option<&[u8]>,
) -> Result<(), PgWireError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    loop {
        match crate::wire::admission::with_handshake_deadline(read_startup(&mut stream)).await?? {
            FrontendMessage::SslRequest | FrontendMessage::GssEncRequest => {
                write_raw_byte(&mut stream, b'N').await?;
                continue;
            }
            FrontendMessage::Startup(params) => {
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
            FrontendMessage::CancelRequest { pid, key } => {
                sessions
                    .lock()
                    .expect("PG session registry")
                    .cancel(pid, &key);
                return Ok(());
            }
            FrontendMessage::UnsupportedVersion(v) => return reject_version(&mut stream, v).await,
            other => {
                return Err(PgWireError::Protocol(format!(
                    "unexpected startup frame: {other:?}"
                )));
            }
        }
    }
}

async fn reject_version<S: AsyncWrite + Unpin>(stream: &mut S, v: u32) -> Result<(), PgWireError> {
    write_frame(
        stream,
        &BackendMessage::ErrorResponse {
            severity: "FATAL".into(),
            code: "0A000".into(),
            message: format!(
                "unsupported frontend protocol {}.{}: server supports 3.0 to 3.2",
                v >> 16,
                v & 0xffff
            ),
        },
    )
    .await
}

/// A TLS connection can offer SCRAM-PLUS when its certificate supplies a
/// supported tls-server-end-point digest.
#[derive(Clone, Copy)]
struct TlsBinding<'a>(Option<&'a [u8]>);

async fn run_pg_session<S>(
    mut stream: S,
    runtime: Arc<RedDBRuntime>,
    config: Arc<PgWireConfig>,
    tls: Option<TlsBinding<'_>>,
    params: super::protocol::StartupParams,
    sessions: Arc<Mutex<Sessions>>,
) -> Result<(), PgWireError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let version = params.version.min(super::protocol::PG_PROTOCOL_V3_2);
    let options: Vec<_> = params
        .params
        .iter()
        .filter(|(key, _)| key.starts_with("_pq_."))
        .map(|(key, _)| key.clone())
        .collect();
    if version != params.version || !options.is_empty() {
        write_frame(
            &mut stream,
            &BackendMessage::NegotiateProtocolVersion { version, options },
        )
        .await?;
    }
    let pre_auth_permit = match acquire_pg_pre_auth(&runtime).await {
        Ok(permit) => permit,
        Err(message) => {
            write_frame(
                &mut stream,
                &BackendMessage::ErrorResponse {
                    severity: "FATAL".into(),
                    code: "53300".into(),
                    message: message.into(),
                },
            )
            .await?;
            return Ok(());
        }
    };
    let auth_context =
        match authenticate_startup(&mut stream, &runtime, &config, tls, &params).await? {
            Some(context) => context,
            // Authentication failed: the error frame was already sent and
            // the socket must close.
            None => return Ok(()),
        };
    // Release the pre-auth handshake slot immediately after authentication;
    // authenticated sessions must never pin handshake capacity.
    drop(pre_auth_permit);

    let logical_db = match super::replication::database(&params, &runtime, auth_context.as_ref()) {
        Ok(db) => db,
        Err((code, message)) => {
            write_frame(
                &mut stream,
                &BackendMessage::ErrorResponse {
                    severity: "FATAL".into(),
                    code: code.into(),
                    message: message.into(),
                },
            )
            .await?;
            return Ok(());
        }
    };
    let default_transaction_read_only =
        parse_pg_bool_setting(params.get("default_transaction_read_only"));
    let default_isolation = match params
        .get("default_transaction_isolation")
        .map(parse_level)
        .transpose()
    {
        Ok(level) => level,
        Err(error) => {
            let message = error.to_string();
            write_frame(
                &mut stream,
                &BackendMessage::ErrorResponse {
                    severity: "FATAL".into(),
                    code: classify_sqlstate(&message).into(),
                    message,
                },
            )
            .await?;
            return Ok(());
        }
    };
    let session = Session::register(
        sessions,
        version,
        Arc::clone(&runtime),
        params.get("application_name").unwrap_or(""),
        auth_context
            .as_ref()
            .and_then(|context| context.tenant.clone()),
        default_transaction_read_only,
        default_isolation,
    )?;
    send_startup_ready(&mut stream, &config, &params, &session).await?;
    use std::future::{poll_fn, Future};
    let mut commands = std::pin::pin!(run_commands(stream, runtime, auth_context, logical_db));
    SESSION
        .scope(
            session,
            poll_fn(|cx| {
                let _scope = SESSION.with(Session::enter);
                commands.as_mut().poll(cx)
            }),
        )
        .await
}

/// Completes when the connection's user is removed, disabled or changed.
async fn account_ended(account: &mut Option<crate::auth::store::AccountWatch>) {
    match account {
        Some(account) => account.until_ended().await,
        None => std::future::pending().await,
    }
}

async fn refuse_ended_account<S: AsyncWrite + Unpin>(stream: &mut S) -> Result<(), PgWireError> {
    write_frame(
        stream,
        &BackendMessage::ErrorResponse {
            severity: "FATAL".into(),
            code: "57P01".into(),
            message: "terminating connection: the user was removed or changed".into(),
        },
    )
    .await?;
    stream.flush().await?;
    Ok(())
}

async fn run_commands<S>(
    stream: S,
    runtime: Arc<RedDBRuntime>,
    auth_context: Option<PgAuthContext>,
    logical_db: Option<&str>,
) -> Result<(), PgWireError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    // Keep per-session socket buffers at FRAME_KEEP (16 KiB) rather than 64 KiB
    // so 1,000 idle sessions pin 32 MiB instead of 128 MiB; multi-row result
    // bursts scale up to 64 KiB via `AdaptiveWireSendBuf` and trim back on flush.
    let mut stream = tokio::io::BufWriter::with_capacity(
        crate::wire::adaptive_buf::FRAME_KEEP,
        tokio::io::BufReader::with_capacity(crate::wire::adaptive_buf::FRAME_KEEP, stream),
    );
    let mut prepared: HashMap<String, PgPreparedStatement> = HashMap::new();
    let mut portals: HashMap<String, PgPortal> = HashMap::new();
    let prepared_registry = PreparedRegistry::new();
    let mut discard_until_sync = false;
    let mut snapshot = super::replication::SyncSnapshot::default();
    let notification_signal = SESSION.with(Session::notification_signal);
    let mut account = auth_context.as_ref().map(|context| context.lease.account());
    let caller = auth_context.as_ref().map_or_else(
        || crate::runtime::quota_bucket::ANONYMOUS_CALLER.to_string(),
        |context| {
            crate::runtime::quota_bucket::user_caller(context.tenant.as_deref(), &context.username)
        },
    );
    // Held only while an explicit `BEGIN ... COMMIT/ROLLBACK` block is open;
    // autocommit statements release their transaction permit immediately after
    // completing so idle sessions never occupy transaction admission capacity.
    let mut active_txn_permit: Option<crate::transport::execution_admission::TransactionPermit> =
        None;

    // A TLS write may accept plaintext while its ciphertext is still buffered.
    // Finish pending replies before blocking on the client's next message, but
    // keep replies coalesced across pipelined Extended Query frames (e.g.
    // Bind + Execute + Sync in one TCP segment) while buffered input remains.
    loop {
        let input_buffered = !stream.get_ref().buffer().is_empty();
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
                    () = account_ended(&mut account) => {
                        return refuse_ended_account(&mut stream).await;
                    }
                }
            }
        } else {
            if !input_buffered {
                stream.flush().await?;
            }
            // An open transaction holds locks, so it must not outlive its user.
            tokio::select! {
                biased;
                frame = read_frame(&mut stream) => frame,
                () = account_ended(&mut account) => {
                    return refuse_ended_account(&mut stream).await;
                }
            }
        };
        let frame = match frame {
            Ok(f) => f,
            Err(PgWireError::Eof) => return Ok(()),
            Err(e) => return Err(e),
        };
        if account.as_mut().is_some_and(|account| account.ended()) {
            return refuse_ended_account(&mut stream).await;
        }
        // After an extended-query error, Sync starts the next batch.
        if discard_until_sync
            && !matches!(&frame, FrontendMessage::Sync | FrontendMessage::Terminate)
        {
            continue;
        }

        if logical_db.is_some()
            && matches!(
                &frame,
                FrontendMessage::Parse(_)
                    | FrontendMessage::Bind(_)
                    | FrontendMessage::Describe(_)
                    | FrontendMessage::Execute(_)
                    | FrontendMessage::Close(_)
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

        if pg_frame_counts(&frame, &portals) {
            if let Err(message) = runtime.quota_bucket().admit(&caller) {
                send_error(&mut stream, "53400", &message).await?;
                if matches!(frame, FrontendMessage::Query(_)) {
                    write_frame(
                        &mut stream,
                        &BackendMessage::ReadyForQuery(transaction_status()),
                    )
                    .await?;
                } else {
                    discard_until_sync = true;
                }
                continue;
            }
        }

        // Acquire transaction-grain admission *before* taking an execution slot
        // so queued transactions wait on the cheap FIFO gate rather than pinning
        // engine workers. Statements inside an already-open transaction reuse
        // `active_txn_permit` so active transactions can always finish/COMMIT.
        let mut stmt_txn_permit =
            if pg_frame_requires_execution(&frame) && active_txn_permit.is_none() {
                match acquire_pg_transaction(&runtime).await {
                    Ok(permit) => permit,
                    Err(message) => {
                        send_error(&mut stream, "53000", message).await?;
                        if matches!(frame, FrontendMessage::Query(_)) {
                            write_frame(
                                &mut stream,
                                &BackendMessage::ReadyForQuery(transaction_status()),
                            )
                            .await?;
                        } else {
                            discard_until_sync = true;
                        }
                        continue;
                    }
                }
            } else {
                None
            };

        // PG sessions are serial, but every session competes for the same
        // runtime-wide engine budget as HTTP, gRPC and RedWire. Admission is
        // taken before any parser/planner/storage work. The response writer
        // releases it before the first socket write, so a slow client cannot
        // occupy engine capacity while rows drain.
        let mut execution_permit = if pg_frame_requires_execution(&frame) {
            let latency_sensitive = matches!(
                &frame,
                FrontendMessage::Query(sql)
                    if crate::server::is_trivial_scalar_sql(sql)
            );
            match acquire_pg_execution(&runtime, latency_sensitive).await {
                Ok(permit) => Some(permit),
                Err(message) => {
                    // SQLSTATE 53000 = insufficient_resources. Keep the stable
                    // RedDB reason code in the message for clients that expose
                    // only the PostgreSQL ErrorResponse text.
                    send_error(&mut stream, "53000", message).await?;
                    if matches!(frame, FrontendMessage::Query(_)) {
                        write_frame(
                            &mut stream,
                            &BackendMessage::ReadyForQuery(transaction_status()),
                        )
                        .await?;
                    } else {
                        discard_until_sync = true;
                    }
                    continue;
                }
            }
        } else {
            None
        };

        match frame {
            FrontendMessage::Query(sql) => {
                let statement_id = prepared.remove("").and_then(|stmt| stmt.plan.prepared_id);
                let portal_id = portals
                    .remove("")
                    .and_then(|portal| portal.plan.prepared_id);
                for id in [statement_id, portal_id] {
                    release_prepared_if_unreferenced(&prepared_registry, id, &prepared, &portals);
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
                        write_frame(
                            &mut stream,
                            &BackendMessage::ReadyForQuery(transaction_status()),
                        )
                        .await?;
                        continue;
                    }
                    tokio::select! {
                        streamed = super::replication::output::start(
                            &mut stream,
                            &runtime,
                            auth_context.as_ref(),
                            db,
                            &sql,
                        ) => streamed?,
                        // The stream can stop inside a message: just close.
                        () = account_ended(&mut account) => return Ok(()),
                    }
                    write_frame(
                        &mut stream,
                        &BackendMessage::ReadyForQuery(transaction_status()),
                    )
                    .await?;
                    continue;
                }
                let mut response =
                    ExecutionResponseWriter::new(&mut stream, execution_permit.take());
                handle_simple_query(
                    &mut response,
                    &runtime,
                    auth_context.as_ref(),
                    logical_db,
                    &mut snapshot,
                    SimplePrepared {
                        registry: &prepared_registry,
                        statements: &mut prepared,
                        portals: &portals,
                    },
                    &sql,
                )
                .await?;
            }
            FrontendMessage::Parse(msg) => {
                let mut response =
                    ExecutionResponseWriter::new(&mut stream, execution_permit.take());
                discard_until_sync = !handle_parse(
                    &mut response,
                    &runtime,
                    auth_context.as_ref(),
                    &prepared_registry,
                    &mut prepared,
                    &portals,
                    msg,
                )
                .await?;
            }
            FrontendMessage::Bind(msg) => {
                discard_until_sync = !handle_bind(
                    &mut stream,
                    &runtime,
                    auth_context.as_ref(),
                    &prepared_registry,
                    &mut prepared,
                    &mut portals,
                    msg,
                )
                .await?;
            }
            FrontendMessage::Describe(msg) => {
                let mut response =
                    ExecutionResponseWriter::new(&mut stream, execution_permit.take());
                discard_until_sync = !handle_describe(
                    &mut response,
                    &runtime,
                    auth_context.as_ref(),
                    &prepared_registry,
                    &mut prepared,
                    &mut portals,
                    msg,
                )
                .await?;
            }
            FrontendMessage::Execute(msg) => {
                let mut response =
                    ExecutionResponseWriter::new(&mut stream, execution_permit.take());
                discard_until_sync = !handle_execute(
                    &mut response,
                    &runtime,
                    auth_context.as_ref(),
                    &prepared_registry,
                    &prepared,
                    &mut portals,
                    msg,
                )
                .await?;
                if transaction_status() == TransactionStatus::Idle {
                    super::sql_session::clear_cursors();
                }
            }
            FrontendMessage::Close(msg) => {
                handle_close(
                    &mut stream,
                    &prepared_registry,
                    &mut prepared,
                    &mut portals,
                    msg,
                )
                .await?;
            }
            FrontendMessage::Terminate => {
                let _ = stream.flush().await;
                return Ok(());
            }
            FrontendMessage::Flush => {
                // Flush pending replies without sending ReadyForQuery.
                stream.flush().await?;
                continue;
            }
            FrontendMessage::Sync => {
                discard_until_sync = false;
                let status = transaction_status();
                if status == TransactionStatus::Idle && !portals.is_empty() {
                    let drained: Vec<_> =
                        portals.drain().map(|(_, p)| p.plan.prepared_id).collect();
                    for prepared_id in drained {
                        release_prepared_if_unreferenced(
                            &prepared_registry,
                            prepared_id,
                            &prepared,
                            &portals,
                        );
                    }
                }
                write_frame(&mut stream, &BackendMessage::ReadyForQuery(status)).await?;
            }
            FrontendMessage::PasswordMessage(_) => {
                // Should only arrive during auth. Ignore post-auth.
                continue;
            }
            FrontendMessage::Unknown { tag, .. } => {
                send_error(
                    &mut stream,
                    "0A000",
                    &format!("unsupported frame tag 0x{tag:02x}"),
                )
                .await?;
                write_frame(
                    &mut stream,
                    &BackendMessage::ReadyForQuery(transaction_status()),
                )
                .await?;
            }
            other => {
                send_error(
                    &mut stream,
                    "0A000",
                    &format!("unsupported frame {other:?}"),
                )
                .await?;
                write_frame(
                    &mut stream,
                    &BackendMessage::ReadyForQuery(transaction_status()),
                )
                .await?;
            }
        }
        // Keep the transaction permit across explicit multi-statement blocks
        // (`InTransaction` / `Failed`) and release immediately when `Idle`.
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

async fn handle_parse<S>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    prepared: &mut HashMap<String, PgPreparedStatement>,
    portals: &HashMap<String, PgPortal>,
    msg: super::protocol::ParseMessage,
) -> Result<bool, PgWireError>
where
    S: AsyncWrite + Unpin,
{
    match prepare_statement(
        runtime,
        auth_context,
        prepared_registry,
        prepared,
        portals,
        msg,
    ) {
        Ok(()) => {
            write_frame(stream, &BackendMessage::ParseComplete).await?;
            Ok(true)
        }
        Err((code, message)) => {
            send_error(stream, code, &message).await?;
            Ok(false)
        }
    }
}

fn prepare_statement(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    prepared: &mut HashMap<String, PgPreparedStatement>,
    portals: &HashMap<String, PgPortal>,
    msg: super::protocol::ParseMessage,
) -> Result<(), (&'static str, String)> {
    if msg.statement.is_empty() {
        let id = prepared.remove("").and_then(|stmt| stmt.plan.prepared_id);
        release_prepared_if_unreferenced(prepared_registry, id, prepared, portals);
    }
    let statement = plan_statement(
        runtime,
        auth_context,
        prepared_registry,
        msg.query.into(),
        msg.param_type_oids,
    )?;
    if prepared.contains_key(&msg.statement) {
        if let Some(id) = statement.plan.prepared_id {
            prepared_registry.release(id);
        }
        return Err((
            "42P05",
            format!("prepared statement {:?} already exists", msg.statement),
        ));
    }
    prepared.insert(msg.statement, statement);
    Ok(())
}

fn plan_statement(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    text: Arc<str>,
    mut param_type_oids: Vec<u32>,
) -> Result<PgPreparedStatement, (&'static str, String)> {
    // Read before the definitions: one that changes meanwhile makes the plan
    // old, never new.
    let ddl_epoch = runtime.ddl_epoch();
    let query = pg_prepared_body(&text).map_err(|message| ("42601", message.to_string()))?;
    // The columns are read from the statement behind a `WITHIN` prefix.
    let statement = crate::runtime::within_clause::inner_statement(query).unwrap_or(query);
    let (scope, query) = query.split_at(query.len() - statement.len());
    let expanded = if references_temporary_table(query) {
        None
    } else {
        pg_insert_columns(runtime, query)
            .or_else(|| pg_declared_table_star(runtime, query))
            .or_else(|| pg_qualified_wildcards(runtime, query))
    };
    let query = expanded.as_deref().unwrap_or(query);
    let (inferred_param_type_oids, sql) = if query.contains("::") {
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
    let isolation = parse_isolation_command(&sql).map_err(|error| {
        let message = error.to_string();
        (classify_sqlstate(&message), message)
    })?;
    if isolation == Some(IsolationCommand::ResetAll) {
        return Err(("0A000", "RESET ALL needs the simple query protocol".into()));
    }
    let plan = (!sql.is_empty() && metadata.is_none()).then(|| {
        let body = if sets_local_tenant(&sql) || isolation.is_some() {
            // It has no plan of its own. Like this one it returns no rows.
            "BEGIN"
        } else {
            locking_select(&sql).map_or(sql.as_str(), |lock| lock.body)
        };
        prepared_registry.prepare(runtime, body)
    });
    let prepared_query = match plan.transpose() {
        Ok(prepared_query) => prepared_query,
        Err(err) => {
            let message = err.to_string();
            let code = match classify_sqlstate(&message) {
                "42P10" => "42P10",
                _ => "42601",
            };
            return Err((code, message));
        }
    };
    let count = metadata.map_or_else(
        || prepared_query.map_or(0, |query| query.parameter_count),
        MetadataQuery::arity,
    );
    if param_type_oids.len() < count {
        param_type_oids.resize(
            count,
            if metadata.is_some() {
                PgOid::Text.as_u32()
            } else {
                PgOid::Unknown.as_u32()
            },
        );
    }
    for (idx, oid) in inferred_param_type_oids {
        if let Some(slot) = param_type_oids.get_mut(idx) {
            if *slot == 0 || *slot == PgOid::Unknown.as_u32() {
                *slot = oid;
            }
        }
    }
    let mut result_columns = metadata.and_then(MetadataQuery::describe);
    if let Some(plan) = prepared_query {
        execute_with_pg_auth_context(auth_context, || {
            prepared_registry.with_shape(plan.id, |shape| {
                if param_type_oids
                    .iter()
                    .any(|oid| *oid == 0 || *oid == PgOid::Unknown.as_u32())
                {
                    super::parameters::infer_param_oids(runtime, shape, &mut param_type_oids);
                }
                result_columns = super::returning::describe(runtime, shape)
                    .or_else(|| {
                        locking_select(query)?;
                        super::returning::describe_table_fields(runtime, shape)
                    })
                    .or_else(|| {
                        super::returning::describe_parameter_projection(shape, &param_type_oids)
                    });
            })
        });
    }
    if let Some(name) = isolation.and_then(IsolationCommand::column) {
        result_columns = Some(vec![super::returning::column_descriptor(
            name,
            PgOid::Text.as_u32(),
        )]);
    }
    Ok(PgPreparedStatement {
        metadata,
        plan: PgPlan {
            param_type_oids: param_type_oids.into(),
            sql,
            prepared_id: prepared_query.map(|query| query.id),
            result_columns,
            conflict_columns: None,
            ddl_epoch,
            text,
        },
    })
}

/// Plan a statement again if a definition changed since. This compares the
/// columns that the client knows before anything runs, so that a write never
/// runs and then answers with an error. Rights, policies and masks are not part
/// of a plan: each run checks them.
fn refresh_plan(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    plan: &mut PgPlan,
) -> Result<(), (&'static str, String)> {
    // Nothing but its end runs in a failed transaction.
    if plan.prepared_id.is_none() || transaction_status() == TransactionStatus::Failed {
        return Ok(());
    }
    for _ in 0..MAX_REPLANS {
        if plan.ddl_epoch == runtime.ddl_epoch() {
            return Ok(());
        }
        let mut fresh = plan_statement(
            runtime,
            auth_context,
            prepared_registry,
            plan.text.clone(),
            plan.param_type_oids.to_vec(),
        )?
        .plan;
        // The client has bound its values to the first types.
        fresh.param_type_oids = plan.param_type_oids.clone();
        let kept = keep_told_columns(runtime, auth_context, prepared_registry, plan, &mut fresh);
        if kept.is_ok() && fresh.ddl_epoch == runtime.ddl_epoch() {
            *plan = fresh;
            return Ok(());
        }
        if let Some(id) = fresh.prepared_id {
            prepared_registry.release(id);
        }
        // Refused under definitions that are old again: look once more.
        if fresh.ddl_epoch == runtime.ddl_epoch() {
            return kept;
        }
    }
    Err(("XX000", NEEDS_REPLAN.to_string()))
}

/// Give `fresh` the columns that the client knows from `old`, or refuse it when
/// its own have another name or type.
fn keep_told_columns(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    old: &PgPlan,
    fresh: &mut PgPlan,
) -> Result<(), (&'static str, String)> {
    let Some(id) = fresh.prepared_id else {
        return Ok(());
    };
    let classify = |message: String| (classify_sqlstate(&message), message);
    let same = |told: &[ColumnDescriptor], now: &[ColumnDescriptor]| {
        told.len() == now.len()
            && told
                .iter()
                .zip(now)
                .all(|(told, now)| told.name == now.name && told.type_oid == now.type_oid)
    };
    let unchanged = if let Some(told) = &old.conflict_columns {
        let insert = prepared_registry
            .insert_on_conflict_do_select(id)
            .ok_or_else(|| ("26000", "prepared statement does not exist".to_string()))?;
        let now = insert_conflict_columns(runtime, auth_context, &insert)
            .map_err(|error| classify(error.to_string()))?;
        fresh.conflict_columns = Some(told.clone());
        same(told, &now)
    } else if let Some(told) = &old.result_columns {
        let mut now = fresh.result_columns.take();
        let mut refused = None;
        if now.is_none() {
            execute_with_pg_auth_context(auth_context, || {
                prepared_registry.with_shape(id, |shape| {
                    now = super::returning::describe_table_fields(runtime, shape);
                    if now.is_none() {
                        refused = runtime.check_query_privilege(shape).err();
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
        // Without known columns Execute describes the rows itself, except for
        // an INSERT.
        prepared_registry.with_shape(id, |shape| {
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

fn refresh_statement(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    prepared: &mut HashMap<String, PgPreparedStatement>,
    portals: &HashMap<String, PgPortal>,
    name: &str,
) -> Result<(), (&'static str, String)> {
    let Some(stmt) = prepared.get_mut(name) else {
        return Ok(());
    };
    let before = stmt.plan.prepared_id;
    refresh_plan(runtime, auth_context, prepared_registry, &mut stmt.plan)?;
    if stmt.plan.prepared_id != before {
        release_prepared_if_unreferenced(prepared_registry, before, prepared, portals);
    }
    Ok(())
}

/// Run a plan. A definition that changes between the check of the columns and
/// the binding refuses the plan before it runs, so it can be checked again.
fn run_plan(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    plan: &mut PgPlan,
    params: &[ParamValue],
    describe_only: bool,
) -> Result<crate::runtime::OwnedQueryResult, (&'static str, String)> {
    // Others may use the first plan. Those made here are only ours.
    let shared = plan.prepared_id;
    for _ in 0..MAX_REPLANS {
        let before = plan.prepared_id;
        refresh_plan(runtime, auth_context, prepared_registry, plan)?;
        if let Some(id) = before.filter(|_| before != shared && before != plan.prepared_id) {
            prepared_registry.release(id);
        }
        let id = plan
            .prepared_id
            .ok_or_else(|| ("26000", "prepared statement does not exist".to_string()))?;
        // Describe needs the output schema. Only Execute may take a row lock.
        let sql = if describe_only {
            locking_select(&plan.sql).map_or(plan.sql.as_str(), |lock| lock.body)
        } else {
            plan.sql.as_str()
        };
        match execute_pg_query_result(runtime, auth_context, prepared_registry, id, sql, params) {
            Err(message)
                if message.strip_prefix("query error: ").unwrap_or(&message) == NEEDS_REPLAN => {}
            Err(message) => return Err((classify_sqlstate(&message), message)),
            Ok(result) => return Ok(result),
        }
    }
    Err(("XX000", NEEDS_REPLAN.to_string()))
}

fn missing_prepared_statement(name: &str) -> String {
    if name.is_empty() {
        "unnamed prepared statement does not exist".to_owned()
    } else {
        format!("prepared statement {name:?} does not exist")
    }
}

async fn handle_bind<S>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    prepared: &mut HashMap<String, PgPreparedStatement>,
    portals: &mut HashMap<String, PgPortal>,
    msg: super::protocol::BindMessage,
) -> Result<bool, PgWireError>
where
    S: AsyncWrite + Unpin,
{
    if msg.portal.is_empty() {
        if let Some(replaced) = portals.remove("") {
            release_prepared_if_unreferenced(
                prepared_registry,
                replaced.plan.prepared_id,
                prepared,
                portals,
            );
        }
    }
    let Some(stmt) = prepared.get(&msg.statement) else {
        send_error(stream, "26000", &missing_prepared_statement(&msg.statement)).await?;
        return Ok(false);
    };
    if msg.params.len() != stmt.plan.param_type_oids.len() {
        send_error(
            stream,
            "08P01",
            "Bind parameter count differs from prepared statement",
        )
        .await?;
        return Ok(false);
    }
    if !msg.portal.is_empty() && portals.contains_key(&msg.portal) {
        send_error(
            stream,
            "42P03",
            &format!("cursor {:?} already exists", msg.portal),
        )
        .await?;
        return Ok(false);
    }
    if let Err((code, message)) = refresh_statement(
        runtime,
        auth_context,
        prepared_registry,
        prepared,
        portals,
        &msg.statement,
    ) {
        send_error(stream, code, &message).await?;
        return Ok(false);
    }
    let stmt = &prepared[&msg.statement];
    let has_binary_format = msg.result_format_codes.iter().any(|code| *code != 0);
    if has_binary_format
        && stmt
            .plan
            .prepared_id
            .and_then(|id| prepared_registry.insert_on_conflict_do_select(id))
            .is_some()
    {
        send_error(
            stream,
            "0A000",
            "ON CONFLICT DO SELECT supports text results over PostgreSQL wire",
        )
        .await?;
        return Ok(false);
    }

    let mut plan = stmt.plan.clone();
    let result_columns = &mut plan.result_columns;
    // Ordinary SELECTs normally discover their columns from the first result.
    // Binary formats need the declared OIDs before Describe, even for no rows.
    if result_columns.is_none() && has_binary_format {
        if let Some(id) = stmt.plan.prepared_id {
            execute_with_pg_auth_context(auth_context, || {
                prepared_registry.with_shape(id, |shape| {
                    *result_columns = super::returning::describe_table_fields(runtime, shape);
                })
            });
        }
    }
    if let Some(columns) = result_columns {
        if let Err((code, message)) =
            super::returning::bind_formats(columns, &msg.result_format_codes)
        {
            send_error(stream, code, message).await?;
            return Ok(false);
        }
    }
    let params = match bind_pg_params(stmt, &msg) {
        Ok(params) => params,
        Err(err) => {
            send_error(stream, "22023", &err).await?;
            return Ok(false);
        }
    };
    portals.insert(
        msg.portal,
        PgPortal {
            metadata: stmt.metadata,
            plan,
            params,
            row_description_sent: false,
            result: None,
            row_offset: 0,
            completed_rows: None,
        },
    );
    write_frame(stream, &BackendMessage::BindComplete).await?;
    Ok(true)
}

async fn handle_describe<S>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    prepared: &mut HashMap<String, PgPreparedStatement>,
    portals: &mut HashMap<String, PgPortal>,
    msg: super::protocol::DescribeMessage,
) -> Result<bool, PgWireError>
where
    S: AsyncWrite + Unpin,
{
    match msg.target {
        DescribeTarget::Statement => {
            if let Err((code, message)) = refresh_statement(
                runtime,
                auth_context,
                prepared_registry,
                prepared,
                portals,
                &msg.name,
            ) {
                send_error(stream, code, &message).await?;
                return Ok(false);
            }
            let Some(stmt) = prepared.get_mut(&msg.name) else {
                send_error(stream, "26000", &missing_prepared_statement(&msg.name)).await?;
                return Ok(false);
            };
            // lib/pq describes the statement before binding. Supply declared
            // fields now, even for empty results, so Execute won't send a
            // second, unexpected RowDescription after BindComplete.
            if stmt.plan.result_columns.is_none() {
                if let Some(id) = stmt.plan.prepared_id {
                    execute_with_pg_auth_context(auth_context, || {
                        prepared_registry.with_shape(id, |shape| {
                            stmt.plan.result_columns =
                                super::returning::describe_table_fields(runtime, shape);
                        })
                    });
                }
            }
            write_frame(
                stream,
                &BackendMessage::ParameterDescription(stmt.plan.param_type_oids.to_vec()),
            )
            .await?;
            if let Some(insert) = stmt
                .plan
                .prepared_id
                .and_then(|id| prepared_registry.insert_on_conflict_do_select(id))
            {
                stmt.plan.conflict_columns =
                    emit_insert_conflict_description(stream, runtime, auth_context, &insert)
                        .await?;
                return Ok(stmt.plan.conflict_columns.is_some());
            } else if let Some(columns) = &stmt.plan.result_columns {
                write_frame(stream, &BackendMessage::RowDescription(columns.clone())).await?;
            } else if is_ask_query(&stmt.plan.sql) {
                emit_ask_row_description(stream).await?;
            } else {
                write_frame(stream, &BackendMessage::NoData).await?;
            }
        }
        DescribeTarget::Portal => {
            let Some(portal) = portals.get_mut(&msg.name) else {
                send_error(
                    stream,
                    "34000",
                    &format!("portal {:?} does not exist", msg.name),
                )
                .await?;
                return Ok(false);
            };
            if let (None, Some(result)) = (&portal.plan.result_columns, &portal.result) {
                emit_row_description_for_result(stream, (runtime, auth_context), result).await?;
                portal.row_description_sent = true;
                return Ok(true);
            }
            if let Some(metadata) = portal.metadata {
                if let Some(columns) = &portal.plan.result_columns {
                    write_frame(stream, &BackendMessage::RowDescription(columns.clone())).await?;
                    portal.row_description_sent = true;
                    return Ok(true);
                }
                let result = match read_metadata(runtime, auth_context, metadata, portal) {
                    Ok(result) => result,
                    Err(err) => {
                        send_error(stream, classify_sqlstate(&err), &err).await?;
                        return Ok(false);
                    }
                };
                emit_row_description_for_result(stream, (runtime, auth_context), &result).await?;
                portal.row_description_sent = true;
                portal.result = Some(result);
                portal.row_offset = 0;
                return Ok(true);
            }
            let before = portal.plan.prepared_id;
            if portal.result.is_none() {
                if let Err((code, message)) =
                    refresh_plan(runtime, auth_context, prepared_registry, &mut portal.plan)
                {
                    send_error(stream, code, &message).await?;
                    return Ok(false);
                }
            }
            if portal.plan.prepared_id != before {
                release_prepared_if_unreferenced(prepared_registry, before, prepared, portals);
            }
            let portal = portals.get_mut(&msg.name).expect("portal was just read");
            let Some(prepared_id) = portal.plan.prepared_id else {
                write_frame(stream, &BackendMessage::NoData).await?;
                return Ok(true);
            };
            if let Some(insert) = prepared_registry.insert_on_conflict_do_select(prepared_id) {
                portal.plan.conflict_columns =
                    emit_insert_conflict_description(stream, runtime, auth_context, &insert)
                        .await?;
                portal.row_description_sent = portal.plan.conflict_columns.is_some();
                return Ok(portal.row_description_sent);
            } else if let Some(columns) = &portal.plan.result_columns {
                write_frame(stream, &BackendMessage::RowDescription(columns.clone())).await?;
                portal.row_description_sent = true;
            } else if is_ask_query(&portal.plan.sql) {
                emit_ask_row_description(stream).await?;
                portal.row_description_sent = true;
            } else if is_row_returning_query(&portal.plan.sql) && {
                let mut read = true;
                prepared_registry.with_shape(prepared_id, |shape| {
                    read = !matches!(
                        shape,
                        reddb_rql::ast::QueryExpr::Insert(_)
                            | reddb_rql::ast::QueryExpr::Update(_)
                            | reddb_rql::ast::QueryExpr::Delete(_)
                    );
                });
                read
            } {
                let result = match run_plan(
                    runtime,
                    auth_context,
                    prepared_registry,
                    &mut portal.plan,
                    &portal.params,
                    true,
                ) {
                    Ok(result) => result,
                    Err((code, message)) => {
                        send_error(stream, code, &message).await?;
                        return Ok(false);
                    }
                };
                emit_row_description_for_result(stream, (runtime, auth_context), &result).await?;
                portal.row_description_sent = true;
                if locking_select(&portal.plan.sql).is_none() {
                    portal.result = Some(result);
                }
                portal.row_offset = 0;
                if portal.plan.prepared_id != Some(prepared_id) {
                    release_prepared_if_unreferenced(
                        prepared_registry,
                        Some(prepared_id),
                        prepared,
                        portals,
                    );
                }
            } else {
                write_frame(stream, &BackendMessage::NoData).await?;
            }
        }
    }
    Ok(true)
}

fn read_metadata(
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    query: MetadataQuery,
    portal: &PgPortal,
) -> Result<crate::runtime::OwnedQueryResult, String> {
    if transaction_status() == TransactionStatus::Failed {
        return Err(FAILED_TRANSACTION.to_string());
    }
    execute_with_pg_auth_context(auth, || {
        let result = query.read(runtime, &portal.params)?;
        runtime.own_query_result(crate::runtime::RuntimeQueryResult {
            query: portal.plan.sql.clone(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "select",
            engine: "pg-catalog",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        })
    })
    .map_err(|e| e.to_string())
}

async fn handle_execute<S>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    prepared: &HashMap<String, PgPreparedStatement>,
    portals: &mut HashMap<String, PgPortal>,
    msg: super::protocol::ExecuteMessage,
) -> Result<bool, PgWireError>
where
    S: AsyncWrite + Unpin,
{
    let Some(portal) = portals.get_mut(&msg.portal) else {
        send_error(
            stream,
            "34000",
            &format!("portal {:?} does not exist", msg.portal),
        )
        .await?;
        return Ok(false);
    };
    if (portal.completed_rows.is_some() || portal.result.is_some())
        && transaction_status() == TransactionStatus::Failed
    {
        send_error(stream, "25P02", FAILED_TRANSACTION).await?;
        return Ok(false);
    }
    if let Some(command) = portal.completed_rows {
        write_frame(stream, &BackendMessage::CommandComplete(command.tag(0))).await?;
        return Ok(true);
    }
    if let Some(metadata) = portal.metadata {
        if portal.result.is_none() {
            match read_metadata(runtime, auth_context, metadata, portal) {
                Ok(result) => portal.result = Some(result),
                Err(err) => {
                    send_error(stream, classify_sqlstate(&err), &err).await?;
                    return Ok(false);
                }
            }
        }
    } else {
        let Some(prepared_id) = portal.plan.prepared_id else {
            write_frame(stream, &BackendMessage::EmptyQueryResponse).await?;
            return Ok(true);
        };
        // Rows that were read before a definition changed stay as they are.
        if portal.result.is_none() {
            if prepared_registry.ddl_epoch(prepared_id).is_none() {
                send_error(stream, "26000", "prepared statement does not exist").await?;
                return Ok(false);
            }
            let read_only = SESSION.try_with(Session::is_read_only).ok();
            let ran = run_plan(
                runtime,
                auth_context,
                prepared_registry,
                &mut portal.plan,
                &portal.params,
                false,
            );
            if SESSION.try_with(Session::is_read_only).ok() != read_only {
                super::sql_session::report_read_only(stream).await?;
            }
            let replaced = portal.plan.prepared_id != Some(prepared_id);
            let failed = match ran {
                Ok(result) => {
                    portal.result = Some(result);
                    portal.row_offset = 0;
                    None
                }
                Err(error) => Some(error),
            };
            if replaced {
                release_prepared_if_unreferenced(
                    prepared_registry,
                    Some(prepared_id),
                    prepared,
                    portals,
                );
            }
            if let Some((code, message)) = failed {
                send_error(stream, code, &message).await?;
                return Ok(false);
            }
        }
    }
    let portal = portals.get_mut(&msg.portal).expect("portal was just read");
    let result = portal.result.as_ref().expect("portal result populated");
    match emit_portal_execution(
        stream,
        (runtime, auth_context),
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
        Err(err) => {
            let code = classify_sqlstate(&err);
            send_error(stream, code, &err).await?;
            Ok(false)
        }
    }
}

async fn handle_close<S>(
    stream: &mut S,
    prepared_registry: &PreparedRegistry,
    prepared: &mut HashMap<String, PgPreparedStatement>,
    portals: &mut HashMap<String, PgPortal>,
    msg: super::protocol::CloseMessage,
) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
    let prepared_id = match msg.target {
        DescribeTarget::Statement => prepared
            .remove(&msg.name)
            .and_then(|stmt| stmt.plan.prepared_id),
        DescribeTarget::Portal => portals
            .remove(&msg.name)
            .and_then(|portal| portal.plan.prepared_id),
    };
    release_prepared_if_unreferenced(prepared_registry, prepared_id, prepared, portals);
    write_frame(stream, &BackendMessage::CloseComplete).await
}

fn release_prepared_if_unreferenced(
    prepared_registry: &PreparedRegistry,
    prepared_id: Option<PreparedId>,
    prepared: &HashMap<String, PgPreparedStatement>,
    portals: &HashMap<String, PgPortal>,
) {
    let Some(id) = prepared_id else { return };
    let statement_references_id = prepared
        .values()
        .any(|statement| statement.plan.prepared_id == prepared_id);
    let portal_references_id = portals
        .values()
        .any(|portal| portal.plan.prepared_id == prepared_id);
    if !statement_references_id && !portal_references_id {
        prepared_registry.release(id);
    }
}

fn bind_pg_params(
    stmt: &PgPreparedStatement,
    msg: &super::protocol::BindMessage,
) -> Result<Vec<ParamValue>, String> {
    if !matches!(msg.param_format_codes.len(), 0 | 1)
        && msg.param_format_codes.len() != msg.params.len()
    {
        return Err("Bind format count must be 0, 1, or match parameter count".to_string());
    }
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
            let name = match &name.token {
                Token::Ident(name) => name.to_ascii_lowercase(),
                Token::QuotedIdent(name) => name.clone(),
                _ => return None,
            };
            tokens = rest;
            Some(name)
        }
        _ => None,
    };
    let prefix = match tokens {
        // RedDB's exclusive reservation also covers NO KEY UPDATE reads.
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

fn execute_temporary(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    sql: &str,
    params: &[ParamValue],
) -> Option<crate::RedDBResult<crate::runtime::OwnedQueryResult>> {
    use crate::runtime::temporary_tables::TemporaryTables;
    if !TemporaryTables::may_create(sql) && !references_temporary_table(sql) {
        return None;
    }
    SESSION
        .try_with(|session| {
            let tables = session.temporary.get_or_init(Mutex::default);
            run_runtime_blocking(|| {
                execute_with_pg_auth_context(auth_context, || {
                    let values = params.iter().cloned().map(Value::from).collect::<Vec<_>>();
                    tables
                        .lock()
                        .expect("session temporary tables")
                        .try_execute(runtime, sql, &values)?
                        .map(|result| runtime.own_query_result(result))
                        .transpose()
                })
            })
            .transpose()
        })
        .ok()
        .flatten()
}

fn execute_pg_query_result(
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    prepared_registry: &PreparedRegistry,
    prepared_id: PreparedId,
    sql: &str,
    params: &[ParamValue],
) -> Result<crate::runtime::OwnedQueryResult, String> {
    if let Some(result) = recover_failed_transaction(runtime, auth_context, sql) {
        return result.map_err(|error| error.to_string());
    }
    let setting = parse_isolation_command(sql);
    if let Ok(Some(IsolationCommand::ReadOnlySession { read_only, local })) = setting {
        super::sql_session::choose_read_only(read_only, local)?;
        let set = crate::runtime::RuntimeQueryResult::ok_message(
            sql.to_string(),
            "default_transaction_read_only set",
            if starts_with_word(sql, "RESET") {
                "reset_settings"
            } else {
                "set_setting"
            },
        );
        return runtime
            .own_query_result(set)
            .map_err(|error| error.to_string());
    }
    if SESSION.try_with(Session::is_read_only).unwrap_or(false) {
        if locking_select(sql).is_some() {
            return Err(crate::RedDBError::ReadOnly(
                "cannot execute SELECT FOR UPDATE in a read-only session".to_string(),
            )
            .to_string());
        }
        crate::runtime::query_request::check_session_read_only_sql(sql, None)
            .map_err(|error| error.to_string())?;
    }
    if let Some(result) = execute_temporary(runtime, auth_context, sql, params) {
        return result.map_err(|error| error.to_string());
    }
    if sets_local_tenant(sql) || !matches!(setting, Ok(None)) {
        return execute_with_pg_auth_context(auth_context, || {
            runtime
                .execute_query(sql)
                .and_then(|result| runtime.own_query_result(result))
        })
        .map_err(|error| error.to_string());
    }
    // Fast path for Extended Query (`Parse`/`Bind`/`Execute`) single-parameter
    // indexed point lookups and 3-parameter composite range+LIMIT pagination:
    // avoid cloning the prepared AST and allocating `QueryRequestExecutor`
    // bindings when the compiled plan can satisfy the query directly with
    // identical MVCC/DDL/auth/RLS guards. In a cluster this server may hold only
    // a part of the rows, so the executor asks the owners of the others.
    if matches!(params.len(), 1 | 3)
        && !runtime.has_cluster_coordinator()
        && sql
            .trim_start()
            .get(..6)
            .is_some_and(|p| p.eq_ignore_ascii_case("select"))
        && transaction_status() != TransactionStatus::Failed
        && locking_select(sql).is_none()
        && pg_scalar_select_param_index(sql).is_none()
        && prepared_registry.ddl_epoch(prepared_id) == Some(runtime.ddl_epoch())
    {
        let fast = if params.len() == 1 {
            let value = Value::from(params[0].clone());
            let look_up = || {
                execute_with_pg_auth_context(auth_context, || {
                    runtime
                        .try_fast_param_indexed_lookup(sql, std::slice::from_ref(&value))
                        .map(|res| res.and_then(|r| runtime.own_query_result(r)))
                })
            };
            if runtime.looks_up_directly() {
                run_directly(look_up)
            } else {
                run_runtime_blocking(look_up)
            }
        } else {
            let values = [
                Value::from(params[0].clone()),
                Value::from(params[1].clone()),
                Value::from(params[2].clone()),
            ];
            run_runtime_blocking(|| {
                execute_with_pg_auth_context(auth_context, || {
                    runtime
                        .try_fast_param_range_limit_lookup(sql, &values)
                        .map(|res| res.and_then(|r| runtime.own_query_result(r)))
                })
            })
        };
        if let Some(res) = fast {
            return res.map_err(|err| err.to_string());
        }
    }
    let executor = QueryRequestExecutor::new(runtime, prepared_registry);
    let bound = executor
        .bind(QueryRequest::prepared(prepared_id, params.to_vec()).pinned())
        .map_err(|err| err.to_string())?;
    if let Some(lock) = locking_select(sql) {
        let expr = bound.prepared_expr().ok_or("missing locking query plan")?;
        return run_runtime_blocking(|| {
            execute_with_pg_auth_context(auth_context, || {
                runtime
                    .select_for_update(expr, lock.relation.as_deref(), lock.nowait)
                    .and_then(|mut result| {
                        // Keep the SELECT projections available to RowDescription.
                        result.query = lock.body.to_string();
                        runtime.own_query_result(result)
                    })
            })
        })
        .map_err(|error| error.to_string());
    }
    if pg_scalar_select_param_index(sql).is_some() {
        let values = params.iter().cloned().map(Value::from).collect::<Vec<_>>();
        if let Some(result) = try_execute_pg_scalar_select(sql, &values) {
            return runtime
                .own_query_result(result)
                .map_err(|error| error.to_string());
        }
    }
    if params.is_empty() {
        let catalog =
            execute_with_pg_auth_context(auth_context, || translate_pg_catalog_query(runtime, sql));
        return match catalog {
            Ok(Some(result)) => runtime
                .own_query_result(crate::runtime::RuntimeQueryResult {
                    query: sql.to_string(),
                    mode: reddb_rql::modes::QueryMode::Sql,
                    statement: "select",
                    engine: "pg-catalog",
                    result,
                    affected_rows: 0,
                    statement_type: "select",
                    bookmark: None,
                    notice: None,
                })
                .map_err(|error| error.to_string()),
            Ok(None) if runtime.begins_directly(sql) => run_directly(|| {
                execute_with_pg_auth_context(auth_context, || {
                    runtime
                        .execute_client_query_under_commit_policy(sql)
                        .and_then(|result| runtime.own_query_result(result))
                })
            })
            .map_err(|err| err.to_string()),
            Ok(None) => run_runtime_blocking(|| {
                execute_with_pg_auth_context(auth_context, || {
                    // Utility statements use the full dispatcher after registry validation.
                    // Their zero-parameter SQL can be reparsed without losing bindings;
                    // data queries retain the cached prepared shape on repeated Execute.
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
                        runtime
                            .execute_client_query_under_commit_policy(sql)
                            .and_then(|result| runtime.own_query_result(result))
                    }
                })
            })
            .map_err(|err| err.to_string()),
            Err(err) => Err(err.to_string()),
        };
    }

    run_runtime_blocking(|| {
        execute_with_pg_auth_context(auth_context, || executor.execute_bound(bound))
    })
    .map_err(|err| err.to_string())
}

fn try_execute_pg_scalar_select(
    sql: &str,
    params: &[Value],
) -> Option<crate::runtime::RuntimeQueryResult> {
    let index = pg_scalar_select_param_index(sql)?;
    let value = params.get(index)?.clone();
    let mut result = UnifiedResult::with_columns(vec!["?column?".to_string()]);
    let mut record = UnifiedRecord::new();
    record.set("?column?", value);
    result.push(record);
    Some(crate::runtime::RuntimeQueryResult {
        query: sql.to_string(),
        mode: reddb_rql::modes::QueryMode::Sql,
        statement: "select",
        engine: "pg-wire",
        result,
        affected_rows: 0,
        statement_type: "select",
        bookmark: None,
        notice: None,
    })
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
    // Caller sits on opening `'`.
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

fn rewrite_pg_parameter_casts(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut cursor = 0;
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
                out.push_str(&sql[cursor..param_start]);
                out.push_str(&sql[param_start..param_end]);
                cursor = pos;
                continue;
            }
        }
    }
    out.push_str(&sql[cursor..]);
    out
}

fn infer_pg_cast_param_type_oids(sql: &str) -> Vec<(usize, u32)> {
    let mut out = Vec::new();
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
        pos += 1;
        let digits_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if digits_start == pos {
            continue;
        }
        let Some(param_index) = sql[digits_start..pos]
            .parse::<usize>()
            .ok()
            .and_then(|idx| idx.checked_sub(1))
        else {
            continue;
        };
        if pos + 2 > bytes.len() || &bytes[pos..pos + 2] != b"::" {
            continue;
        }
        pos += 2;
        let type_start = pos;
        pos = pg_parameter_cast_end(bytes, pos);
        if type_start == pos {
            continue;
        }
        if let Some(oid) = pg_cast_type_oid(&sql[type_start..pos]) {
            out.push((param_index, oid));
        }
    }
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
    // Optional numeric type modifier such as `(255)` or `(10, 2)`.
    if pos < bytes.len() && bytes[pos] == b'(' {
        let mut scan = pos + 1;
        let mut saw_digit = false;
        let mut ok = false;
        while scan < bytes.len() {
            match bytes[scan] {
                b'0'..=b'9' => {
                    saw_digit = true;
                    scan += 1;
                }
                b',' | b' ' | b'\t' => scan += 1,
                b')' if saw_digit => {
                    pos = scan + 1;
                    ok = true;
                    break;
                }
                _ => break,
            }
        }
        let _ = ok;
    }
    // Optional `with time zone` / `without time zone` after `timestamp` or `time`.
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

fn is_row_returning_query(sql: &str) -> bool {
    let trimmed = sql.trim_start().to_ascii_lowercase();
    trimmed.starts_with("select")
        || trimmed.starts_with("with")
        || trimmed.starts_with("ask")
        || trimmed.starts_with("search")
        || trimmed.starts_with("vector")
        || trimmed.starts_with("hybrid")
}

fn is_ask_query(sql: &str) -> bool {
    sql.trim_start().to_ascii_lowercase().starts_with("ask")
}

/// Drive the PG-Wire authentication handshake after a `StartupMessage`.
///
/// Posture:
///   * Auth store enabled → request `AuthenticationCleartextPassword`,
///     read the client's `PasswordMessage`, and verify it against the same
///     auth store the native transports use. Success installs the resolved
///     identity; failure emits `28P01` and closes the socket.
///   * No auth store enabled + loopback bind → legacy trust: send
///     `AuthenticationOk` with no credentials required (`None` context).
///   * No auth store enabled + non-loopback bind → refuse with `28P01`;
///     an unconfigured listener must never grant unauthenticated access
///     off loopback.
///
/// TLS posture: a cleartext password may only cross an *unencrypted* link
/// on a loopback bind. On a non-loopback bind we refuse to even challenge
/// for a password unless the connection is already over TLS (`over_tls`),
/// so a client using `sslmode=disable` against a remote listener never
/// leaks its password in the clear. Loopback and TLS connections are
/// challenged as before.
///
/// Returns `Ok(Some(context))` once the connection is ready for queries
/// (`context` is `None` for trust connections), or `Ok(None)` when
/// authentication failed and the error frame has already been sent.
///
/// Failures give the same `28P01` "password authentication failed" for a
/// wrong password and a missing user, so there is no user-existence oracle.
async fn authenticate_startup<S>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    config: &PgWireConfig,
    tls: Option<TlsBinding<'_>>,
    params: &super::protocol::StartupParams,
) -> Result<Option<Option<PgAuthContext>>, PgWireError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let auth_store = runtime.auth_store().filter(|store| store.is_enabled());
    let Some(auth_store) = auth_store else {
        // No credentials configured: trust survives for loopback only.
        if !config.scram_auth && is_loopback_bind(&config.bind_addr) {
            return Ok(Some(None));
        }
        send_error(stream, "28P01", "password authentication failed").await?;
        return Ok(None);
    };

    // Refuse to challenge for a cleartext password over an unencrypted
    // non-loopback link: it would traverse the network in the clear.
    // Clients must connect with `sslmode=require` (TLS) to authenticate
    // against a remote bind.
    if config.scram_auth {
        let principal =
            crate::auth::UserId::from_parts(params.get("tenant"), params.get("user").unwrap_or(""));
        let source = crate::wire::admission::connection_peer();
        // Refused before the SASL exchange starts: no salt, no proof check.
        let attempt = match auth_store.admit_scram_login(
            principal.tenant.as_deref(),
            &principal.username,
            source,
        ) {
            Ok(attempt) => attempt,
            Err(err @ crate::auth::AuthError::RateLimited(_)) => {
                send_error(stream, "53400", &err.to_string()).await?;
                return Ok(None);
            }
            Err(_) => {
                send_error(stream, "28P01", "password authentication failed").await?;
                return Ok(None);
            }
        };
        // An exchange that errors out drops `attempt`, which releases it.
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

    write_frame(stream, &BackendMessage::AuthenticationCleartextPassword).await?;
    let password = match read_frame(stream).await? {
        FrontendMessage::PasswordMessage(payload) => password_from_message(&payload),
        // Anything other than a PasswordMessage is a protocol violation
        // here; treat it as an auth failure rather than leaking detail.
        _ => None,
    };
    let username = params.get("user").unwrap_or("");
    let tenant = params.get("tenant");
    let Some(password) = password else {
        send_error(stream, "28P01", "password authentication failed").await?;
        return Ok(None);
    };
    // Throttled before the Argon2 verification; the error names neither
    // the account nor whether it exists. A missing user and a wrong password
    // both surface as the same error class — no user-existence oracle leaks
    // over the wire.
    let source = crate::wire::admission::connection_peer();
    let (session, lease) = match auth_store.guarded_password_login(tenant, username, source, || {
        auth_store.authenticate_connection(tenant, username, &password)
    }) {
        Ok(authenticated) => authenticated,
        Err(err @ crate::auth::AuthError::RateLimited(_)) => {
            send_error(stream, "53400", &err.to_string()).await?;
            return Ok(None);
        }
        Err(_) => {
            send_error(stream, "28P01", "password authentication failed").await?;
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

async fn send_startup_ready<S>(
    stream: &mut S,
    config: &PgWireConfig,
    params: &super::protocol::StartupParams,
    session: &Session,
) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
    // Authentication has succeeded (or trust applies): signal AuthenticationOk.
    write_frame(stream, &BackendMessage::AuthenticationOk).await?;

    // Standard ParameterStatus frames. Drivers gate capabilities on these.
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
        write_frame(
            stream,
            &BackendMessage::ParameterStatus {
                name: name.to_string(),
                value: value.to_string(),
            },
        )
        .await?;
    }

    write_frame(
        stream,
        &BackendMessage::BackendKeyData {
            pid: session.pid,
            key: session.key().to_vec(),
        },
    )
    .await?;

    write_frame(stream, &BackendMessage::ReadyForQuery(transaction_status())).await?;
    Ok(())
}

/// Skip empty statements and leading PostgreSQL comments. Stop at the first SQL
/// token so comment markers in literals, identifiers or dollar-quotes stay intact.
/// Bare VALUES means positional table columns on a PG connection. RedDB also
/// supports document-body inserts, so only expand a declared SQL table.
fn pg_insert_columns(runtime: &RedDBRuntime, sql: &str) -> Option<String> {
    use reddb_rql::{Lexer, Token};
    if !sql
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("insert"))
    {
        return None;
    }
    // Fast skip before instantiating Lexer: `INSERT INTO table (col1, ...) VALUES`
    // has a `(` before any `VALUES` keyword and never needs positional expansion.
    let rest = sql[6..].trim_start();
    if let Some(after_into) = rest
        .get(..4)
        .filter(|p| p.eq_ignore_ascii_case("into"))
        .map(|_| rest[4..].trim_start())
    {
        // Advance past an unquoted table identifier and whitespace.
        if let Some(first_byte) = after_into.as_bytes().first() {
            if first_byte.is_ascii_alphabetic() || *first_byte == b'_' {
                let id_end = after_into
                    .bytes()
                    .position(|b| !(b.is_ascii_alphanumeric() || b == b'_' || b == b'.'))
                    .unwrap_or(after_into.len());
                if after_into[id_end..].trim_start().starts_with('(') {
                    return None;
                }
            }
        }
    }
    let mut tokens = Lexer::new(sql);
    if tokens.next_token().ok()?.token != Token::Insert
        || tokens.next_token().ok()?.token != Token::Into
    {
        return None;
    }
    let name = match tokens.next_token().ok()?.token {
        Token::Ident(n) => n.to_ascii_lowercase(),
        Token::QuotedIdent(n) => n,
        _ => return None,
    };
    let values = tokens.next_token().ok()?;
    if values.token != Token::Values {
        return None;
    }
    let contract = runtime.db().collection_contract_arc(&name)?;
    let table = contract.table_def.as_ref()?;
    let columns = table
        .columns
        .iter()
        .map(|c| format!("\"{}\"", c.name.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    let (prefix, suffix) = sql.split_at_checked(values.start.offset as usize)?;
    Some(format!("{prefix}({columns}) {suffix}"))
}

/// Expand an unqualified wildcard for a single declared SQL table.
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
    if !matches!(
        query.source,
        None | Some(reddb_rql::ast::TableSource::Name(_))
    ) {
        return None;
    }
    let contract = runtime.db().collection_contract_arc(&query.table)?;
    let columns = &contract.table_def.as_ref()?.columns;
    if columns.is_empty() {
        return None;
    }
    let projection = columns
        .iter()
        .map(|column| format!("\"{}\"", column.name.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    let mut expanded = sql.to_owned();
    expanded.replace_range(
        star.start.offset as usize..star.end.offset as usize,
        &projection,
    );
    Some(expanded)
}

/// Bind relation wildcards to the declared columns before handing the SQL to
/// the native planner. The original join, filters and ACL checks still run.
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
        let qualifier = match &name.token {
            Token::Ident(name) => name.to_ascii_lowercase(),
            Token::QuotedIdent(name) => name.clone(),
            _ => continue,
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
            QueryExpr::Table(table)
                if matches!(
                    table.source,
                    None | Some(reddb_rql::ast::TableSource::Name(_))
                ) =>
            {
                inputs.push(table);
            }
            _ => return None,
        }
    }
    let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    let mut output = sql.to_owned();
    for (span, qualifier) in stars.into_iter().rev() {
        let mut matches = inputs
            .iter()
            .filter(|table| table.alias.as_ref().unwrap_or(&table.table) == &qualifier);
        let table = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        let contract = runtime.db().collection_contract_arc(&table.table)?;
        let def = contract.table_def.as_ref()?;
        if def.columns.is_empty() {
            return None;
        }
        let relation = quote(&qualifier);
        let columns = def
            .columns
            .iter()
            .map(|column| format!("{relation}.{}", quote(&column.name)))
            .collect::<Vec<_>>()
            .join(", ");
        output.replace_range(span, &columns);
    }
    Some(output)
}

fn pg_query_body(mut sql: &str) -> Result<&str, &'static str> {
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

fn pg_prepared_body(sql: &str) -> Result<&str, &'static str> {
    let query = pg_query_body(sql)?;
    if !query.contains(';') {
        return Ok(query);
    }
    // Pass the lexer's single statement to the planner, excluding its terminator.
    // A semicolon in a literal or comment is still part of the SQL.
    let statements = pg_query_statements(query);
    if let [statement] = statements.as_slice() {
        Ok(statement.trim_end())
    } else {
        Err("cannot insert multiple commands into a prepared statement")
    }
}

fn pg_query_statements(body: &str) -> Vec<&str> {
    let mut statements = Vec::new();
    if body.contains(';') {
        // Use byte offsets from the SQL lexer so separators inside literals and comments stay data.
        if let Ok(tokens) = reddb_rql::Lexer::new(body).tokenize() {
            let mut start = 0;
            for token in tokens {
                if token.token == reddb_rql::Token::Semi {
                    let end = token.start.offset as usize;
                    if let Some(stmt) = body
                        .get(start..end)
                        .filter(|s| !pg_query_body(s).is_ok_and(str::is_empty))
                    {
                        statements.push(stmt);
                    }
                    start = end + 1;
                }
            }
            if let Some(stmt) = body
                .get(start..)
                .filter(|s| !pg_query_body(s).is_ok_and(str::is_empty))
            {
                statements.push(stmt);
            }
        }
    }
    if statements.is_empty() {
        statements.push(body);
    }
    statements
}

struct SimplePrepared<'a> {
    registry: &'a PreparedRegistry,
    statements: &'a mut HashMap<String, PgPreparedStatement>,
    portals: &'a HashMap<String, PgPortal>,
}

async fn handle_simple_query<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    logical_db: Option<&str>,
    snapshot: &mut super::replication::SyncSnapshot,
    mut prepared: SimplePrepared<'_>,
    sql: &str,
) -> Result<(), PgWireError> {
    let statements = pg_query_statements(sql.trim_end().trim_end_matches(';').trim_end());
    let multi = statements.len() > 1;
    let mut implicit = false;
    let control = |sql| {
        run_runtime_blocking(|| {
            execute_with_pg_auth_context(auth_context, || {
                runtime.execute_client_query_under_commit_policy(sql)
            })
        })
    };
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
        handle_simple_statement(
            stream,
            runtime,
            auth_context,
            logical_db,
            snapshot,
            &mut prepared,
            statement,
        )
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
    write_frame(stream, &BackendMessage::ReadyForQuery(transaction_status())).await
}

async fn handle_simple_statement<S>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    logical_db: Option<&str>,
    snapshot: &mut super::replication::SyncSnapshot,
    prepared: &mut SimplePrepared<'_>,
    sql: &str,
) -> Result<(), PgWireError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Empty query convention: PG emits EmptyQueryResponse instead of a
    // CommandComplete. Some clients (psql `\;`) rely on this.
    let sql = match pg_query_body(sql) {
        Ok(body) => body,
        Err(message) => {
            send_error(stream, "42601", message).await?;
            return Ok(());
        }
    };
    if sql.is_empty() {
        write_frame(stream, &BackendMessage::EmptyQueryResponse).await?;
        return Ok(());
    }

    let first_word = sql
        .split(|c: char| c.is_ascii_whitespace() || c == '(' || c == ';')
        .next()
        .unwrap_or("");
    let is_plain_dml = first_word.eq_ignore_ascii_case("INSERT")
        || first_word.eq_ignore_ascii_case("UPDATE")
        || first_word.eq_ignore_ascii_case("DELETE");

    if let Some(result) = recover_failed_transaction(runtime, auth_context, sql) {
        match result {
            Ok(result) => emit_success_result(stream, (runtime, auth_context), &result).await?,
            Err(error) => {
                send_error(
                    stream,
                    classify_sqlstate(&error.to_string()),
                    &crate::api::client_facing_message(&error),
                )
                .await?
            }
        }
        return Ok(());
    }
    if SESSION.with(Session::is_read_only)
        && (is_plain_dml
            || crate::runtime::temporary_tables::TemporaryTables::may_create(sql)
            || (references_temporary_table(sql)
                && crate::runtime::query_request::check_session_read_only_sql(sql, None).is_err()))
    {
        send_error(
            stream,
            "25006",
            "read-only violation: session is in read-only mode; write statement rejected",
        )
        .await?;
        return Ok(());
    }
    if let Some(result) = execute_temporary(runtime, auth_context, sql, &[]) {
        match result {
            Ok(result) => emit_success_result(stream, (runtime, auth_context), &result).await?,
            Err(error) => {
                send_error(
                    stream,
                    classify_sqlstate(&error.to_string()),
                    &crate::api::client_facing_message(&error),
                )
                .await?
            }
        }
        return Ok(());
    }
    let expanded = if is_plain_dml {
        if first_word.eq_ignore_ascii_case("INSERT") {
            pg_insert_columns(runtime, sql)
        } else {
            None
        }
    } else {
        pg_insert_columns(runtime, sql)
            .or_else(|| pg_declared_table_star(runtime, sql))
            .or_else(|| pg_qualified_wildcards(runtime, sql))
    };
    let sql = expanded.as_deref().unwrap_or(sql);
    if is_plain_dml {
        let query_result = run_runtime_blocking(|| {
            execute_with_pg_auth_context(auth_context, || {
                runtime
                    .execute_client_query_under_commit_policy(sql)
                    .and_then(|result| runtime.own_query_result(result))
            })
        });
        match query_result {
            Ok(result) => {
                emit_success_result(stream, (runtime, auth_context), &result).await?;
            }
            Err(err) => {
                let message = err.to_string();
                let sqlstate = classify_sqlstate(&message);
                send_error(stream, sqlstate, &crate::api::client_facing_message(&err)).await?;
            }
        }
        return Ok(());
    }
    if SESSION.with(Session::is_read_only) && is_pg_publication_ddl(sql) {
        send_error(
            stream,
            "25006",
            "read-only violation: session is in read-only mode; write statement rejected",
        )
        .await?;
        return Ok(());
    }
    if super::replication::publication_ddl(stream, runtime, auth_context, sql, transaction_status())
        .await?
    {
        return Ok(());
    }
    if let Some(db) = logical_db {
        if transaction_status() == TransactionStatus::Idle {
            *snapshot = Default::default();
        }
        if first_word.eq_ignore_ascii_case("DROP_REPLICATION_SLOT")
            && (SESSION.with(Session::is_read_only)
                || snapshot.read_only
                || runtime.check_transaction_write().is_err())
        {
            send_error(
                stream,
                "25006",
                "read-only violation: cannot drop a replication slot in a read-only session or transaction",
            )
            .await?;
            return Ok(());
        }
        if super::replication::command(stream, runtime, auth_context, db, snapshot, sql).await? {
            return Ok(());
        }
    }
    if SESSION.with(Session::is_read_only) && is_pg_copy_from(sql) {
        send_error(
            stream,
            "25006",
            "read-only violation: cannot execute COPY FROM in a read-only session",
        )
        .await?;
        return Ok(());
    }
    if super::copy_csv::handle(stream, runtime, auth_context, sql).await? {
        return Ok(());
    }
    if sql_prepared_command(stream, runtime, auth_context, prepared, sql).await? {
        return Ok(());
    }
    if super::sql_session::cursors(stream, runtime, auth_context, sql).await? {
        return Ok(());
    }
    if super::sql_session::notifications(stream, sql).await? {
        return Ok(());
    }
    if super::sql_session::settings(stream, runtime, auth_context, sql).await? {
        return Ok(());
    }
    if is_discard_all(sql) {
        if transaction_status() != TransactionStatus::Idle {
            send_error(
                stream,
                "25001",
                "DISCARD ALL cannot run inside a transaction block",
            )
            .await?;
            return Ok(());
        }
        release_all_statements(prepared);
        super::sql_session::discard_session(stream).await?;
        write_frame(
            stream,
            &BackendMessage::CommandComplete("DISCARD ALL".into()),
        )
        .await?;
        return Ok(());
    }
    if let Some(tag) = pg_session_compat_command_tag(sql) {
        write_frame(stream, &BackendMessage::CommandComplete(tag.to_string())).await?;
        return Ok(());
    }

    if let Some(lock) = locking_select(sql) {
        if SESSION.with(Session::is_read_only) {
            send_error(
                stream,
                "25006",
                "read-only violation: cannot execute SELECT FOR UPDATE in a read-only session",
            )
            .await?;
            return Ok(());
        }
        let result = run_runtime_blocking(|| {
            execute_with_pg_auth_context(auth_context, || {
                reddb_rql::modes::parse_multi(lock.body)
                    .map_err(|err| err.to_string())
                    .and_then(|expr| {
                        runtime
                            .select_for_update(&expr, lock.relation.as_deref(), lock.nowait)
                            .and_then(|mut result| {
                                result.query = lock.body.to_string();
                                runtime.own_query_result(result)
                            })
                            .map_err(|err| err.to_string())
                    })
            })
        });
        match result {
            Ok(result) => emit_success_result(stream, (runtime, auth_context), &result).await?,
            Err(err) => send_error(stream, classify_sqlstate(&err), &err).await?,
        }
        return Ok(());
    }
    let catalog = execute_with_pg_auth_context(auth_context, || match MetadataQuery::parse(sql) {
        Some(query) if query.arity() == 0 => query.read(runtime, &[]).map(Some),
        _ => translate_pg_catalog_query(runtime, sql),
    });
    let query_result = match catalog {
        Ok(Some(result)) => runtime.own_query_result(crate::runtime::RuntimeQueryResult {
            query: sql.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "select",
            engine: "pg-catalog",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }),
        Ok(None) => {
            let execute = || {
                execute_with_pg_auth_context(auth_context, || {
                    crate::runtime::query_request::check_session_read_only_sql(sql, None)?;
                    runtime
                        .execute_client_query_under_commit_policy(sql)
                        .and_then(|result| runtime.own_query_result(result))
                })
            };
            if runtime.begins_directly(sql) {
                run_directly(execute)
            } else {
                run_runtime_blocking(execute)
            }
        }
        Err(err) => Err(err),
    };

    match query_result {
        Ok(result) => {
            emit_success_result(stream, (runtime, auth_context), &result).await?;
        }
        Err(err) => {
            // PG SQLSTATE class 42 covers syntax / binding errors; we use
            // 42P01 (undefined_table) and 42601 (syntax_error) when we can
            // detect; otherwise fall back to XX000 (internal error).
            let code = classify_sqlstate(&err.to_string());
            send_error(stream, code, &crate::api::client_facing_message(&err)).await?;
        }
    }

    Ok(())
}

fn release_all_statements(prepared: &mut SimplePrepared<'_>) {
    for statement in std::mem::take(prepared.statements).into_values() {
        release_prepared_if_unreferenced(
            prepared.registry,
            statement.plan.prepared_id,
            prepared.statements,
            prepared.portals,
        );
    }
}

fn starts_with_word(sql: &str, word: &str) -> bool {
    sql.split_ascii_whitespace()
        .next()
        .is_some_and(|first| first.eq_ignore_ascii_case(word))
}

/// Connection pools send it before another client gets the connection.
fn is_discard_all(sql: &str) -> bool {
    let mut words = sql.trim_end_matches(';').split_ascii_whitespace();
    let mut next = |word: &str| words.next().is_some_and(|w| w.eq_ignore_ascii_case(word));
    next("DISCARD") && next("ALL") && words.next().is_none()
}

async fn sql_prepared_command<S: AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    prepared: &mut SimplePrepared<'_>,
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
            [token, rest @ ..]
                if command == "DEALLOCATE"
                    && matches!(&token.token, Token::Ident(word) if word.eq_ignore_ascii_case("PREPARE")) =>
            {
                rest
            }
            _ => rest,
        };
        let [name, rest @ ..] = rest else {
            return Err(invalid());
        };
        let name = match &name.token {
            Token::Ident(name) => name.to_ascii_lowercase(),
            Token::QuotedIdent(name) => name.clone(),
            Token::All if command == "DEALLOCATE" && rest.is_empty() => {
                release_all_statements(prepared);
                return Ok(None);
            }
            _ => return Err(invalid()),
        };
        match command.as_str() {
            "PREPARE" => {
                let as_index = rest
                    .iter()
                    .position(|token| token.token == Token::As)
                    .ok_or_else(invalid)?;
                let [first, ..] = &rest[as_index + 1..] else {
                    return Err(invalid());
                };
                let types = match &rest[..as_index] {
                    [] => Vec::new(),
                    [open, types @ .., close]
                        if open.token == Token::LParen
                            && close.token == Token::RParen
                            && !types.is_empty()
                            && types.len() % 2 == 1 =>
                    {
                        let mut oids = Vec::new();
                        for (i, token) in types.iter().enumerate() {
                            if i % 2 == 1 {
                                if token.token != Token::Comma {
                                    return Err(invalid());
                                }
                            } else {
                                let name = token.token.to_string();
                                let oid = super::parameters::declared_type_oid(&name).ok_or_else(
                                    || ("42704", format!("type {name:?} does not exist")),
                                )?;
                                oids.push(oid);
                            }
                        }
                        oids
                    }
                    _ => return Err(invalid()),
                };
                prepare_statement(
                    runtime,
                    auth,
                    prepared.registry,
                    prepared.statements,
                    prepared.portals,
                    super::protocol::ParseMessage {
                        statement: name,
                        query: sql[first.start.offset as usize..].to_owned(),
                        param_type_oids: types,
                    },
                )?;
                Ok(None)
            }
            "DEALLOCATE" if rest.is_empty() => {
                let statement = prepared
                    .statements
                    .remove(&name)
                    .ok_or_else(|| ("26000", missing_prepared_statement(&name)))?;
                release_prepared_if_unreferenced(
                    prepared.registry,
                    statement.plan.prepared_id,
                    prepared.statements,
                    prepared.portals,
                );
                Ok(None)
            }
            "EXECUTE" => {
                let statement = prepared
                    .statements
                    .get_mut(&name)
                    .ok_or_else(|| ("26000", missing_prepared_statement(&name)))?;
                let params = match rest {
                    [] if statement.plan.param_type_oids.is_empty() => Vec::new(),
                    [open, first, .., close]
                        if open.token == Token::LParen && close.token == Token::RParen =>
                    {
                        sql_execute_params(
                            runtime,
                            auth,
                            &sql[first.start.offset as usize..close.start.offset as usize],
                            &statement.plan.param_type_oids,
                        )?
                    }
                    _ => return Err(invalid()),
                };
                let id = statement
                    .plan
                    .prepared_id
                    .ok_or_else(|| ("0A000", "EXECUTE requires a native SQL statement".into()))?;
                let result = run_plan(
                    runtime,
                    auth,
                    prepared.registry,
                    &mut statement.plan,
                    &params,
                    false,
                );
                if statement.plan.prepared_id != Some(id) {
                    release_prepared_if_unreferenced(
                        prepared.registry,
                        Some(id),
                        prepared.statements,
                        prepared.portals,
                    );
                }
                result.map(Some)
            }
            _ => Err(invalid()),
        }
    })();
    match request {
        Ok(Some(result)) => emit_success_result(stream, (runtime, auth), &result).await?,
        Ok(None) => write_frame(stream, &BackendMessage::CommandComplete(command)).await?,
        Err((code, message)) => send_error(stream, code, &message).await?,
    }
    Ok(true)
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
    if !crate::runtime::query_exec::table_query_is_storage_free(&query)
        || query.select_items.len() != oids.len()
        || query.where_expr.is_some()
        || query.limit.is_some()
        || query.offset.is_some()
    {
        return Err((
            "42601",
            "EXECUTE arguments must match the prepared parameters".into(),
        ));
    }
    let labels: Vec<_> = (0..oids.len())
        .map(|index| format!("arg_{index}"))
        .collect();
    for (item, label) in query.select_items.iter_mut().zip(&labels) {
        let SelectItem::Expr { alias, .. } = item else {
            return Err(("42601", "EXECUTE requires scalar arguments".into()));
        };
        *alias = Some(label.clone());
    }
    let result = run_runtime_blocking(|| {
        execute_with_pg_auth_context(auth, || runtime.execute_query_expr(QueryExpr::Table(query)))
    })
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

/// `SET LOCAL TENANT`, also with a value that is not valid.
fn sets_local_tenant(sql: &str) -> bool {
    !matches!(
        crate::runtime::impl_core::parse_set_local_tenant(sql),
        Ok(None)
    )
}

/// `SET` commands of RedDB. They run like every other statement.
fn is_reddb_set(sql: &str) -> bool {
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

/// Settings of PostgreSQL that drivers send and that change nothing here.
fn pg_session_compat_command_tag(sql: &str) -> Option<&'static str> {
    let lower = sql.trim().trim_end_matches(';').to_ascii_lowercase();
    if lower.starts_with("set ") && !is_reddb_set(sql) {
        return Some("SET");
    }
    None
}

fn parse_pg_bool_setting(value: Option<&str>) -> bool {
    let Some(raw) = value.map(str::trim) else {
        return false;
    };
    raw.eq_ignore_ascii_case("on")
        || raw.eq_ignore_ascii_case("true")
        || raw == "1"
        || raw.eq_ignore_ascii_case("yes")
}

fn is_pg_copy_from(sql: &str) -> bool {
    use reddb_rql::{Lexer, Token};
    let Ok(tokens) = Lexer::new(sql).tokenize() else {
        return false;
    };
    let Some(first) = tokens.first() else {
        return false;
    };
    let is_copy = matches!(&first.token, Token::Ident(word) if word.eq_ignore_ascii_case("COPY"))
        || first.token.to_string().eq_ignore_ascii_case("COPY");
    if !is_copy {
        return false;
    }
    tokens.iter().any(|tok| tok.token == Token::From)
}

fn is_pg_publication_ddl(sql: &str) -> bool {
    use reddb_rql::{Lexer, Token};
    let Ok(tokens) = Lexer::new(sql).tokenize() else {
        return false;
    };
    let Some(first) = tokens.first() else {
        return false;
    };
    let mutating_verb = matches!(first.token, Token::Create | Token::Drop | Token::Alter);
    mutating_verb
        && tokens.iter().any(
            |tok| matches!(&tok.token, Token::Ident(w) if w.eq_ignore_ascii_case("PUBLICATION")),
        )
}

async fn emit_insert_conflict_description<S>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth_context: Option<&PgAuthContext>,
    insert: &reddb_rql::ast::InsertQuery,
) -> Result<Option<Arc<[ColumnDescriptor]>>, PgWireError>
where
    S: AsyncWrite + Unpin,
{
    match insert_conflict_columns(runtime, auth_context, insert) {
        Ok(descriptors) => {
            write_frame(stream, &BackendMessage::RowDescription(descriptors.clone())).await?;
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
    insert: &reddb_rql::ast::InsertQuery,
) -> crate::RedDBResult<Vec<ColumnDescriptor>> {
    execute_with_pg_auth_context(auth_context, || {
        let clause = insert
            .on_conflict
            .as_ref()
            .expect("prepared DO SELECT has conflict clause");
        let names = runtime.validate_insert_conflict_select(insert, clause)?;
        let contract = runtime.db().collection_contract_arc(&insert.table);
        let declared_columns = contract
            .as_deref()
            .map(|contract| contract.declared_columns.as_slice())
            .unwrap_or_default();
        Ok::<_, crate::RedDBError>(
            names
                .into_iter()
                .map(|name| {
                    let type_oid = match name.as_str() {
                        "rid" | "created_at" | "updated_at" => PgOid::Int8.as_u32(),
                        _ => declared_columns
                            .iter()
                            .find(|column| column.name == name)
                            .map_or(PgOid::Text.as_u32(), |column| {
                                super::catalog_views::pg_type_oid(&column.data_type)
                            }),
                    };
                    ColumnDescriptor {
                        name,
                        table_oid: 0,
                        column_attr: 0,
                        type_oid,
                        type_size: -1,
                        type_mod: -1,
                        format: 0,
                    }
                })
                .collect(),
        )
    })
}

pub(super) async fn emit_success_result<S>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &crate::runtime::RuntimeQueryResult,
) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
    if result.statement == "ask" {
        emit_ask_result_row(stream, result).await?;
        write_frame(
            stream,
            &BackendMessage::CommandComplete("SELECT 1".to_string()),
        )
        .await?;
    } else if result_returns_rows(result) {
        emit_result_row_description(stream, catalog, result).await?;
        emit_result_data_rows(stream, &result.result).await?;
        write_frame(
            stream,
            &BackendMessage::CommandComplete(result_command_tag(result)),
        )
        .await?;
    } else {
        // DDL / DML / config statements: echo the runtime's
        // high-level statement tag back. PG format is
        // "<CMD> [<OID>] <COUNT>"; we keep the count where
        // applicable and fall back to the runtime's message.
        let tag = result_command_tag(result);
        write_frame(stream, &BackendMessage::CommandComplete(tag)).await?;
    }
    Ok(())
}

async fn emit_success_result_without_row_description<S>(
    stream: &mut S,
    result: &crate::runtime::RuntimeQueryResult,
) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
    if result.statement == "ask" {
        let row = ask_query_result_to_pg_wire_row(result)
            .ok_or_else(|| PgWireError::Protocol("ASK result missing row body".to_string()))?;
        write_frame(stream, &BackendMessage::DataRow(row.cells)).await?;
        write_frame(
            stream,
            &BackendMessage::CommandComplete("SELECT 1".to_string()),
        )
        .await?;
    } else if result_returns_rows(result) {
        emit_result_data_rows(stream, &result.result).await?;
        write_frame(
            stream,
            &BackendMessage::CommandComplete(result_command_tag(result)),
        )
        .await?;
    } else {
        let tag = result_command_tag(result);
        write_frame(stream, &BackendMessage::CommandComplete(tag)).await?;
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
enum RowPortalCommand {
    Select,
    Show,
    Insert,
    Update,
    Delete,
}

impl RowPortalCommand {
    fn tag(self, rows: usize) -> String {
        match self {
            Self::Select => format!("SELECT {rows}"),
            Self::Show => "SHOW".into(),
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

async fn emit_portal_execution<S>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &crate::runtime::RuntimeQueryResult,
    row_description_sent: bool,
    row_offset: usize,
    max_rows: u32,
    result_columns: Option<&[ColumnDescriptor]>,
) -> Result<PortalExecution, String>
where
    S: AsyncWrite + Unpin,
{
    if result.statement == "ask" && row_description_sent {
        emit_success_result_without_row_description(stream, result)
            .await
            .map_err(|err| err.to_string())?;
        Ok(PortalExecution::Complete { rows: None })
    } else if result.statement == "ask" {
        emit_success_result(stream, catalog, result)
            .await
            .map_err(|err| err.to_string())?;
        Ok(PortalExecution::Complete { rows: None })
    } else if result_returns_rows(result) {
        emit_row_returning_portal_execution(
            stream,
            catalog,
            result,
            row_description_sent,
            row_offset,
            max_rows,
            result_columns,
        )
        .await
    } else if row_description_sent {
        emit_success_result_without_row_description(stream, result)
            .await
            .map_err(|err| err.to_string())?;
        Ok(PortalExecution::Complete { rows: None })
    } else {
        emit_success_result(stream, catalog, result)
            .await
            .map_err(|err| err.to_string())?;
        Ok(PortalExecution::Complete { rows: None })
    }
}

async fn emit_row_returning_portal_execution<S>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &crate::runtime::RuntimeQueryResult,
    row_description_sent: bool,
    row_offset: usize,
    max_rows: u32,
    result_columns: Option<&[ColumnDescriptor]>,
) -> Result<PortalExecution, String>
where
    S: AsyncWrite + Unpin,
{
    // When Parse already knows the result schema, only Describe sends it.
    if !row_description_sent && result_columns.is_none() && result.statement_type != "insert" {
        emit_result_row_description(stream, catalog, result)
            .await
            .map_err(|err| err.to_string())?;
    }

    let total_rows = result.result.records.len();
    let remaining_rows = total_rows.saturating_sub(row_offset);
    let rows_to_emit = if max_rows == 0 {
        remaining_rows
    } else {
        remaining_rows.min(max_rows as usize)
    };
    if let Some(columns) = result_columns {
        let mut send = crate::wire::adaptive_buf::AdaptiveWireSendBuf::new();
        send.reserve_batch(rows_to_emit.saturating_mul(columns.len().saturating_mul(16).max(32)));
        for row in result
            .result
            .records
            .iter()
            .skip(row_offset)
            .take(rows_to_emit)
        {
            let fields = columns
                .iter()
                .map(|col| (Some(col), record_get(row, &col.name)));
            super::returning::append_encoded_row(send.as_mut_vec(), fields)?;
            if send.len() >= crate::wire::adaptive_buf::WIRE_BUF_MAX {
                send.flush_chunk(stream)
                    .await
                    .map_err(|err| err.to_string())?;
            }
        }
        send.flush_chunk(stream)
            .await
            .map_err(|err| err.to_string())?;
    } else {
        emit_result_data_rows_range(stream, &result.result, row_offset, rows_to_emit)
            .await
            .map_err(|err| err.to_string())?;
    }

    let next_row_offset = row_offset + rows_to_emit;
    // Reaching the requested count suspends the portal. A subsequent Execute
    // observes exhaustion even if the last row was exactly at that boundary.
    if max_rows > 0 && rows_to_emit == max_rows as usize {
        write_frame(stream, &BackendMessage::PortalSuspended)
            .await
            .map_err(|err| err.to_string())?;
        Ok(PortalExecution::Suspended { next_row_offset })
    } else {
        let command = match result.statement_type {
            "insert" => RowPortalCommand::Insert,
            "update" => RowPortalCommand::Update,
            "delete" => RowPortalCommand::Delete,
            _ if result.statement == "show_setting" => RowPortalCommand::Show,
            _ => RowPortalCommand::Select,
        };
        write_frame(
            stream,
            &BackendMessage::CommandComplete(command.tag(rows_to_emit)),
        )
        .await
        .map_err(|err| err.to_string())?;
        Ok(PortalExecution::Complete {
            rows: Some(command),
        })
    }
}

async fn emit_row_description_for_result<S>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    result: &crate::runtime::RuntimeQueryResult,
) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
    if result.statement == "ask" {
        emit_ask_row_description(stream).await
    } else if result_returns_rows(result) {
        emit_result_row_description(stream, catalog, result).await
    } else {
        write_frame(stream, &BackendMessage::NoData).await
    }
}

fn result_returns_rows(result: &crate::runtime::RuntimeQueryResult) -> bool {
    result.statement_type == "select"
        || (!result.result.columns.is_empty()
            && matches!(
                result.statement_type,
                "insert" | "update" | "delete" | "merge"
            ))
}

fn result_command_tag(result: &crate::runtime::RuntimeQueryResult) -> String {
    match result.statement_type {
        "select" if result.statement == "show_setting" => "SHOW".into(),
        "select" => format!("SELECT {}", result.result.records.len()),
        "insert" => format!("INSERT 0 {}", result.affected_rows),
        "update" => format!("UPDATE {}", result.affected_rows),
        "delete" => format!("DELETE {}", result.affected_rows),
        "merge" => format!("MERGE {}", result.affected_rows),
        "create table as populated" => format!("SELECT {}", result.affected_rows),
        "rollback_to_savepoint" => "ROLLBACK".into(),
        "release_savepoint" => "RELEASE".into(),
        "set_local_tenant" | "set_config" | "set_secret" | "set_kv" | "set_setting" => "SET".into(),
        "reset_settings" => "RESET".into(),
        other => other.to_uppercase(),
    }
}

pub(super) async fn emit_result_row_description<S>(
    stream: &mut S,
    catalog: (&RedDBRuntime, Option<&PgAuthContext>),
    response: &crate::runtime::RuntimeQueryResult,
) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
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
            return write_frame(stream, &BackendMessage::RowDescription(columns)).await;
        }
    }
    // RowDescription: derived from the first record's column ordering.
    // When `result.columns` is non-empty we honour that order; otherwise
    // we synthesise one from the record's field order.
    let inferred;
    let columns = if result.columns.is_empty() {
        inferred = result
            .records
            .first()
            .map(record_field_names)
            .unwrap_or_default();
        &inferred
    } else {
        &result.columns
    };

    // A NULL cell carries no type. Use the first typed cell in each column so
    // reordering a nullable result cannot turn a timestamp into text.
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
            ColumnDescriptor {
                name: col.clone(),
                table_oid: 0,
                column_attr: 0,
                type_oid: oid.as_u32(),
                type_size: -1,
                type_mod: -1,
                format: 0,
            }
        })
        .collect();

    // Native joined records keep qualified keys to distinguish equal names.
    // PG clients address the two result columns by position and receive the
    // unqualified SQL label for each unaliased column reference.
    if response.statement == "join" && columns.iter().any(|name| name.contains('.')) {
        if let Ok(reddb_rql::ast::QueryExpr::Join(join)) =
            reddb_rql::modes::parse_multi(&response.query)
        {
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
    write_frame(stream, &BackendMessage::RowDescription(descriptors)).await
}

async fn emit_result_data_rows<S>(
    stream: &mut S,
    result: &crate::storage::query::unified::UnifiedResult,
) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
    emit_result_data_rows_range(stream, result, 0, result.records.len()).await
}

pub(super) async fn emit_result_data_rows_range<S>(
    stream: &mut S,
    result: &crate::storage::query::unified::UnifiedResult,
    row_offset: usize,
    row_count: usize,
) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
    let inferred;
    let columns = if result.columns.is_empty() {
        inferred = result
            .records
            .first()
            .map(record_field_names)
            .unwrap_or_default();
        &inferred
    } else {
        &result.columns
    };
    let mut send = crate::wire::adaptive_buf::AdaptiveWireSendBuf::new();
    send.reserve_batch(row_count.saturating_mul(columns.len().saturating_mul(16).max(32)));
    for record in result.records.iter().skip(row_offset).take(row_count) {
        let fields = columns
            .iter()
            .enumerate()
            .map(|(index, col)| (None, result_column_value(record, index, col)));
        super::returning::append_encoded_row(send.as_mut_vec(), fields)
            .map_err(PgWireError::Protocol)?;
        if send.len() >= crate::wire::adaptive_buf::WIRE_BUF_MAX {
            send.flush_chunk(stream).await?;
        }
    }
    send.flush_chunk(stream).await?;

    Ok(())
}

async fn emit_ask_result_row<S>(
    stream: &mut S,
    result: &crate::runtime::RuntimeQueryResult,
) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
    let row = ask_query_result_to_pg_wire_row(result)
        .ok_or_else(|| PgWireError::Protocol("ASK result missing row body".to_string()))?;

    emit_ask_row_description(stream).await?;
    write_frame(stream, &BackendMessage::DataRow(row.cells)).await?;
    Ok(())
}

async fn emit_ask_row_description<S>(stream: &mut S) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
    let descriptors: Vec<ColumnDescriptor> = crate::runtime::ai::pg_wire_ask_row_encoder::columns()
        .iter()
        .map(|col| ColumnDescriptor {
            name: col.name.to_string(),
            table_oid: 0,
            column_attr: 0,
            type_oid: col.oid.as_u32(),
            type_size: -1,
            type_mod: -1,
            format: 0,
        })
        .collect();
    write_frame(stream, &BackendMessage::RowDescription(descriptors)).await
}

fn ask_query_result_to_pg_wire_row(
    result: &crate::runtime::RuntimeQueryResult,
) -> Option<crate::runtime::ai::pg_wire_ask_row_encoder::AskRow> {
    if result.statement != "ask" {
        return None;
    }
    let ask = crate::presentation::query_result::ask_result_from_unified_result(&result.result)?;

    Some(crate::runtime::ai::pg_wire_ask_row_encoder::encode(&ask))
}

/// Best-effort field lookup on a `UnifiedRecord`. The record API lives in
/// `storage::query::unified` and today uses `HashMap<String, Value>` under
/// the hood — we use `get` if it exists, else fall back to serialised map.
fn record_get<'a>(record: &'a UnifiedRecord, key: &str) -> Option<&'a Value> {
    record.get(key)
}

/// A columnar result can retain distinct values under identical SQL labels.
/// Use the ordinal when it agrees with the record's schema and the existing
/// name lookup for projections whose output order differs from that schema.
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
    record_get(record, label)
}

/// Extract column names in iteration order from a single record. When
/// the caller didn't supply an explicit `columns` projection we use the
/// first record's field ordering as the canonical tuple shape.
///
/// HashMap iteration order is non-deterministic — for Phase 3.1 we
/// accept the shuffle since PG clients receive the ordered header via
/// RowDescription and match cells positionally. A stable ordering
/// would require keeping an insertion-order index alongside `values`.
fn record_field_names(record: &UnifiedRecord) -> Vec<String> {
    // `column_names()` merges the columnar scan side-channel with
    // the HashMap so scan rows (which populate only columnar) still
    // surface their field names in PG wire output.
    record
        .column_names()
        .into_iter()
        .map(|k| k.to_string())
        .collect()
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
) -> Option<Result<crate::runtime::OwnedQueryResult, crate::RedDBError>> {
    if transaction_status() != TransactionStatus::Failed {
        return None;
    }
    use reddb_rql::ast::TxnControl;
    let sql = match reddb_rql::modes::parse_multi(sql) {
        Ok(QueryExpr::TransactionControl(TxnControl::Commit | TxnControl::Rollback)) => "ROLLBACK",
        Ok(QueryExpr::TransactionControl(TxnControl::RollbackToSavepoint(_))) => sql,
        _ => return Some(Err(crate::RedDBError::Query(FAILED_TRANSACTION.into()))),
    };
    let result = run_runtime_blocking(|| {
        execute_with_pg_auth_context(auth_context, || {
            runtime
                .execute_client_query(sql)
                .and_then(|result| runtime.own_query_result(result))
        })
    });
    if result.is_ok() {
        SESSION.with(|session| {
            session
                .failed
                .store(false, std::sync::atomic::Ordering::Relaxed)
        });
    }
    Some(result)
}

pub(super) async fn send_error<S>(
    stream: &mut S,
    code: &str,
    message: &str,
) -> Result<(), PgWireError>
where
    S: AsyncWrite + Unpin,
{
    if transaction_status() == TransactionStatus::InTransaction {
        SESSION.with(|session| {
            session
                .failed
                .store(true, std::sync::atomic::Ordering::Relaxed)
        });
    }
    write_frame(
        stream,
        &BackendMessage::ErrorResponse {
            severity: "ERROR".to_string(),
            code: code.to_string(),
            message: message.to_string(),
        },
    )
    .await
}

/// The code for a name that a statement about a definition can't use. For
/// tables, views and sequences the common codes are right.
fn definition_sqlstate(detail: &str) -> Option<&'static str> {
    let (exists, missing) = if detail.starts_with("schema ") {
        ("42P06", "3F000") // duplicate_schema, invalid_schema_name
    } else if detail.starts_with("policy ") || detail.starts_with("server ") {
        ("42710", "42704") // duplicate_object, undefined_object
    } else if detail.starts_with("foreign table ") {
        ("42P07", "42704") // duplicate_table, undefined_object
    } else if detail.starts_with("savepoint ") {
        ("XX000", "3B001") // invalid_savepoint_specification
    } else if detail.starts_with("fdw object '") || detail.starts_with("fdw wrapper '") {
        return Some("42704");
    } else if detail.starts_with("fdw option '") {
        return Some("HV002"); // fdw_dynamic_parameter_value_needed
    } else if detail.starts_with("view ") && detail.contains(" is not materialized") {
        return Some("0A000"); // feature_not_supported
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

/// Heuristically map a runtime error message onto a PG SQLSTATE. Full
/// coverage would map every `RedDBError` variant; this is enough for the
/// common psql / JDBC paths.
pub(super) fn classify_sqlstate(msg: &str) -> &'static str {
    // Not 08007: client libraries repeat a statement after that code.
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
    } else if detail.starts_with("invalid value for parameter ") {
        "22023"
    } else if detail.starts_with("set local ")
        && detail.ends_with(" requires an active transaction")
    {
        "25P01"
    } else if let Some(problem) = detail.strip_prefix("set transaction ") {
        if problem.starts_with("requires an active transaction") {
            "25P01"
        } else if problem.starts_with("must ") {
            "25001" // active_sql_transaction
        } else {
            "0A000"
        }
    } else if detail.starts_with("set session characteristics does not support ")
        || (detail.starts_with("transactional ") && detail.ends_with(" changes are not supported"))
    {
        "0A000"
    } else if detail.starts_with("invalid set ") && detail.ends_with(" command") {
        "42601"
    } else if detail.starts_with("foreign key violation:") {
        "23503"
    } else if detail.starts_with("cannot insert a non-default value into identity column '")
        || detail.starts_with("cannot update identity column '")
    {
        "428C9" // generated_always
    } else if detail.starts_with("identity sequence for '") && detail.ends_with("' is exhausted") {
        "2200H" // sequence_generator_limit_exceeded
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
        "23505" // unique_violation
    } else if detail.starts_with("missing required column '")
        || (detail.starts_with("column '") && detail.ends_with("' cannot be null"))
        || (detail.starts_with("primary key '") && detail.contains("' requires non-null column '"))
    {
        "23502" // not_null_violation
    } else if detail.starts_with("column '") && detail.ends_with(": check constraint violated") {
        "23514" // check_violation
    } else if detail == "division by zero" {
        "22012" // division_by_zero
    } else if detail.starts_with("numeric overflow in ")
        || detail.ends_with(" failed: numeric overflow")
    {
        "22003" // numeric_value_out_of_range
    } else if detail == "invalid regular expression" {
        "2201B" // invalid_regular_expression
    } else if matches!(
        detail,
        "field position must not be zero" | "character number must be positive"
    ) {
        "22023" // invalid_parameter_value
    } else if matches!(
        detail,
        "null character not permitted"
            | "requested character not valid for encoding"
            | "requested character too large for encoding"
    ) {
        "54000" // program_limit_exceeded
    } else if detail == "operator ~ requires text operands"
        || detail.starts_with("nullif cannot compare arguments of types ")
        || detail.starts_with("operator isdistinctfrom not defined for ")
        || detail.starts_with("operator isnotdistinctfrom not defined for ")
        || detail.starts_with("unary neg not defined for ")
    {
        "42883" // undefined_function
    } else if detail.starts_with("join aggregate column ") && detail.ends_with(" is ambiguous") {
        "42702" // ambiguous_column
    } else if detail.starts_with("join aggregate column ")
        && detail.contains(" must appear in group by")
    {
        "42803" // grouping_error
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
        "42804" // datatype_mismatch
    } else if detail == "duplicate column in create table as" {
        "42701" // duplicate_column
    } else if lower.contains("aggregate functions are not allowed in filter")
        || detail == "aggregate functions are not allowed in where"
        || detail.starts_with("subquery uses ungrouped column ")
    {
        "42803" // grouping_error
    } else if lower.contains("filter requires an aggregate function") {
        "42809" // wrong_object_type
    } else if detail.starts_with("join aggregate column ") && detail.ends_with(" does not exist") {
        "42703" // undefined_column
    } else if lower.contains("order by position ") && lower.contains(" is not in the select list") {
        "42P10" // invalid_column_reference
    } else if detail.starts_with("function ") && detail.ends_with(" does not exist") {
        "42883" // undefined_function
    } else if lower.contains("not found") || lower.contains("does not exist") {
        // 42P01 undefined_table; close enough for collection-not-found.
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

    /// Client libraries tell the broken rule by its code.
    #[test]
    fn a_broken_rule_has_the_code_of_postgresql() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        for sql in [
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
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let mut cases = vec![
            (
                "CREATE UNIQUE INDEX t ON twice (id) USING BTREE".to_string(),
                "23505",
            ),
            (
                "CREATE UNIQUE INDEX t ON twice (id) USING HASH".to_string(),
                "23505",
            ),
            ("INSERT INTO filled (id) VALUES (2)".to_string(), "23502"),
            (
                "INSERT INTO filled (id, v) VALUES (2, NULL)".to_string(),
                "23502",
            ),
            (
                "UPDATE filled SET v = NULL WHERE id = 1".to_string(),
                "23502",
            ),
            (
                "INSERT INTO pk (id, v) VALUES (NULL, 1)".to_string(),
                "23502",
            ),
            ("INSERT INTO pk (v) VALUES (1)".to_string(), "23502"),
            (
                "INSERT INTO child (id, p) VALUES (1, 77)".to_string(),
                "23503",
            ),
            (
                "INSERT INTO filled (id, v) VALUES (2, -1)".to_string(),
                "23514",
            ),
            ("UPDATE filled SET v = -1 WHERE id = 1".to_string(), "23514"),
        ];
        for table in ["pk", "con", "bt", "ha"] {
            let first = format!("INSERT INTO {table} (id, v) VALUES (1, 1), (2, 2)");
            runtime.execute_query(&first).expect(&first);
            for sql in [
                format!("INSERT INTO {table} (id, v) VALUES (1, 5)"),
                format!("INSERT INTO {table} (id, v) VALUES (5, 5), (1, 5)"),
                format!("INSERT INTO {table} (id, v) VALUES (6, 5), (6, 5)"),
                format!("INSERT INTO {table} (id, v) SELECT id, v FROM twice"),
                format!("UPDATE {table} SET id = 1 WHERE id = 2"),
            ] {
                cases.push((sql, "23505"));
            }
        }
        for (sql, code) in cases {
            let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
            assert_eq!(classify_sqlstate(&error), code, "{sql}: {error}");
        }
    }

    /// A mistake in a statement about a definition is told to the client with
    /// its reason, and with the code that PostgreSQL gives.
    #[test]
    fn mistakes_in_definitions_name_their_reason_and_code() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        for sql in [
            "CREATE TABLE t (id INTEGER)",
            "CREATE VIEW v AS SELECT id FROM t",
            "CREATE SCHEMA s",
            "CREATE SEQUENCE q",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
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
            let error = runtime.execute_query(sql).expect_err(sql);
            let shown = crate::api::client_facing_message(&error);
            assert!(shown.contains(reason), "{sql}: {shown}");
            assert_eq!(classify_sqlstate(&error.to_string()), code, "{sql}");
        }
        let savepoint = "query error: savepoint nothing does not exist";
        assert_eq!(classify_sqlstate(savepoint), "3B001");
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
        let runtime = Arc::new(RedDBRuntime::in_memory().unwrap());
        runtime
            .execute_query("CREATE TABLE connector (id TEXT PRIMARY KEY, config BYTEA)")
            .unwrap();
        let (server, mut pg) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn(handle_connection(
            server,
            runtime,
            Default::default(),
            None,
            Default::default(),
        ));
        write_startup(&mut pg).await;
        read_until_ready(&mut pg).await;
        write_frontend_frame(
            &mut pg,
            b'P',
            parse_body("", "SELECT id, config FROM connector WHERE id = $1;", &[]),
        )
        .await;
        write_frontend_frame(&mut pg, b'D', describe_body(b'S', "")).await;
        write_frontend_frame(&mut pg, b'S', Vec::new()).await;
        let description = read_until_ready(&mut pg).await;
        assert_eq!(
            description.iter().map(|f| f.0).collect::<Vec<_>>(),
            b"1tTZ",
            "{description:?}"
        );
        write_frontend_frame(
            &mut pg,
            b'B',
            bind_body("", "", &[], &[Some(b"local")], &[]),
        )
        .await;
        write_frontend_frame(&mut pg, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut pg, b'S', Vec::new()).await;
        let execution = read_until_ready(&mut pg).await;
        assert_eq!(
            execution.iter().map(|f| f.0).collect::<Vec<_>>(),
            b"2CZ",
            "{execution:?}"
        );
        write_frontend_frame(&mut pg, b'X', vec![]).await;
        task.await.unwrap().unwrap();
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

    use super::*;
    use crate::api::RedDBOptions;
    use crate::auth::{AuthConfig, AuthStore, UserAttributes, UserId};
    use crate::runtime::RuntimeQueryResult;
    use crate::storage::query::unified::UnifiedResult;
    use reddb_rql::modes::QueryMode;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

    #[tokio::test]
    async fn writes_wait_for_the_commit_policy_in_both_query_protocols() {
        // No replica is connected, so every write that waits ends with an error.
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "1"),
        ]) {
            return;
        }
        let dir = tempfile::tempdir().expect("folder");
        let runtime = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(dir.path().join("data.rdb"))
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .expect("runtime"),
        );
        runtime
            .execute_query("CREATE TABLE waits (id INTEGER)")
            .expect("table");
        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let connection = tokio::spawn(handle_connection(
            server_io,
            Arc::clone(&runtime),
            Arc::new(PgWireConfig::default()),
            None,
            Default::default(),
        ));
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;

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
                if extended {
                    for (tag, body) in [
                        (b'P', parse_body("", sql, &[])),
                        (b'B', bind_body("", "", &[], &[], &[])),
                        (b'E', execute_body("", 0)),
                        (b'S', Vec::new()),
                    ] {
                        write_frontend_frame(&mut client, tag, body).await;
                    }
                } else {
                    write_frontend_frame(&mut client, b'Q', cstring_body(sql)).await;
                }
                let frames = read_until_ready(&mut client).await;
                let error = frames
                    .iter()
                    .find(|(tag, _)| *tag == b'E')
                    .and_then(|(_, body)| error_response_field(body, b'M'));
                assert_eq!(error.is_some(), waits(sql), "{extended} {sql}: {error:?}");
                if let Some(error) = error {
                    assert!(error.contains("is stored on this server"), "{sql}: {error}");
                }
                if sql == "COMMIT" {
                    let (_, state) = frames.last().expect("ready");
                    assert_eq!(state, b"I", "the transaction is over");
                }
            }
        }

        write_frontend_frame(&mut client, b'Q', cstring_body("COPY waits FROM STDIN")).await;
        assert_eq!(read_backend_frame(&mut client).await.0, b'G');
        write_frontend_frame(&mut client, b'd', b"7\n8\n".to_vec()).await;
        write_frontend_frame(&mut client, b'c', Vec::new()).await;
        let frames = read_until_ready(&mut client).await;
        let (tag, body) = &frames[0];
        assert_eq!(*tag, b'E');
        let error = error_response_field(body, b'M').expect("message");
        assert!(error.contains("is stored on this server"), "{error}");

        let rows = runtime.execute_query("SELECT id FROM waits").expect("rows");
        assert_eq!(
            rows.result.records.len(),
            4,
            "two single rows and the copied ones"
        );
        write_frontend_frame(&mut client, b'X', Vec::new()).await;
        connection.await.expect("task").expect("connection");
    }

    /// A client of the simple and of the extended protocol, for one session.
    mod session_client {
        use super::*;

        pub(super) async fn connect(
            runtime: &Arc<RedDBRuntime>,
            params: &[(&str, &str)],
        ) -> (
            tokio::io::DuplexStream,
            Vec<(u8, Vec<u8>)>,
            tokio::task::JoinHandle<()>,
        ) {
            let (server, mut client) = tokio::io::duplex(64 * 1024);
            let runtime = Arc::clone(runtime);
            let handle = tokio::spawn(async move {
                handle_connection(
                    server,
                    runtime,
                    Arc::new(PgWireConfig::default()),
                    None,
                    Arc::new(Mutex::new(Sessions::default())),
                )
                .await
                .unwrap();
            });
            write_startup_params(&mut client, params).await;
            let mut frames = Vec::new();
            while !matches!(frames.last(), Some((b'Z' | b'E', _))) {
                frames.push(read_backend_frame(&mut client).await);
            }
            (client, frames, handle)
        }
        pub(super) async fn query(
            client: &mut tokio::io::DuplexStream,
            sql: &str,
        ) -> Vec<(u8, Vec<u8>)> {
            write_frontend_frame(client, b'Q', cstring_body(sql)).await;
            read_until_ready(client).await
        }
        pub(super) async fn done(client: &mut tokio::io::DuplexStream, sql: &str, tag: &str) {
            let frames = query(client, sql).await;
            assert!(
                frames.contains(&(b'C', cstring_body(tag))),
                "{sql}: {frames:?}"
            );
        }
        pub(super) async fn refused(client: &mut tokio::io::DuplexStream, sql: &str, code: &str) {
            let frames = query(client, sql).await;
            let error = frames.iter().find(|(tag, _)| *tag == b'E').expect(sql);
            let text = String::from_utf8_lossy(&error.1).into_owned();
            assert!(text.contains(&format!("C{code}")), "{sql}: {text}");
        }
        /// The one text value of the answer.
        pub(super) fn value(frames: &[(u8, Vec<u8>)]) -> String {
            let row = frames.iter().find(|(tag, _)| *tag == b'D').expect("a row");
            String::from_utf8(row.1[6..].to_vec()).unwrap()
        }
        pub(super) async fn show(client: &mut tokio::io::DuplexStream, name: &str) -> String {
            let frames = query(client, &format!("SHOW {name}")).await;
            assert!(frames.contains(&(b'C', cstring_body("SHOW"))), "{frames:?}");
            value(&frames)
        }
        /// The level of a transaction that a plain `BEGIN` starts.
        pub(super) async fn begins(client: &mut tokio::io::DuplexStream) -> String {
            done(client, "BEGIN", "BEGIN").await;
            let level = show(client, "transaction_isolation").await;
            done(client, "ROLLBACK", "ROLLBACK").await;
            level
        }
        pub(super) async fn extended(
            client: &mut tokio::io::DuplexStream,
            sql: &str,
        ) -> Vec<(u8, Vec<u8>)> {
            write_frontend_frame(client, b'P', parse_body("", sql, &[])).await;
            write_frontend_frame(client, b'B', bind_body("", "", &[], &[], &[])).await;
            write_frontend_frame(client, b'D', describe_body(b'P', "")).await;
            write_frontend_frame(client, b'E', execute_body("", 0)).await;
            write_frontend_frame(client, b'S', Vec::new()).await;
            read_until_ready(client).await
        }
    }

    #[tokio::test]
    async fn pg_read_only_modes_stop_writes_or_are_an_error() {
        use session_client::{begins, connect, done, extended, query, refused, show};

        const WRITES: [&str; 9] = [
            "INSERT INTO t (id, n) VALUES (9, 9)",
            "UPDATE t SET n = 0 WHERE id = 1",
            "DELETE FROM t",
            "TRUNCATE TABLE t",
            "DROP TABLE t",
            "CREATE TABLE late (id INTEGER)",
            "ALTER TABLE t ADD COLUMN x INTEGER",
            "CREATE INDEX t_n ON t (n)",
            "SELECT * FROM t WHERE id = 1 FOR UPDATE",
        ];
        /// By the simple protocol, or by the extended one that most drivers use.
        async fn run(c: &mut tokio::io::DuplexStream, sql: &str, simple: bool) -> String {
            let frames = if simple {
                query(c, sql).await
            } else {
                extended(c, sql).await
            };
            let answer = frames.iter().find(|(tag, _)| matches!(*tag, b'C' | b'E'));
            String::from_utf8_lossy(&answer.expect(sql).1).into_owned()
        }
        let runtime = Arc::new(RedDBRuntime::in_memory().unwrap());
        let (mut client, _, task) = connect(&runtime, &[("user", "reddb")]).await;
        let c = &mut client;
        done(
            c,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
            "CREATE",
        )
        .await;
        done(c, "INSERT INTO t (id, n) VALUES (1, 1)", "INSERT 0 1").await;

        for simple in [true, false] {
            // The whole session, and back.
            for (on, off) in [
                (
                    "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
                    "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
                ),
                (
                    "SET default_transaction_read_only = on",
                    "RESET default_transaction_read_only",
                ),
                (
                    "set session default_transaction_read_only to 'yes';",
                    "SET default_transaction_read_only = off",
                ),
            ] {
                assert!(run(c, on, simple).await.starts_with("SET"), "{on}");
                assert_eq!(show(c, "default_transaction_read_only").await, "on");
                for write in WRITES {
                    let answer = run(c, write, simple).await;
                    assert!(answer.contains("C25006"), "{on}; {write}: {answer}");
                    done(c, "BEGIN", "BEGIN").await;
                    let answer = run(c, write, simple).await;
                    assert!(answer.contains("C25006"), "{on}; BEGIN; {write}: {answer}");
                    done(c, "ROLLBACK", "ROLLBACK").await;
                }
                done(c, "SELECT n FROM t WHERE id = 1", "SELECT 1").await;
                // A level can change meanwhile. Writing is not one.
                for write in [
                    "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ WRITE",
                    "BEGIN READ WRITE",
                ] {
                    let answer = run(c, write, simple).await;
                    assert!(answer.contains("C25006"), "{on}; {write}: {answer}");
                }
                for write in [
                    "SET TRANSACTION READ WRITE",
                    "SET transaction_read_only = off",
                ] {
                    done(c, "BEGIN", "BEGIN").await;
                    let answer = run(c, write, simple).await;
                    assert!(answer.contains("C25006"), "{on}; {write}: {answer}");
                    done(c, "ROLLBACK", "ROLLBACK").await;
                }
                let answer = run(c, off, simple).await;
                assert!(
                    answer.starts_with("SET") || answer.starts_with("RESET"),
                    "{off}: {answer}"
                );
                assert_eq!(show(c, "default_transaction_read_only").await, "off");
                done(c, "UPDATE t SET n = n + 1 WHERE id = 1", "UPDATE 1").await;
            }

            // One transaction.
            for (begin, set) in [
                ("BEGIN READ ONLY", ""),
                (
                    "START TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY",
                    "",
                ),
                ("BEGIN", "SET TRANSACTION READ ONLY"),
                ("BEGIN", "SET transaction_read_only = on"),
                (
                    "BEGIN",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                ),
            ] {
                for write in WRITES {
                    run(c, begin, simple).await;
                    if !set.is_empty() {
                        assert!(run(c, set, simple).await.starts_with("SET"), "{set}");
                    }
                    assert_eq!(show(c, "transaction_read_only").await, "on");
                    done(c, "SELECT n FROM t WHERE id = 1", "SELECT 1").await;
                    let answer = run(c, write, simple).await;
                    assert!(
                        answer.contains("C25006"),
                        "{begin}; {set}; {write}: {answer}"
                    );
                    done(c, "ROLLBACK", "ROLLBACK").await;
                }
            }
            done(c, "UPDATE t SET n = n + 1 WHERE id = 1", "UPDATE 1").await;

            // The level, before the first statement.
            for (set, level) in [
                (
                    "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
                    "serializable",
                ),
                (
                    "SET LOCAL transaction_isolation = 'read committed'",
                    "read committed",
                ),
            ] {
                done(c, "BEGIN", "BEGIN").await;
                assert!(run(c, set, simple).await.starts_with("SET"), "{set}");
                assert_eq!(show(c, "transaction_isolation").await, level);
                done(c, "UPDATE t SET n = n + 1 WHERE id = 1", "UPDATE 1").await;
                done(c, "COMMIT", "COMMIT").await;
                assert_eq!(begins(c).await, "repeatable read");
            }
            for (before, set, code) in [
                ("", "SET TRANSACTION READ ONLY", "25P01"),
                ("", "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "25P01"),
                (
                    "SELECT n FROM t",
                    "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
                    "25001",
                ),
                (
                    "UPDATE t SET n = 5",
                    "SET transaction_isolation = 'read committed'",
                    "25001",
                ),
                ("SAVEPOINT a", "SET TRANSACTION READ ONLY", "25001"),
                (
                    "SHOW transaction_isolation",
                    "SET TRANSACTION SNAPSHOT '1'",
                    "0A000",
                ),
                ("SHOW transaction_isolation", "SET TRANSACTION", "42601"),
                (
                    "SHOW transaction_isolation",
                    "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
                    "0A000",
                ),
            ] {
                if !before.is_empty() {
                    done(c, "BEGIN", "BEGIN").await;
                    query(c, before).await;
                }
                let answer = run(c, set, simple).await;
                assert!(
                    answer.contains(&format!("C{code}")),
                    "{before}; {set}: {answer}"
                );
                if !before.is_empty() {
                    done(c, "ROLLBACK", "ROLLBACK").await;
                }
            }
        }

        // A savepoint takes the level of the session back, too.
        done(c, "BEGIN", "BEGIN").await;
        done(c, "SAVEPOINT a", "SAVEPOINT").await;
        done(
            c,
            "SET default_transaction_isolation = 'serializable'",
            "SET",
        )
        .await;
        done(c, "ROLLBACK TO SAVEPOINT a", "ROLLBACK").await;
        done(c, "COMMIT", "COMMIT").await;
        assert_eq!(begins(c).await, "repeatable read");

        // A connection that began read-only stays so.
        let (mut reader, _, reader_task) = connect(
            &runtime,
            &[("user", "reddb"), ("default_transaction_read_only", "on")],
        )
        .await;
        let r = &mut reader;
        refused(
            r,
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
            "25006",
        )
        .await;
        refused(r, "SET default_transaction_read_only = off", "25006").await;
        done(
            r,
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
            "SET",
        )
        .await;
        refused(r, WRITES[0], "25006").await;
        for (mut client, task) in [(client, task), (reader, reader_task)] {
            write_frontend_frame(&mut client, b'X', Vec::new()).await;
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn pg_session_isolation_is_kept_until_the_session_is_reset() {
        use session_client::{begins, connect, done, extended, query, refused, show, value};

        let runtime = Arc::new(RedDBRuntime::in_memory().unwrap());
        let (mut client, _, task) = connect(&runtime, &[("user", "reddb")]).await;
        let (mut other, _, other_task) = connect(
            &runtime,
            &[
                ("user", "reddb"),
                ("default_transaction_isolation", "serializable"),
            ],
        )
        .await;
        let c = &mut client;
        assert_eq!(
            show(c, "default_transaction_isolation").await,
            "repeatable read"
        );
        assert_eq!(begins(c).await, "repeatable read");

        done(
            c,
            "SET default_transaction_isolation = 'read committed'",
            "SET",
        )
        .await;
        assert_eq!(
            show(c, "default_transaction_isolation").await,
            "read committed"
        );
        assert_eq!(show(c, "transaction_isolation").await, "read committed");
        assert_eq!(begins(c).await, "read committed");
        assert_eq!(begins(&mut other).await, "serializable");
        refused(c, "SET default_transaction_isolation = 'chaos'", "22023").await;
        refused(
            c,
            "SET LOCAL default_transaction_isolation = 'serializable'",
            "25P01",
        )
        .await;
        assert_eq!(begins(c).await, "read committed");

        // A rolled back change is no change, and a failed transaction makes none.
        let serializable =
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE";
        done(c, "BEGIN", "BEGIN").await;
        done(c, serializable, "SET").await;
        assert_eq!(show(c, "transaction_isolation").await, "read committed");
        done(c, "ROLLBACK", "ROLLBACK").await;
        assert_eq!(begins(c).await, "read committed");
        done(c, "BEGIN", "BEGIN").await;
        refused(c, "RESET ALL", "0A000").await;
        refused(c, serializable, "25P02").await;
        done(c, "ROLLBACK", "ROLLBACK").await;
        done(c, serializable, "SET").await;
        assert_eq!(begins(c).await, "serializable");
        done(c, "RESET default_transaction_isolation", "RESET").await;
        assert_eq!(begins(c).await, "repeatable read");

        // The extended protocol, which most drivers use.
        let frames = extended(c, "SET default_transaction_isolation TO 'read committed'").await;
        assert!(frames.contains(&(b'n', Vec::new())), "{frames:?}");
        assert!(frames.contains(&(b'C', cstring_body("SET"))), "{frames:?}");
        let frames = extended(c, "SHOW default_transaction_isolation").await;
        assert!(frames.iter().any(|(tag, _)| *tag == b'T'), "{frames:?}");
        assert!(frames.contains(&(b'C', cstring_body("SHOW"))), "{frames:?}");
        assert_eq!(value(&frames), "read committed");
        assert_eq!(begins(c).await, "read committed");
        let frames = extended(c, "SET default_transaction_isolation TO 'chaos'").await;
        assert!(frames.iter().any(|(tag, _)| *tag == b'E'), "{frames:?}");

        // A pool gives the connection to its next client: nothing is left.
        done(c, "SET application_name = 'first'", "SET").await;
        done(c, "PREPARE one AS SELECT 1", "PREPARE").await;
        done(c, "CREATE TEMP TABLE scratch (n INT)", "CREATE TABLE").await;
        done(c, "BEGIN", "BEGIN").await;
        refused(c, "DISCARD ALL", "25001").await;
        done(c, "ROLLBACK", "ROLLBACK").await;
        let frames = query(c, "DISCARD ALL;").await;
        assert!(
            frames.contains(&(b'C', cstring_body("DISCARD ALL"))),
            "{frames:?}"
        );
        assert!(
            frames.contains(&(b'S', b"application_name\0\0".to_vec())),
            "{frames:?}"
        );
        assert_eq!(begins(c).await, "repeatable read");
        refused(c, "EXECUTE one", "26000").await;
        done(c, "PREPARE one AS SELECT 1", "PREPARE").await;
        let frames = query(c, "SELECT n FROM scratch").await;
        assert!(frames.iter().any(|(tag, _)| *tag == b'E'), "{frames:?}");
        done(
            c,
            "SET default_transaction_isolation = 'serializable'",
            "SET",
        )
        .await;
        done(c, "RESET ALL", "RESET").await;
        assert_eq!(begins(c).await, "repeatable read");

        // `RESET` goes back to what the client asked for when it connected.
        let o = &mut other;
        for reset in ["RESET ALL", "DISCARD ALL"] {
            done(
                o,
                "SET default_transaction_isolation = 'read committed'",
                "SET",
            )
            .await;
            assert_eq!(begins(o).await, "read committed");
            query(o, reset).await;
            assert_eq!(begins(o).await, "serializable", "{reset}");
        }
        let wrong = [
            ("user", "reddb"),
            ("default_transaction_isolation", "chaos"),
        ];
        let (_, frames, wrong_task) = connect(&runtime, &wrong).await;
        assert_eq!(frames.last().unwrap().0, b'E');
        wrong_task.await.unwrap();
        for (mut client, task) in [(client, task), (other, other_task)] {
            write_frontend_frame(&mut client, b'X', Vec::new()).await;
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn pg_temporary_tables_shadow_and_disappear_with_the_connection() {
        async fn connect(
            runtime: &Arc<RedDBRuntime>,
        ) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<()>) {
            let (server, mut client) = tokio::io::duplex(64 * 1024);
            let runtime = Arc::clone(runtime);
            let handle = tokio::spawn(async move {
                handle_connection(
                    server,
                    runtime,
                    Arc::new(PgWireConfig::default()),
                    None,
                    Arc::new(Mutex::new(Sessions::default())),
                )
                .await
                .unwrap();
            });
            write_startup_params(&mut client, &[("user", "reddb")]).await;
            while read_backend_frame(&mut client).await.0 != b'Z' {}
            (client, handle)
        }

        async fn query(client: &mut tokio::io::DuplexStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
            write_frontend_frame(client, b'Q', cstring_body(sql)).await;
            let mut frames = Vec::new();
            loop {
                let frame = read_backend_frame(client).await;
                if frame.0 == b'Z' {
                    return frames;
                }
                assert_ne!(frame.0, b'E', "{sql}: {:?}", frame.1);
                frames.push(frame);
            }
        }

        fn assert_row(frames: &[(u8, Vec<u8>)], expected: u8) {
            let rows: Vec<_> = frames.iter().filter(|(tag, _)| *tag == b'D').collect();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, [0, 1, 0, 0, 0, 1, expected]);
        }

        let runtime = Arc::new(RedDBRuntime::in_memory().unwrap());
        runtime
            .execute_query("CREATE TABLE shared_name (n INT)")
            .unwrap();
        runtime
            .execute_query("CREATE TABLE persistent_only (n INT)")
            .unwrap();
        runtime
            .execute_query("INSERT INTO shared_name (n) VALUES (7)")
            .unwrap();
        let (mut first, first_handle) = connect(&runtime).await;
        let (mut second, second_handle) = connect(&runtime).await;

        let frames = query(&mut first, "CREATE TEMP TABLE shared_name (n INT)").await;
        assert!(frames
            .iter()
            .any(|(tag, body)| *tag == b'C' && body == b"CREATE TABLE\0"));
        query(&mut first, "INSERT INTO SHARED_NAME VALUES (1)").await;
        assert_row(&query(&mut second, "SELECT n FROM shared_name").await, b'7');
        query(
            &mut second,
            "CREATE TEMPORARY TABLE IF NOT EXISTS shared_name (n INT)",
        )
        .await;
        query(&mut second, "INSERT INTO shared_name VALUES (2)").await;
        assert_row(&query(&mut first, "SELECT * FROM SHARED_NAME").await, b'1');
        assert_row(&query(&mut second, "SELECT n FROM shared_name").await, b'2');

        let frames = query(
            &mut first,
            "CREATE TEMP TABLE copied AS SELECT * FROM shared_name",
        )
        .await;
        assert_eq!(frames, vec![(b'C', b"SELECT 1\0".to_vec())]);
        assert_row(&query(&mut first, "SELECT n FROM copied").await, b'1');
        let frames = query(
            &mut first,
            "CREATE TEMP TABLE empty_copy AS SELECT n + 1 AS next_n FROM persistent_only",
        )
        .await;
        assert_eq!(frames, vec![(b'C', b"SELECT 0\0".to_vec())]);
        query(&mut first, "INSERT INTO empty_copy VALUES (4)").await;
        assert_row(
            &query(&mut first, "SELECT next_n + 1 FROM empty_copy").await,
            b'5',
        );
        let frames = query(
            &mut first,
            "CREATE TEMP TABLE IF NOT EXISTS copied AS SELECT 1 / 0 AS n",
        )
        .await;
        assert_eq!(frames, vec![(b'C', b"CREATE TABLE AS\0".to_vec())]);
        assert_row(&query(&mut first, "SELECT n FROM copied").await, b'1');
        let frames = query(
            &mut first,
            "CREATE TEMP TABLE typed_null AS SELECT NULL::INT AS n;",
        )
        .await;
        assert_eq!(frames, vec![(b'C', b"SELECT 1\0".to_vec())]);
        for sql in [
            "COPY shared_name FROM STDIN WITH (FORMAT csv)",
            "SELECT a.n FROM shared_name a JOIN persistent_only b ON a.n=b.n",
            "SELECT n FROM persistent_only ORDER BY (SELECT n FROM shared_name)",
        ] {
            write_frontend_frame(&mut first, b'Q', cstring_body(sql)).await;
            let (tag, body) = read_backend_frame(&mut first).await;
            assert_eq!(tag, b'E', "{sql}");
            assert_eq!(error_response_field(&body, b'C'), Some("0A000"));
            assert_eq!(read_backend_frame(&mut first).await.0, b'Z');
        }

        query(&mut first, "BEGIN").await;
        write_frontend_frame(
            &mut first,
            b'Q',
            cstring_body("INSERT INTO shared_name VALUES (9)"),
        )
        .await;
        let (tag, body) = read_backend_frame(&mut first).await;
        assert_eq!(tag, b'E');
        assert_eq!(error_response_field(&body, b'C'), Some("0A000"));
        assert_eq!(read_backend_frame(&mut first).await.0, b'Z');
        query(&mut first, "ROLLBACK").await;
        assert_row(&query(&mut first, "SELECT n FROM shared_name").await, b'1');

        query(&mut first, "DROP TABLE shared_name").await;
        assert_row(&query(&mut first, "SELECT n FROM shared_name").await, b'7');

        drop(second);
        second_handle.await.unwrap();
        let (mut third, third_handle) = connect(&runtime).await;
        assert_row(&query(&mut third, "SELECT n FROM shared_name").await, b'7');
        drop(first);
        drop(third);
        first_handle.await.unwrap();
        third_handle.await.unwrap();
    }

    #[tokio::test]
    async fn pg_transactions_are_session_scoped_and_report_failed_state() {
        let rt = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        rt.execute_query("CREATE TABLE session_tx (id INT)")
            .expect("create table");
        let sessions = Arc::new(Mutex::new(Sessions::default()));
        let connect = || {
            let (io, peer) = tokio::io::duplex(8192);
            let server = tokio::spawn(handle_connection(
                io,
                rt.clone(),
                Default::default(),
                None,
                sessions.clone(),
            ));
            (server, peer)
        };
        async fn query(
            io: &mut tokio::io::DuplexStream,
            sql: &str,
            status: u8,
        ) -> Vec<(u8, Vec<u8>)> {
            write_frontend_frame(io, b'Q', cstring_body(sql)).await;
            let frames = read_until_ready(io).await;
            assert_eq!(
                frames.last().expect("ready"),
                &(b'Z', vec![status]),
                "{sql}"
            );
            frames
        }
        let (one, mut a) = connect();
        let (two, mut b) = connect();
        for client in [&mut a, &mut b] {
            write_startup(client).await;
            read_until_ready(client).await;
            let frames = query(client, "BEGIN", b'T').await;
            assert_eq!(frames[0].0, b'C');
        }
        query(&mut a, "SAVEPOINT here", b'T').await;
        query(&mut a, "SELECT * FROM absent_table", b'E').await;
        let blocked = query(&mut a, "SELECT 1", b'E').await;
        assert_eq!(error_response_field(&blocked[0].1, b'C'), Some("25P02"));
        query(&mut a, "ROLLBACK TO SAVEPOINT here", b'T').await;
        query(&mut a, "INSERT INTO session_tx (id) VALUES (7)", b'T').await;
        query(&mut a, "ROLLBACK TO here", b'T').await;
        let undone = query(&mut a, "SELECT id FROM session_tx", b'T').await;
        assert!(!undone.iter().any(|(tag, _)| *tag == b'D'));
        query(&mut a, "RELEASE SAVEPOINT here", b'T').await;
        query(&mut a, "INSERT INTO session_tx (id) VALUES (9)", b'T').await;
        drop(a);
        one.await.expect("first task").expect("disconnect");
        query(&mut b, "ROLLBACK", b'I').await;
        let remaining = query(&mut b, "SELECT id FROM session_tx", b'I').await;
        assert!(!remaining.iter().any(|(tag, _)| *tag == b'D'));
        drop(b);
        two.await.expect("second task").expect("disconnect");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn negotiated_backend_key_cancels_only_the_running_query() {
        use super::super::protocol::{PG_CANCEL_REQUEST, PG_PROTOCOL_V3_2};
        use std::time::Duration;

        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        runtime
            .execute_query("CREATE TABLE cancel_test (id INT)")
            .expect("create");
        runtime
            .execute_query("INSERT INTO cancel_test (id) VALUES (1)")
            .expect("insert");
        let config = Arc::new(PgWireConfig::default());
        let sessions = Arc::new(Mutex::new(Sessions::default()));
        let (io, mut client) = tokio::io::duplex(4096);
        let server = tokio::spawn(handle_connection(
            io,
            runtime.clone(),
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
        let (_, key_data) = frames
            .iter()
            .find(|(tag, _)| *tag == b'K')
            .expect("backend key");
        assert_eq!(key_data.len(), 4 + 32);
        let cancel = |key: Vec<u8>| {
            let (io, mut out) = tokio::io::duplex(512);
            let handler = tokio::spawn(handle_connection(
                io,
                runtime.clone(),
                config.clone(),
                None,
                sessions.clone(),
            ));
            async move {
                out.write_u32(8 + key.len() as u32).await.expect("length");
                out.write_u32(PG_CANCEL_REQUEST).await.expect("cancel code");
                out.write_all(&key).await.expect("key");
                assert_eq!(
                    out.read(&mut [0u8]).await.expect("cancel closes silently"),
                    0
                );
                handler.await.expect("cancel task").expect("cancel");
            }
        };
        cancel(key_data.clone()).await; // Idle cancellation must not affect the next command.
        let (started, wait) = tokio::sync::oneshot::channel();
        let started = Mutex::new(Some(started));
        let (release, resume) = std::sync::mpsc::channel();
        let resume = Mutex::new(resume);
        runtime
            .index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |table, _| {
                if table == "cancel_test" {
                    if let Some(sender) = started.lock().expect("hook").take() {
                        sender.send(()).expect("test awaits mutation");
                        resume
                            .lock()
                            .expect("hook")
                            .recv_timeout(Duration::from_secs(10))
                            .expect("release mutation");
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
            .expect("query reached engine")
            .expect("worker");
        cancel(key_data.clone()).await;
        release.send(()).expect("resume");
        let frames = read_until_ready(&mut client).await;
        assert_eq!(frames[0].0, b'E');
        assert_eq!(error_response_field(&frames[0].1, b'C'), Some("57014"));
        write_frontend_frame(
            &mut client,
            b'Q',
            cstring_body("SELECT id FROM cancel_test"),
        )
        .await;
        let frames = read_until_ready(&mut client).await;
        assert!(frames
            .iter()
            .any(|(tag, data)| *tag == b'D' && data.ends_with(b"1")));
        drop(client);
        server.await.expect("session task").expect("session closed");
    }

    async fn assert_pg_password_rejected(auth: Arc<AuthStore>, username: &str, password: &str) {
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        runtime.set_auth_store(auth);
        assert_pg_password_rejected_on(runtime, username, password).await;
    }

    async fn assert_pg_password_rejected_on(
        runtime: Arc<RedDBRuntime>,
        username: &str,
        password: &str,
    ) {
        let config = Arc::new(PgWireConfig::default());
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            handle_connection(server_io, runtime, config, None, Default::default())
                .await
                .unwrap();
        });

        write_startup_params(&mut client_io, &[("user", username)]).await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'R');
        assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 3);
        write_frontend_frame(&mut client_io, b'p', cstring_body(password)).await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'E');
        assert_eq!(error_response_field(&body, b'C'), Some("28P01"));

        let mut eof = [0u8; 1];
        assert_eq!(client_io.read(&mut eof).await.unwrap(), 0);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn response_writer_releases_execution_slot_before_socket_write() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        runtime.configure_execution_admission(1, 0, 100);
        let admission = runtime.execution_admission();
        let permit = admission.acquire().await.expect("execution permit");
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
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("alice", "secret", Role::Write).unwrap();
        runtime.set_auth_store(auth);

        let config = Arc::new(PgWireConfig::default());
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            handle_connection(server_io, runtime, config, None, Default::default())
                .await
                .unwrap();
        });

        write_startup_params(&mut client_io, &[("user", "alice")]).await;
        // Server must challenge for a cleartext password first.
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'R');
        assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 3);

        write_frontend_frame(&mut client_io, b'p', cstring_body("wrong")).await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'E');
        assert_eq!(error_response_field(&body, b'C'), Some("28P01"));

        // The connection is closed after an auth failure.
        let mut eof = [0u8; 1];
        assert_eq!(client_io.read(&mut eof).await.unwrap(), 0);
        server.await.unwrap();
    }

    /// Start a SCRAM login from `peer` and send a proof that is always
    /// wrong. Returns the SQLSTATE the server ends with and whether it sent
    /// a SASL challenge first.
    async fn pg_scram_bad_proof(
        runtime: Arc<RedDBRuntime>,
        peer: std::net::IpAddr,
        username: &str,
    ) -> (bool, String) {
        let config = Arc::new(PgWireConfig {
            scram_auth: true,
            ..PgWireConfig::default()
        });
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(crate::wire::admission::with_connection_peer(
            Some(peer),
            async move {
                let _ =
                    handle_connection(server_io, runtime, config, None, Default::default()).await;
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
        let server_first = std::str::from_utf8(&body[4..]).unwrap();
        let nonce = server_first
            .split(',')
            .find_map(|attr| attr.strip_prefix("r="))
            .unwrap();
        let proof = reddb_types::encoding::base64_encode(&[0; 32]);
        let last = format!("c=biws,r={nonce},p={proof}");
        write_frontend_frame(&mut client_io, b'p', last.into_bytes()).await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'E');
        server.await.unwrap();
        (true, error_response_field(&body, b'C').unwrap().to_string())
    }

    /// PG SCRAM had no throttle: a failed proof now counts, and a delayed
    /// `(account, source)` or banned source is refused before the SASL
    /// exchange, while the owner from another address is not.
    #[tokio::test]
    async fn pgwire_scram_failures_are_guarded_before_the_sasl_exchange() {
        use crate::auth::login_guard::{
            AccountGuardConfig, LoginGuard, LoginGuardConfig, SourceBanConfig,
        };
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("alice", "secret", Role::Write).unwrap();
        // Attaching the store applies the environment and red.config; the
        // test's guard goes on afterwards.
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        runtime.set_auth_store(auth.clone());
        auth.set_login_guard(LoginGuard::new(LoginGuardConfig {
            source: SourceBanConfig {
                enabled: true,
                max_retry: 2,
                ..SourceBanConfig::default()
            },
            account: AccountGuardConfig {
                delay_threshold: 1,
                min_delay: std::time::Duration::from_secs(60),
                max_delay: std::time::Duration::from_secs(60),
                ..AccountGuardConfig::default()
            },
            ..LoginGuardConfig::default()
        }));
        let attacker: std::net::IpAddr = "203.0.113.5".parse().unwrap();
        let other: std::net::IpAddr = "203.0.113.6".parse().unwrap();

        assert_eq!(
            pg_scram_bad_proof(runtime.clone(), attacker, "alice").await,
            (true, "28P01".to_string())
        );
        // The attacker's (alice, address) is delayed: refused before any
        // challenge...
        assert_eq!(
            pg_scram_bad_proof(runtime.clone(), attacker, "alice").await,
            (false, "53400".to_string())
        );
        // ...while alice from another address still gets her challenge.
        assert_eq!(
            pg_scram_bad_proof(runtime.clone(), other, "alice").await,
            (true, "28P01".to_string())
        );
        // A second failure from the attacker (unknown account) bans it.
        assert_eq!(
            pg_scram_bad_proof(runtime.clone(), attacker, "nobody").await,
            (true, "28P01".to_string())
        );
        assert_eq!(
            pg_scram_bad_proof(runtime.clone(), attacker, "carol").await,
            (false, "53400".to_string())
        );
        // Another address still gets its challenge (and, at its second
        // failure, its own ban).
        assert_eq!(
            pg_scram_bad_proof(runtime.clone(), other, "carol").await,
            (true, "28P01".to_string())
        );
    }

    /// The cleartext path counts failures through the same guard, and the
    /// refusal comes before the Argon2 verification.
    #[tokio::test]
    async fn pgwire_cleartext_delay_refuses_before_the_hash() {
        use crate::auth::login_guard::{
            AccountDelayMode, AccountGuardConfig, LoginGuard, LoginGuardConfig,
        };
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("alice", "secret", Role::Write).unwrap();
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        runtime.set_auth_store(auth.clone());
        auth.set_login_guard(LoginGuard::new(LoginGuardConfig {
            account: AccountGuardConfig {
                delay_mode: AccountDelayMode::On,
                delay_threshold: 1,
                min_delay: std::time::Duration::from_secs(60),
                max_delay: std::time::Duration::from_secs(60),
                ..AccountGuardConfig::default()
            },
            ..LoginGuardConfig::default()
        }));
        assert_pg_password_rejected_on(runtime.clone(), "alice", "wrong").await;
        let hashes = auth.password_verification_count();

        let config = Arc::new(PgWireConfig::default());
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            handle_connection(server_io, runtime, config, None, Default::default())
                .await
                .unwrap();
        });
        write_startup_params(&mut client_io, &[("user", "alice")]).await;
        let (tag, _) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'R');
        write_frontend_frame(&mut client_io, b'p', cstring_body("secret")).await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'E');
        assert_eq!(error_response_field(&body, b'C'), Some("53400"));
        server.await.unwrap();
        assert_eq!(auth.password_verification_count(), hashes, "no Argon2");
    }

    #[tokio::test]
    async fn pgwire_rejects_expired_accounts() {
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("alice", "secret", Role::Write).unwrap();
        auth.set_user_attributes(
            &UserId::platform("alice"),
            UserAttributes {
                valid_until: Some(1),
                ..UserAttributes::default()
            },
        )
        .unwrap();

        assert_pg_password_rejected(auth, "alice", "secret").await;
    }

    #[tokio::test]
    async fn pgwire_rejects_accounts_at_connection_limit() {
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("alice", "secret", Role::Write).unwrap();
        let id = UserId::platform("alice");
        auth.set_user_attributes(
            &id,
            UserAttributes {
                connection_limit: Some(1),
                ..UserAttributes::default()
            },
        )
        .unwrap();
        let _held = auth
            .acquire_connection_lease(&id)
            .expect("occupy the only connection slot");

        assert_pg_password_rejected(auth, "alice", "secret").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b172_pgwire_policies_use_the_connection_address() {
        let auth = Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        let runtime = crate::runtime::RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE b172 (id INT, note TEXT)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO b172 (id, note) VALUES (1, 'canary')")
            .expect("row");
        auth.create_user("alice", "secret", crate::auth::Role::Write)
            .expect("user");
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(
                r#"{"id":"net","version":1,"statements":[
                {"effect":"allow","actions":["*"],"resources":["*"]},
                {"effect":"deny","actions":["select"],"resources":["table:b172"],
                 "condition":{"source_ip":["127.0.0.2"]}}]}"#,
            )
            .expect("policy"),
        )
        .expect("install policy");
        auth.attach_policy(
            crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("alice")),
            "net",
        )
        .expect("attach policy");
        runtime.set_auth_store(Arc::clone(&auth));
        let runtime = Arc::new(runtime);
        for (peer, allowed) in [
            (Some("127.0.0.1"), true),
            (Some("127.0.0.2"), false),
            (None, false),
            (Some("127.0.0.1"), true),
        ] {
            let peer = peer.map(|ip| ip.parse().expect("ip"));
            let config = Arc::new(PgWireConfig::default());
            let (server_io, mut client) = tokio::io::duplex(64 * 1024);
            let rt = Arc::clone(&runtime);
            let server = tokio::spawn(crate::wire::admission::with_connection_peer(
                peer,
                async move {
                    let _ =
                        handle_connection(server_io, rt, config, None, Default::default()).await;
                },
            ));
            write_startup_params(&mut client, &[("user", "alice")]).await;
            read_backend_frame(&mut client).await;
            write_frontend_frame(&mut client, b'p', cstring_body("secret")).await;
            read_until_ready(&mut client).await;
            write_frontend_frame(&mut client, b'Q', cstring_body("SELECT note FROM b172")).await;
            let seen = read_until_ready(&mut client)
                .await
                .iter()
                .any(|(_, body)| body.windows(6).any(|part| part == b"canary"));
            assert_eq!(seen, allowed, "{peer:?}");
            write_frontend_frame(&mut client, b'X', Vec::new()).await;
            server.await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pgwire_closes_the_connections_of_a_changed_user() {
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        runtime.set_auth_store(Arc::clone(&auth));
        runtime.execute_query("CREATE TABLE kept (id INT)").unwrap();
        let cases = crate::auth::store::LOGIN_ENDINGS
            .into_iter()
            .flat_map(|ending| [(ending, false), (ending, true)]);
        for ((ending, end_login), in_transaction) in cases {
            let _ = auth.delete_user("alice");
            auth.create_user("alice", "secret", Role::Write).unwrap();
            let (server_io, mut client) = tokio::io::duplex(64 * 1024);
            let rt = Arc::clone(&runtime);
            let server = tokio::spawn(async move {
                let config = Arc::new(PgWireConfig::default());
                let _ = handle_connection(server_io, rt, config, None, Default::default()).await;
            });
            write_startup_params(&mut client, &[("user", "alice")]).await;
            read_backend_frame(&mut client).await;
            write_frontend_frame(&mut client, b'p', cstring_body("secret")).await;
            read_until_ready(&mut client).await;
            if in_transaction {
                for sql in ["BEGIN", "INSERT INTO kept (id) VALUES (1)"] {
                    write_frontend_frame(&mut client, b'Q', cstring_body(sql)).await;
                    let replies = read_until_ready(&mut client).await;
                    assert!(replies.iter().all(|(tag, _)| *tag != b'E'), "{sql}");
                }
            }
            end_login(&auth);
            // The client sends nothing more, and the connection still ends.
            let refused = read_backend_frame(&mut client);
            let (tag, body) = tokio::time::timeout(std::time::Duration::from_secs(30), refused)
                .await
                .unwrap_or_else(|_| panic!("{ending}: the connection stays open"));
            assert_eq!(tag, b'E', "{ending}");
            assert!(String::from_utf8_lossy(&body).contains("57P01"));
            server.await.unwrap();
            let kept = runtime.execute_query("SELECT id FROM kept").unwrap();
            assert!(kept.result.records.is_empty(), "{ending}");
        }
    }

    #[tokio::test]
    async fn pgwire_password_auth_installs_statement_identity() {
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user_in_tenant(Some("acme"), "alice", "secret", Role::Write)
            .unwrap();
        runtime.set_auth_store(auth);

        let config = Arc::new(PgWireConfig::default());
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            handle_connection(server_io, runtime, config, None, Default::default())
                .await
                .unwrap();
        });

        write_startup_params(&mut client_io, &[("user", "alice"), ("tenant", "acme")]).await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'R');
        assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 3);
        write_frontend_frame(&mut client_io, b'p', cstring_body("secret")).await;
        read_until_ready(&mut client_io).await;

        // The authenticated identity must drive CURRENT_USER/ROLE/TENANT so
        // the simple-query path yields real rows (T,D,C,Z), transport-
        // invariant with the native wire.
        write_frontend_frame(
            &mut client_io,
            b'Q',
            cstring_body("SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_TENANT()"),
        )
        .await;
        let frames = read_until_ready(&mut client_io).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"TDCZ"
        );
        let cells = decode_data_row(&frames[1].1);
        assert_eq!(cells[0].as_deref(), Some(b"alice".as_slice()));
        assert_eq!(cells[1].as_deref(), Some(b"write".as_slice()));
        assert_eq!(cells[2].as_deref(), Some(b"acme".as_slice()));

        write_frontend_frame(&mut client_io, b'X', Vec::new()).await;
        server.await.unwrap();
    }

    /// Drivers read these views for every user, most of them with the extended
    /// protocol. Both protocols answer, and name only what the user may read.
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

        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        for sql in [
            "CREATE TABLE shown (id INTEGER PRIMARY KEY, shown_note TEXT, denied_note TEXT)",
            "CREATE INDEX shown_index ON shown (shown_note) USING HASH",
            "CREATE TABLE hidden (id INTEGER PRIMARY KEY, hidden_note TEXT)",
            "CREATE INDEX hidden_index ON hidden (hidden_note) USING HASH",
            // pg_class counts the rows of such a table with a query of its own.
            "CREATE POLICY every_row ON shown FOR SELECT USING (id > 0)",
            "ALTER TABLE shown ENABLE ROW LEVEL SECURITY",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        auth.create_user("reader", "secret", Role::Write).unwrap();
        for (user, role) in [("stranger", Role::Write), ("chief", Role::Admin)] {
            auth.create_user_in_tenant(Some("acme"), user, "secret", role)
                .unwrap();
        }
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(
                r#"{"id":"one-table","version":1,"statements":[
                {"effect":"allow","actions":["select"],"resources":["table:shown"]},
                {"effect":"deny","actions":["select"],"resources":["column:shown.denied_note"]}]}"#,
            )
            .expect("policy"),
        )
        .expect("install policy");
        auth.attach_policy(
            crate::auth::store::PrincipalRef::User(UserId::platform("reader")),
            "one-table",
        )
        .expect("attach policy");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth));

        for (user, tenant, reads) in [
            ("reader", None, true),
            ("stranger", Some("acme"), false),
            ("chief", Some("acme"), false),
        ] {
            let (server_io, mut client) = tokio::io::duplex(64 * 1024);
            let rt = Arc::clone(&runtime);
            let server = tokio::spawn(async move {
                let config = Arc::new(PgWireConfig::default());
                let _ = handle_connection(server_io, rt, config, None, Default::default()).await;
            });
            let mut startup = vec![("user", user)];
            startup.extend(tenant.map(|tenant| ("tenant", tenant)));
            write_startup_params(&mut client, &startup).await;
            read_backend_frame(&mut client).await;
            write_frontend_frame(&mut client, b'p', cstring_body("secret")).await;
            read_until_ready(&mut client).await;

            for extended in [false, true] {
                for (view, name) in VIEWS {
                    let sql = format!("SELECT * FROM {view}");
                    let seen = read_as_text(&mut client, &sql, extended, &[]).await;
                    let case = format!("{user}, extended: {extended}, {view}: {seen:?}");
                    let seen = seen.unwrap_or_else(|| panic!("{case}"));
                    assert_eq!(seen.contains(name), reads, "{case}");
                    assert!(!seen.contains("hidden"), "{case}");
                    assert!(!seen.contains("denied_note"), "{case}");
                }
                // Names nothing of a user: every login gets the schema.
                let sql = "SELECT nspname FROM pg_catalog.pg_namespace";
                let seen = read_as_text(&mut client, sql, extended, &[]).await;
                assert!(seen.is_some_and(|seen| seen.contains("red")), "{user}");
            }
            for (table, column, there) in [
                ("shown", "shown_note", reads),
                ("hidden", "hidden_note", false),
            ] {
                let seen = read_as_text(&mut client, HAS_COLUMN, true, &[table, column]).await;
                let count = if there { "1" } else { "0" };
                assert_eq!(seen.as_deref(), Some(count), "{user}: {table}.{column}");
            }
            write_frontend_frame(&mut client, b'X', Vec::new()).await;
            server.await.unwrap();
        }
    }

    /// The cells of a result as one text, or `None` when the server refused.
    async fn read_as_text<S: AsyncRead + AsyncWrite + Unpin>(
        client: &mut S,
        sql: &str,
        extended: bool,
        params: &[&str],
    ) -> Option<String> {
        if extended {
            let params: Vec<_> = params.iter().map(|value| Some(value.as_bytes())).collect();
            write_frontend_frame(client, b'P', parse_body("", sql, &[])).await;
            write_frontend_frame(client, b'B', bind_body("", "", &[], &params, &[])).await;
            write_frontend_frame(client, b'E', execute_body("", 0)).await;
            write_frontend_frame(client, b'S', Vec::new()).await;
        } else {
            write_frontend_frame(client, b'Q', cstring_body(sql)).await;
        }
        let frames = read_until_ready(client).await;
        if frames.iter().any(|(tag, _)| *tag == b'E') {
            return None;
        }
        let cells = frames
            .iter()
            .filter(|(tag, _)| *tag == b'D')
            .flat_map(|(_, body)| decode_data_row(body))
            .flatten()
            .map(|cell| String::from_utf8_lossy(&cell).into_owned())
            .collect::<Vec<_>>();
        Some(cells.join(" "))
    }

    #[tokio::test]
    async fn buffered_stream_flushes_replies_before_waiting_for_input() {
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        let (io, mut client) = tokio::io::duplex(8192);
        let server = tokio::spawn(handle_connection(
            tokio::io::BufStream::new(io),
            runtime,
            Arc::new(PgWireConfig::default()),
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
        .expect("buffered replies must reach a client waiting for them");
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn extended_query_errors_discard_the_batch_until_sync() {
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(handle_connection(
            server_io,
            runtime,
            Arc::new(PgWireConfig::default()),
            None,
            Default::default(),
        ));
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;

        write_frontend_frame(&mut client, b'P', parse_body("p", "SELECT $1::int", &[0])).await;
        write_frontend_frame(&mut client, b'D', describe_body(b'S', "p")).await;
        write_frontend_frame(&mut client, b'S', vec![]).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(frames[1], (b't', vec![0, 1, 0, 0, 0, 23]));
        for (tag, body, sqlstate) in [
            (b'B', bind_body("", "p", &[], &[], &[]), "08P01"),
            (b'D', describe_body(b'P', "missing"), "34000"),
            (b'E', execute_body("missing", 0), "34000"),
        ] {
            write_frontend_frame(&mut client, tag, body).await;
            write_frontend_frame(&mut client, b'P', parse_body("ignored", "", &[])).await;
            write_frontend_frame(&mut client, b'S', vec![]).await;
            let frames = read_until_ready(&mut client).await;
            assert_eq!(
                frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
                b"EZ"
            );
            assert_eq!(error_response_field(&frames[0].1, b'C'), Some(sqlstate));
        }
        write_frontend_frame(&mut client, b'Q', cstring_body("SELECT 1")).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"TDCZ"
        );
        write_frontend_frame(&mut client, b'X', vec![]).await;
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn empty_query_cycles_keep_the_session_usable() {
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(handle_connection(
            server_io,
            runtime,
            Arc::new(PgWireConfig::default()),
            None,
            Default::default(),
        ));
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;

        for sql in ["-- ping", " ; /* a /* nested */ b */ ; -- tail\r\n"] {
            write_frontend_frame(&mut client, b'Q', cstring_body(sql)).await;
            let frames = read_until_ready(&mut client).await;
            assert_eq!(frames, [(b'I', vec![]), (b'Z', vec![b'I'])]);
        }

        write_frontend_frame(&mut client, b'P', parse_body("probe", "/* valid */", &[])).await;
        write_frontend_frame(&mut client, b'D', describe_body(b'S', "probe")).await;
        write_frontend_frame(&mut client, b'B', bind_body("p", "probe", &[], &[], &[])).await;
        write_frontend_frame(&mut client, b'D', describe_body(b'P', "p")).await;
        write_frontend_frame(&mut client, b'E', execute_body("p", 0)).await;
        write_frontend_frame(&mut client, b'S', vec![]).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"1tn2nIZ"
        );
        assert_eq!(frames[1].1, [0, 0]);

        write_frontend_frame(&mut client, b'Q', cstring_body("/* unfinished")).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(error_response_field(&frames[0].1, b'C'), Some("42601"));
        write_frontend_frame(&mut client, b'Q', cstring_body("-- health\rSELECT 1")).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"TDCZ"
        );
        write_frontend_frame(&mut client, b'X', vec![]).await;
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn extended_names_follow_postgres_lifetimes() {
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        let (server_io, mut client) = tokio::io::duplex(8192);
        let server = tokio::spawn(handle_connection(
            server_io,
            runtime,
            Arc::new(PgWireConfig::default()),
            None,
            Default::default(),
        ));
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;

        let original = parse_body("known", "SELECT $1", &[23]);
        let replacement = parse_body("known", "SELECT $1 AS replacement", &[23]);
        write_frontend_frame(&mut client, b'P', original.clone()).await;
        write_frontend_frame(&mut client, b'P', replacement.clone()).await;
        write_frontend_frame(&mut client, b'S', vec![]).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"1EZ"
        );
        assert_eq!(error_response_field(&frames[1].1, b'C'), Some("42P05"));
        write_frontend_frame(&mut client, b'D', describe_body(b'S', "known")).await;
        write_frontend_frame(&mut client, b'S', vec![]).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            decode_row_description(&frames[1].1),
            vec![("?column?".into(), 23)]
        );

        let bind = bind_body("p", "known", &[], &[Some(b"42")], &[]);
        write_frontend_frame(&mut client, b'B', bind.clone()).await;
        write_frontend_frame(&mut client, b'B', bind).await;
        write_frontend_frame(&mut client, b'E', execute_body("p", 0)).await;
        write_frontend_frame(&mut client, b'S', vec![]).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"2EZ"
        );
        assert_eq!(error_response_field(&frames[1].1, b'C'), Some("42P03"));

        write_frontend_frame(&mut client, b'C', describe_body(b'S', "known")).await;
        write_frontend_frame(&mut client, b'P', replacement).await;
        write_frontend_frame(
            &mut client,
            b'B',
            bind_body("", "known", &[], &[Some(b"7")], &[]),
        )
        .await;
        write_frontend_frame(&mut client, b'D', describe_body(b'P', "")).await;
        write_frontend_frame(&mut client, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut client, b'S', vec![]).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"312TDCZ"
        );
        assert_eq!(
            decode_row_description(&frames[3].1),
            vec![("replacement".into(), 23)]
        );
        assert_eq!(decode_data_row(&frames[4].1), vec![Some(b"7".to_vec())]);

        for reset in [b'P', b'Q'] {
            write_frontend_frame(&mut client, b'P', parse_body("", "SELECT $1", &[23])).await;
            if reset == b'P' {
                let invalid = parse_body("", "SELECT 1; SELECT 2", &[]);
                write_frontend_frame(&mut client, b'P', invalid).await;
                write_frontend_frame(&mut client, b'S', vec![]).await;
                let frames = read_until_ready(&mut client).await;
                assert_eq!(error_response_field(&frames[1].1, b'C'), Some("42601"));
                assert_eq!(
                    error_response_field(&frames[1].1, b'M'),
                    Some("cannot insert multiple commands into a prepared statement")
                );
            } else {
                write_frontend_frame(&mut client, b'Q', cstring_body("SELECT 1")).await;
                read_until_ready(&mut client).await;
            }
            write_frontend_frame(
                &mut client,
                b'B',
                bind_body("", "", &[], &[Some(b"7")], &[]),
            )
            .await;
            write_frontend_frame(&mut client, b'S', vec![]).await;
            let frames = read_until_ready(&mut client).await;
            assert_eq!(error_response_field(&frames[0].1, b'C'), Some("26000"));
        }
        write_frontend_frame(&mut client, b'X', vec![]).await;
        server.await.expect("server task").expect("connection");
    }

    #[tokio::test]
    async fn extended_portal_resumes_at_exact_limit_without_replaying_rows() {
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        let (server_io, mut client) = tokio::io::duplex(8192);
        let server = tokio::spawn(handle_connection(
            server_io,
            runtime,
            Arc::new(PgWireConfig::default()),
            None,
            Default::default(),
        ));
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;

        for explicit in [false, true] {
            if explicit {
                write_frontend_frame(&mut client, b'Q', cstring_body("BEGIN")).await;
                assert_eq!(
                    read_until_ready(&mut client)
                        .await
                        .last()
                        .map(|f| f.1.as_slice()),
                    Some(b"T".as_slice())
                );
            }
            write_frontend_frame(&mut client, b'P', parse_body("", "SELECT $1", &[23])).await;
            write_frontend_frame(
                &mut client,
                b'B',
                bind_body("", "", &[], &[Some(b"42")], &[]),
            )
            .await;
            write_frontend_frame(&mut client, b'E', execute_body("", 1)).await;
            assert_eq!(read_backend_frame(&mut client).await, (b'1', vec![]));
            assert_eq!(read_backend_frame(&mut client).await, (b'2', vec![]));
            let (tag, body) = read_backend_frame(&mut client).await;
            assert_eq!(tag, b'D');
            assert_eq!(decode_data_row(&body), vec![Some(b"42".to_vec())]);
            assert_eq!(read_backend_frame(&mut client).await, (b's', vec![]));

            if explicit {
                write_frontend_frame(&mut client, b'S', vec![]).await;
                assert_eq!(read_backend_frame(&mut client).await, (b'Z', b"T".to_vec()));
            }
            for _ in 0..2 {
                write_frontend_frame(&mut client, b'E', execute_body("", 1)).await;
                assert_eq!(
                    read_backend_frame(&mut client).await,
                    (b'C', b"SELECT 0\0".to_vec())
                );
            }
            if explicit {
                write_frontend_frame(&mut client, b'Q', cstring_body("ROLLBACK")).await;
                read_until_ready(&mut client).await;
            }
            write_frontend_frame(&mut client, b'S', vec![]).await;
            assert_eq!(read_backend_frame(&mut client).await, (b'Z', b"I".to_vec()));
            write_frontend_frame(&mut client, b'E', execute_body("", 1)).await;
            write_frontend_frame(&mut client, b'S', vec![]).await;
            let frames = read_until_ready(&mut client).await;
            assert_eq!(
                frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
                b"EZ"
            );
            assert_eq!(error_response_field(&frames[0].1, b'C'), Some("34000"));
        }
        write_frontend_frame(&mut client, b'X', vec![]).await;
        server.await.expect("server task").expect("connection");
    }

    #[tokio::test]
    async fn extended_parameter_projection_describes_only_on_request() {
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        let (server_io, mut client) = tokio::io::duplex(8192);
        let server = tokio::spawn(handle_connection(
            server_io,
            runtime,
            Arc::new(PgWireConfig::default()),
            None,
            Default::default(),
        ));
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;

        write_frontend_frame(&mut client, b'P', parse_body("", "SELECT $1", &[23])).await;
        write_frontend_frame(
            &mut client,
            b'B',
            bind_body("", "", &[], &[Some(b"42")], &[]),
        )
        .await;
        write_frontend_frame(&mut client, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut client, b'S', vec![]).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"12DCZ"
        );
        assert_eq!(decode_data_row(&frames[2].1), vec![Some(b"42".to_vec())]);
        assert_eq!(decode_command_complete(&frames[3].1), "SELECT 1");

        write_frontend_frame(&mut client, b'D', describe_body(b'S', "")).await;
        write_frontend_frame(
            &mut client,
            b'B',
            bind_body("", "", &[1], &[Some(&42i32.to_be_bytes())], &[1]),
        )
        .await;
        write_frontend_frame(&mut client, b'D', describe_body(b'P', "")).await;
        write_frontend_frame(&mut client, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut client, b'S', vec![]).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"tT2TDCZ"
        );
        assert_eq!(frames[0].1, [0, 1, 0, 0, 0, 23]);
        for (index, format) in [(1, [0, 0]), (3, [0, 1])] {
            let body = &frames[index].1;
            assert_eq!(
                decode_row_description(body),
                vec![("?column?".to_owned(), 23)]
            );
            assert!(body.ends_with(&format));
        }
        assert_eq!(
            decode_data_row(&frames[4].1),
            vec![Some(42i32.to_be_bytes().to_vec())]
        );
        write_frontend_frame(&mut client, b'X', vec![]).await;
        server.await.expect("server task").expect("connection");
    }

    #[tokio::test]
    async fn extended_parse_bind_execute_returns_rows() {
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        let config = Arc::new(PgWireConfig::default());
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            handle_connection(server_io, runtime, config, None, Default::default())
                .await
                .unwrap();
        });

        write_startup(&mut client_io).await;
        read_until_ready(&mut client_io).await;

        write_frontend_frame(
            &mut client_io,
            b'P',
            parse_body("", "SELECT 1 ORDER BY 2", &[]),
        )
        .await;
        write_frontend_frame(&mut client_io, b'B', bind_body("", "", &[], &[], &[])).await;
        write_frontend_frame(&mut client_io, b'D', describe_body(b'P', "")).await;
        write_frontend_frame(&mut client_io, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut client_io, b'S', Vec::new()).await;
        let frames = read_until_ready(&mut client_io).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"EZ"
        );
        assert!(frames[0].1.windows(7).any(|field| field == b"C42P10\0"));

        write_frontend_frame(
            &mut client_io,
            b'P',
            parse_body("", "SELECT $1::int", &[PgOid::Int4.as_u32()]),
        )
        .await;
        write_frontend_frame(
            &mut client_io,
            b'B',
            bind_body("", "", &[0], &[Some(b"42".as_slice())], &[]),
        )
        .await;
        write_frontend_frame(&mut client_io, b'D', describe_body(b'P', "")).await;
        write_frontend_frame(&mut client_io, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut client_io, b'S', Vec::new()).await;

        let frames = read_until_ready(&mut client_io).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"12TDCZ"
        );
        let columns = decode_row_description(&frames[2].1);
        assert_eq!(columns.len(), 1);
        let cells = decode_data_row(&frames[3].1);
        assert_eq!(cells.len(), 1);
        assert_eq!(cells[0].as_deref(), Some(b"42".as_slice()));
        assert_eq!(decode_command_complete(&frames[4].1), "SELECT 1");

        write_frontend_frame(&mut client_io, b'X', Vec::new()).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn failed_bind_does_not_execute_the_previous_unnamed_portal() {
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        runtime
            .execute_query("CREATE TABLE bind_rows (n INT)")
            .expect("create test table");
        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let server_runtime = Arc::clone(&runtime);
        let server = tokio::spawn(async move {
            handle_connection(
                server_io,
                server_runtime,
                Arc::new(PgWireConfig::default()),
                None,
                Arc::new(Mutex::new(Sessions::default())),
            )
            .await
            .expect("serve PostgreSQL session");
        });
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;
        write_frontend_frame(
            &mut client,
            b'P',
            parse_body(
                "",
                "INSERT INTO bind_rows (n) VALUES ($1)",
                &[PgOid::Int4.as_u32()],
            ),
        )
        .await;
        write_frontend_frame(
            &mut client,
            b'B',
            bind_body("", "", &[0], &[Some(b" +17 ")], &[]),
        )
        .await;
        write_frontend_frame(&mut client, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut client, b'S', Vec::new()).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"12CZ"
        );

        write_frontend_frame(
            &mut client,
            b'B',
            bind_body("", "", &[0], &[Some(b"4 2")], &[]),
        )
        .await;
        write_frontend_frame(&mut client, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut client, b'S', Vec::new()).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"EZ"
        );
        assert_eq!(error_response_field(&frames[0].1, b'C'), Some("22023"));

        write_frontend_frame(&mut client, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut client, b'S', Vec::new()).await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"EZ"
        );
        assert_eq!(error_response_field(&frames[0].1, b'C'), Some("34000"));

        let result = runtime
            .execute_query("SELECT n FROM bind_rows")
            .expect("read committed rows");
        let [row] = result.result.records.as_slice() else {
            panic!("the valid bind must insert exactly one row");
        };
        assert_eq!(row.get("n"), Some(&Value::Integer(17)));
        write_frontend_frame(&mut client, b'X', Vec::new()).await;
        server.await.expect("join PostgreSQL session");
    }

    async fn open_session(runtime: &Arc<RedDBRuntime>) -> tokio::io::DuplexStream {
        let (server, mut client) = tokio::io::duplex(64 * 1024);
        tokio::spawn(handle_connection(
            server,
            Arc::clone(runtime),
            Default::default(),
            None,
            Default::default(),
        ));
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;
        client
    }

    /// Sends the frames and a Sync. Returns the tags of the answer and its
    /// frames.
    async fn exchange(
        client: &mut tokio::io::DuplexStream,
        frames: Vec<(u8, Vec<u8>)>,
    ) -> (String, Vec<(u8, Vec<u8>)>) {
        for (tag, body) in frames {
            write_frontend_frame(client, tag, body).await;
        }
        write_frontend_frame(client, b'S', Vec::new()).await;
        let answer = read_until_ready(client).await;
        let tags = answer.iter().map(|(tag, _)| char::from(*tag)).collect();
        (tags, answer)
    }

    fn run_statement(name: &str, params: &[Option<&[u8]>]) -> Vec<(u8, Vec<u8>)> {
        vec![
            (b'B', bind_body("", name, &[], params, &[])),
            (b'E', execute_body("", 0)),
        ]
    }

    fn session_runtime(statements: &[&str]) -> Arc<RedDBRuntime> {
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        change(&runtime, statements);
        runtime
    }

    fn change(runtime: &RedDBRuntime, statements: &[&str]) {
        for statement in statements {
            runtime
                .execute_query(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
    }

    #[tokio::test]
    async fn prepared_statements_run_after_other_definitions_change() {
        let runtime = session_runtime(&[
            "CREATE TABLE people (id INT, name TEXT)",
            "INSERT INTO people (id, name) VALUES (1, 'ada')",
        ]);
        let mut client = open_session(&runtime).await;
        let (tags, _) = exchange(
            &mut client,
            vec![
                (
                    b'P',
                    parse_body("read", "SELECT id, name FROM people WHERE id = $1", &[23]),
                ),
                (b'D', describe_body(b'S', "read")),
                (
                    b'P',
                    parse_body(
                        "write",
                        "INSERT INTO people (id, name) VALUES ($1, 'x')",
                        &[23],
                    ),
                ),
                (
                    b'Q',
                    cstring_body("PREPARE by_sql AS SELECT name FROM people WHERE id = 1"),
                ),
            ],
        )
        .await;
        assert_eq!(tags, "1tT1CZ");
        read_until_ready(&mut client).await;
        for (round, statement) in [
            "CREATE TABLE another (id INT)",
            "CREATE INDEX people_id ON people (id) USING HASH",
            "ALTER TABLE people ADD COLUMN age INT",
            "DROP TABLE another",
        ]
        .into_iter()
        .enumerate()
        {
            change(&runtime, &[statement]);
            // Twice: the statement is as good as new, not only this once.
            for _ in 0..2 {
                let (tags, answer) =
                    exchange(&mut client, run_statement("read", &[Some(b"1")])).await;
                assert_eq!(tags, "2DCZ", "{statement}: {answer:?}");
                assert_eq!(
                    decode_data_row(&answer[1].1),
                    [Some(b"1".to_vec()), Some(b"ada".to_vec())]
                );
            }
            let id = (round + 10).to_string();
            let (tags, answer) =
                exchange(&mut client, run_statement("write", &[Some(id.as_bytes())])).await;
            assert_eq!(tags, "2CZ", "{statement}: {answer:?}");
            write_frontend_frame(&mut client, b'Q', cstring_body("EXECUTE by_sql")).await;
            let answer = read_until_ready(&mut client).await;
            assert_eq!(
                answer.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
                b"TDCZ",
                "{statement}: {answer:?}"
            );
        }
        let count = runtime
            .execute_query("SELECT COUNT(*) AS n FROM people")
            .expect("count");
        assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(5)));
    }

    #[tokio::test]
    async fn a_prepared_statement_with_other_columns_is_refused_before_it_runs() {
        let runtime = session_runtime(&[
            "CREATE TABLE people (id INT, name TEXT)",
            "INSERT INTO people (id, name) VALUES (1, 'ada')",
        ]);
        let mut client = open_session(&runtime).await;
        let (tags, _) = exchange(
            &mut client,
            vec![
                (
                    b'P',
                    parse_body(
                        "gone",
                        "DELETE FROM people WHERE id = $1 RETURNING *",
                        &[23],
                    ),
                ),
                (b'D', describe_body(b'S', "gone")),
                (b'P', parse_body("read", "SELECT name FROM people", &[])),
                (b'D', describe_body(b'S', "read")),
                (b'P', parse_body("untold", "SELECT * FROM people", &[])),
            ],
        )
        .await;
        assert_eq!(tags, "1tT1tT1Z");

        change(&runtime, &["ALTER TABLE people ADD COLUMN age INT"]);
        let refused = |answer: &[(u8, Vec<u8>)]| {
            assert_eq!(error_response_field(&answer[0].1, b'C'), Some("0A000"));
            assert_eq!(
                error_response_field(&answer[0].1, b'M'),
                Some("cached plan must not change result type")
            );
        };
        let (tags, answer) = exchange(&mut client, run_statement("gone", &[Some(b"1")])).await;
        assert_eq!(tags, "EZ", "{answer:?}");
        refused(&answer);
        // Nothing was deleted, and a client that never heard of the columns
        // gets the new ones.
        let (tags, answer) = exchange(&mut client, run_statement("untold", &[])).await;
        assert_eq!(tags, "2TDCZ", "{answer:?}");
        assert_eq!(
            decode_row_description(&answer[1].1)
                .into_iter()
                .map(|(name, _)| name)
                .collect::<Vec<_>>(),
            ["id", "name", "age"]
        );
        let (tags, answer) = exchange(&mut client, run_statement("read", &[])).await;
        assert_eq!(tags, "2DCZ", "{answer:?}");

        // The same name with another type.
        change(
            &runtime,
            &[
                "DROP TABLE people",
                "CREATE TABLE people (id INT, name INT)",
                "INSERT INTO people (id, name) VALUES (1, 7)",
            ],
        );
        let (tags, answer) = exchange(&mut client, run_statement("read", &[])).await;
        assert_eq!(tags, "EZ", "{answer:?}");
        refused(&answer);
    }

    #[tokio::test]
    async fn a_prepared_insert_follows_the_order_of_the_new_columns() {
        let runtime = session_runtime(&["CREATE TABLE pairs (a TEXT, b TEXT)"]);
        let mut client = open_session(&runtime).await;
        exchange(
            &mut client,
            vec![(
                b'P',
                parse_body("put", "INSERT INTO pairs VALUES ($1, $2)", &[25, 25]),
            )],
        )
        .await;
        change(
            &runtime,
            &["DROP TABLE pairs", "CREATE TABLE pairs (b TEXT, a TEXT)"],
        );
        let (tags, answer) = exchange(
            &mut client,
            run_statement("put", &[Some(b"first"), Some(b"second")]),
        )
        .await;
        assert_eq!(tags, "2CZ", "{answer:?}");
        let rows = runtime.execute_query("SELECT a, b FROM pairs").unwrap();
        assert_eq!(rows.result.records[0].get("b"), Some(&Value::text("first")));
        assert_eq!(
            rows.result.records[0].get("a"),
            Some(&Value::text("second"))
        );
    }

    #[tokio::test]
    async fn a_prepared_statement_runs_in_the_tenant_that_it_names() {
        let runtime = session_runtime(&[
            "CREATE TABLE ten (id INT, org TEXT, val TEXT)",
            "INSERT INTO ten (id, org, val) VALUES (1, 'acme', 'A'), (2, 'globex', 'G')",
            "ALTER TABLE ten ENABLE TENANCY ON (org)",
        ]);
        let mut client = open_session(&runtime).await;
        for (tenant, id, val) in [("acme", "1", "A"), ("globex", "2", "G")] {
            let row = [id, tenant, val].map(|value| Some(value.as_bytes().to_vec()));
            let within = |statement: &str| format!("WITHIN TENANT '{tenant}' {statement}");
            for (statement, params) in [
                (within("SELECT * FROM ten"), &[][..]),
                (within("SELECT * FROM ten WHERE id IN (1, 2)"), &[]),
                (
                    within("SELECT * FROM ten WHERE id = $1::int"),
                    &[Some(id.as_bytes())],
                ),
            ] {
                let mut frames = vec![
                    (b'P', parse_body("", &statement, &[])),
                    (b'D', describe_body(b'S', "")),
                ];
                frames.extend(run_statement("", params));
                let (tags, answer) = exchange(&mut client, frames).await;
                assert_eq!(tags, "1tT2DCZ", "{statement}: {answer:?}");
                assert_eq!(
                    decode_row_description(&answer[2].1)
                        .into_iter()
                        .map(|(name, _)| name)
                        .collect::<Vec<_>>(),
                    ["id", "org", "val"]
                );
                assert_eq!(decode_data_row(&answer[4].1), row, "{statement}");
            }
        }
    }

    #[tokio::test]
    async fn a_portal_keeps_the_rows_it_has_read() {
        let runtime = session_runtime(&[
            "CREATE TABLE counted (id INT)",
            "INSERT INTO counted (id) VALUES (1), (2), (3)",
        ]);
        let mut client = open_session(&runtime).await;
        // Outside a transaction Sync closes the portal.
        write_frontend_frame(&mut client, b'Q', cstring_body("BEGIN")).await;
        read_until_ready(&mut client).await;
        let (tags, _) = exchange(
            &mut client,
            vec![
                (
                    b'P',
                    parse_body("all", "SELECT id FROM counted ORDER BY id", &[]),
                ),
                (b'B', bind_body("cursor", "all", &[], &[], &[])),
                (b'D', describe_body(b'P', "cursor")),
                (b'E', execute_body("cursor", 1)),
            ],
        )
        .await;
        assert_eq!(tags, "12TDsZ");
        change(&runtime, &["CREATE TABLE another (id INT)"]);
        let (tags, answer) = exchange(&mut client, vec![(b'E', execute_body("cursor", 0))]).await;
        assert_eq!(tags, "DDCZ", "{answer:?}");
        assert_eq!(decode_data_row(&answer[1].1), [Some(b"3".to_vec())]);
    }

    #[test]
    fn prepared_pg_utility_statements_preserve_ddl_and_transactions() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let registry = PreparedRegistry::new();
        let execute = |sql: &str, params: Vec<ParamValue>| {
            let prepared = registry
                .prepare(&runtime, sql)
                .expect("prepare utility or DML");
            execute_pg_query_result(&runtime, None, &registry, prepared.id, sql, &params)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
        };
        execute("CREATE TABLE pg_utilities (id INT)", Vec::new());
        execute("BEGIN", Vec::new());
        execute(
            "INSERT INTO pg_utilities (id) VALUES ($1)",
            vec![ParamValue::Int64(1)],
        );
        execute("SAVEPOINT before_second", Vec::new());
        execute(
            "INSERT INTO pg_utilities (id) VALUES ($1)",
            vec![ParamValue::Int64(2)],
        );
        execute("ROLLBACK TO SAVEPOINT before_second", Vec::new());
        execute("COMMIT", Vec::new());
        let result = execute("SELECT id FROM pg_utilities", Vec::new());
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].get("id"), Some(&Value::Integer(1)));
        execute("DROP TABLE pg_utilities", Vec::new());
        assert!(runtime
            .db()
            .store()
            .get_collection("pg_utilities")
            .is_none());
    }

    #[tokio::test]
    async fn extended_table_projection_honors_binary_bind_even_for_empty_results() {
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        runtime
            .execute_query("CREATE TABLE pg_binary (id INTEGER PRIMARY KEY)")
            .unwrap();
        runtime
            .execute_query("INSERT INTO pg_binary (id) VALUES (42)")
            .unwrap();
        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            handle_connection(
                server_io,
                runtime,
                Default::default(),
                None,
                Default::default(),
            )
            .await
            .unwrap();
        });
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;
        let sql = "SELECT id FROM pg_binary WHERE id = $1";
        let oid = PgOid::Int4.as_u32();
        write_frontend_frame(&mut client, b'P', parse_body("s", sql, &[oid])).await;
        for id in [b"42", b"43"] {
            let bind = bind_body("", "s", &[], &[Some(id.as_slice())], &[1]);
            write_frontend_frame(&mut client, b'B', bind).await;
            write_frontend_frame(&mut client, b'D', describe_body(b'P', "")).await;
            write_frontend_frame(&mut client, b'E', execute_body("", 0)).await;
            write_frontend_frame(&mut client, b'S', Vec::new()).await;
            let frames = read_until_ready(&mut client).await;
            let tags = frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>();
            let description = if id == b"42" {
                assert_eq!(tags, b"12TDCZ");
                assert_eq!(
                    decode_data_row(&frames[3].1),
                    [Some(42i32.to_be_bytes().to_vec())]
                );
                &frames[2].1
            } else {
                assert_eq!(tags, b"2TCZ");
                &frames[1].1
            };
            assert_eq!(
                decode_row_description(description),
                [("id".to_owned(), oid)]
            );
            assert!(description.ends_with(&1i16.to_be_bytes()));
        }
        write_frontend_frame(&mut client, b'X', Vec::new()).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn extended_repeated_execute_parses_prepared_shape_once() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        runtime
            .execute_query("CREATE TABLE pg_parse_once (id INT)")
            .unwrap();
        runtime
            .execute_query("INSERT INTO pg_parse_once (id) VALUES (42)")
            .unwrap();
        let prepared_registry = PreparedRegistry::new();
        let mut prepared = HashMap::new();
        let mut portals = HashMap::new();
        let (mut server_io, _client_io) = tokio::io::duplex(64 * 1024);

        handle_parse(
            &mut server_io,
            &runtime,
            None,
            &prepared_registry,
            &mut prepared,
            &portals,
            super::super::protocol::ParseMessage {
                statement: "parse_once_stmt".to_string(),
                query: "SELECT id FROM pg_parse_once WHERE id = $1".to_string(),
                param_type_oids: vec![PgOid::Int4.as_u32()],
            },
        )
        .await
        .unwrap();
        assert_eq!(prepared_registry.parse_count(), 1);

        handle_bind(
            &mut server_io,
            &runtime,
            None,
            &prepared_registry,
            &mut prepared,
            &mut portals,
            super::super::protocol::BindMessage {
                portal: "parse_once_portal".to_string(),
                statement: "parse_once_stmt".to_string(),
                param_format_codes: vec![0],
                params: vec![Some(b"42".to_vec())],
                result_format_codes: Vec::new(),
            },
        )
        .await
        .unwrap();

        for _ in 0..2 {
            handle_execute(
                &mut server_io,
                &runtime,
                None,
                &prepared_registry,
                &prepared,
                &mut portals,
                super::super::protocol::ExecuteMessage {
                    portal: "parse_once_portal".to_string(),
                    max_rows: 0,
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(prepared_registry.parse_count(), 1);
    }

    #[tokio::test]
    async fn non_loopback_plaintext_refuses_cleartext_password_without_tls() {
        // Posture (issue #1653): a cleartext password may not be challenged
        // over an unencrypted non-loopback link. The server must refuse
        // *before* sending AuthenticationCleartextPassword, so a driver
        // using sslmode=disable against a remote bind never leaks its
        // password in the clear. `tls_acceptor = None` + no SSLRequest is
        // exactly that plaintext, no-TLS path.
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("alice", "secret", Role::Write).unwrap();
        runtime.set_auth_store(auth);

        // Non-loopback bind: the wildcard address is not a loopback host.
        let config = Arc::new(PgWireConfig {
            bind_addr: "0.0.0.0:5432".to_string(),
            ..PgWireConfig::default()
        });
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move {
            handle_connection(server_io, runtime, config, None, Default::default())
                .await
                .unwrap();
        });

        write_startup_params(&mut client_io, &[("user", "alice")]).await;
        // The refusal arrives directly — never an 'R' cleartext challenge.
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'E', "expected an ErrorResponse, not a challenge");
        assert_eq!(error_response_field(&body, b'C'), Some("28000"));

        // The connection is closed after the refusal.
        let mut eof = [0u8; 1];
        assert_eq!(client_io.read(&mut eof).await.unwrap(), 0);
        server.await.unwrap();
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
            assert_eq!(pg_scalar_select_param_index(sql), index, "{sql}");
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
        let runtime = Arc::new(RedDBRuntime::in_memory().unwrap());
        let (server, mut pg) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn(handle_connection(
            server,
            Arc::clone(&runtime),
            Default::default(),
            None,
            Default::default(),
        ));
        write_startup(&mut pg).await;
        read_until_ready(&mut pg).await;
        for (number, set) in ["SET", "set", "SET /* a comment */"]
            .into_iter()
            .enumerate()
        {
            let sql = format!("{set} CONFIG probe.key{number} = 'value{number}'");
            write_frontend_frame(&mut pg, b'Q', cstring_body(&sql)).await;
            let frames = read_until_ready(&mut pg).await;
            assert_eq!(frames[0], (b'C', b"SET ".to_vec()), "{sql}");
            let stored = runtime.execute_query("SHOW CONFIG probe").unwrap();
            let stored = format!("{:?}", stored.result.records);
            assert!(
                stored.contains(&format!("value{number}")),
                "{sql}: {stored}"
            );
        }
        for sql in [
            "SET CONFIG probe.key",
            "SET SECRET probe.key",
            "SET /* a comment */ LOCAL TENANT 'acme'",
        ] {
            write_frontend_frame(&mut pg, b'Q', cstring_body(sql)).await;
            let frames = read_until_ready(&mut pg).await;
            assert_eq!(frames[0].0, b'E', "{sql}");
        }
        write_frontend_frame(&mut pg, b'X', Vec::new()).await;
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn local_tenant_lasts_until_the_transaction_ends() {
        let runtime = Arc::new(RedDBRuntime::in_memory().unwrap());
        let (server, mut pg) = tokio::io::duplex(64 * 1024);
        let task = tokio::spawn(handle_connection(
            server,
            runtime,
            Default::default(),
            None,
            Default::default(),
        ));
        write_startup(&mut pg).await;
        read_until_ready(&mut pg).await;
        for prepared in [false, true] {
            // What it returns: the first value, or else the tag.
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
                if prepared {
                    write_frontend_frame(&mut pg, b'P', parse_body("", sql, &[])).await;
                    write_frontend_frame(&mut pg, b'B', bind_body("", "", &[], &[], &[])).await;
                    write_frontend_frame(&mut pg, b'D', describe_body(b'P', "")).await;
                    write_frontend_frame(&mut pg, b'E', execute_body("", 0)).await;
                    write_frontend_frame(&mut pg, b'S', Vec::new()).await;
                } else {
                    write_frontend_frame(&mut pg, b'Q', cstring_body(sql)).await;
                }
                let frames = read_until_ready(&mut pg).await;
                let answer = frames
                    .iter()
                    .find_map(|(tag, body)| match tag {
                        b'E' => Some("error".to_owned()),
                        b'D' => Some(
                            decode_data_row(body)
                                .swap_remove(0)
                                .map(|value| String::from_utf8(value).unwrap())
                                .unwrap_or_default(),
                        ),
                        b'C' => Some(String::from_utf8_lossy(&body[..body.len() - 1]).into_owned()),
                        _ => None,
                    })
                    .unwrap_or_default();
                assert_eq!(answer, expected, "{sql}, prepared: {prepared}");
            }
        }
        write_frontend_frame(&mut pg, b'X', Vec::new()).await;
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn nullable_timestamp_row_description_preserves_type_in_both_row_orders() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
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
            let result = RuntimeQueryResult {
                query: "SELECT last_login FROM logins".into(),
                mode: QueryMode::Sql,
                statement: "select",
                engine: "runtime",
                result,
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            };
            let mut out = Vec::new();
            emit_success_result(&mut out, (&runtime, None), &result)
                .await
                .unwrap();
            let frames = decode_frames(&out);
            assert_eq!(
                frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
                b"TDDC"
            );
            let columns = decode_row_description(frames[0].1);
            let timestamp_column = columns
                .iter()
                .position(|(name, _)| name == "last_login")
                .unwrap();
            assert_eq!(columns[timestamp_column].1, PgOid::TimestampTz.as_u32());
            assert_eq!(
                decode_data_row(frames[null_index].1)[timestamp_column],
                None
            );
            assert!(decode_data_row(frames[3 - null_index].1)[timestamp_column].is_some());
        }
    }

    #[tokio::test]
    async fn ask_success_result_uses_canonical_pg_wire_row_shape() {
        let mut result = UnifiedResult::with_columns(vec![
            "answer".into(),
            "provider".into(),
            "model".into(),
            "prompt_tokens".into(),
            "completion_tokens".into(),
            "sources_count".into(),
            "sources_flat".into(),
            "citations".into(),
            "validation".into(),
        ]);
        let mut record = UnifiedRecord::new();
        record.set("answer", Value::text("Deploy failed [^1]."));
        record.set("provider", Value::text("openai"));
        record.set("model", Value::text("gpt-4o-mini"));
        record.set("prompt_tokens", Value::Integer(11));
        record.set("completion_tokens", Value::Integer(7));
        record.set(
            "sources_flat",
            Value::Json(
                br#"[{"urn":"urn:reddb:row:deployments:1","kind":"row","collection":"deployments","id":"1"}]"#
                    .to_vec(),
            ),
        );
        record.set(
            "citations",
            Value::Json(br#"[{"marker":1,"urn":"urn:reddb:row:deployments:1"}]"#.to_vec()),
        );
        record.set(
            "validation",
            Value::Json(br#"{"ok":true,"warnings":[],"errors":[]}"#.to_vec()),
        );
        result.push(record);

        let qr = RuntimeQueryResult {
            query: "ASK 'why did deploy fail?'".to_string(),
            mode: QueryMode::Sql,
            statement: "ask",
            engine: "runtime-ai",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        };

        let mut out = Vec::new();
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        emit_success_result(&mut out, (&runtime, None), &qr)
            .await
            .unwrap();
        let frames = decode_frames(&out);

        assert_eq!(
            frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
            b"TDC"
        );

        let columns = decode_row_description(frames[0].1);
        assert_eq!(
            columns,
            vec![
                ("answer".to_string(), PgOid::Text.as_u32()),
                ("cache_hit".to_string(), PgOid::Bool.as_u32()),
                ("citations".to_string(), PgOid::Jsonb.as_u32()),
                ("completion_tokens".to_string(), PgOid::Int8.as_u32()),
                ("cost_usd".to_string(), PgOid::Numeric.as_u32()),
                ("mode".to_string(), PgOid::Text.as_u32()),
                ("model".to_string(), PgOid::Text.as_u32()),
                ("prompt_tokens".to_string(), PgOid::Int8.as_u32()),
                ("provider".to_string(), PgOid::Text.as_u32()),
                ("retry_count".to_string(), PgOid::Int8.as_u32()),
                ("sources_flat".to_string(), PgOid::Jsonb.as_u32()),
                ("validation".to_string(), PgOid::Jsonb.as_u32()),
            ]
        );

        let cells = decode_data_row(frames[1].1);
        assert_eq!(cells.len(), 12);
        assert_eq!(cells[0].as_deref(), Some(b"Deploy failed [^1].".as_slice()));
        assert_eq!(cells[1].as_deref(), Some(b"f".as_slice()));
        assert_eq!(cells[4].as_deref(), Some(b"0".as_slice()));
        assert_eq!(cells[5].as_deref(), Some(b"strict".as_slice()));
        assert_eq!(cells[9].as_deref(), Some(b"0".as_slice()));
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
            let len = u32::from_be_bytes([
                bytes[pos + 1],
                bytes[pos + 2],
                bytes[pos + 3],
                bytes[pos + 4],
            ]) as usize;
            let body_start = pos + 5;
            let body_end = pos + 1 + len;
            frames.push((tag, &bytes[body_start..body_end]));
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
            pos = end + 1;
            pos += 4; // table oid
            pos += 2; // column attr
            let oid = u32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
            pos += 4;
            pos += 2; // type size
            pos += 4; // type mod
            pos += 2; // format
            columns.push((name, oid));
        }
        columns
    }

    fn decode_data_row(body: &[u8]) -> Vec<Option<Vec<u8>>> {
        let count = i16::from_be_bytes([body[0], body[1]]) as usize;
        let mut pos = 2;
        let mut cells = Vec::with_capacity(count);
        for _ in 0..count {
            let len = i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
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
        let mut payload = Vec::new();
        payload.extend_from_slice(&version.to_be_bytes());
        for (name, value) in params {
            push_pg_cstring(&mut payload, name);
            push_pg_cstring(&mut payload, value);
        }
        payload.push(0);
        let len = (payload.len() + 4) as u32;
        stream.write_all(&len.to_be_bytes()).await.unwrap();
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

    async fn read_backend_frame<R: AsyncRead + Unpin>(stream: &mut R) -> (u8, Vec<u8>) {
        let mut tag = [0u8; 1];
        stream.read_exact(&mut tag).await.unwrap();
        let mut len = [0u8; 4];
        stream.read_exact(&mut len).await.unwrap();
        let len = u32::from_be_bytes(len) as usize;
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).await.unwrap();
        (tag[0], body)
    }

    async fn read_until_ready<R: AsyncRead + Unpin>(stream: &mut R) -> Vec<(u8, Vec<u8>)> {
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
        push_pg_cstring(&mut out, portal);
        push_pg_cstring(&mut out, statement);
        out.extend_from_slice(&(formats.len() as i16).to_be_bytes());
        for format in formats {
            out.extend_from_slice(&format.to_be_bytes());
        }
        out.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in params {
            match param {
                Some(bytes) => {
                    out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    out.extend_from_slice(bytes);
                }
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        out.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
        for format in result_formats {
            out.extend_from_slice(&format.to_be_bytes());
        }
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
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        runtime
            .execute_query("CREATE TABLE pg_buf_rows (id BIGINT PRIMARY KEY, v INTEGER)")
            .unwrap();
        let vals = (1..=500)
            .map(|i| format!("({i}, {})", i * 10))
            .collect::<Vec<_>>()
            .join(", ");
        runtime
            .execute_query(&format!("INSERT INTO pg_buf_rows (id, v) VALUES {vals}"))
            .unwrap();

        let (server_io, mut client) = tokio::io::duplex(256 * 1024);
        let server = tokio::spawn(handle_connection(
            server_io,
            runtime,
            Arc::new(PgWireConfig::default()),
            None,
            Default::default(),
        ));
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;

        let mut query = b"SELECT id, v FROM pg_buf_rows ORDER BY id".to_vec();
        query.push(0);
        write_frontend_frame(&mut client, b'Q', query).await;
        let frames = read_until_ready(&mut client).await;
        let data_rows: Vec<_> = frames.iter().filter(|(tag, _)| *tag == b'D').collect();
        assert_eq!(
            data_rows.len(),
            500,
            "all 500 buffered DataRows must arrive"
        );
        assert!(
            frames
                .iter()
                .any(|(tag, body)| *tag == b'C' && body == b"SELECT 500\0"),
            "CommandComplete must report SELECT 500"
        );
        write_frontend_frame(&mut client, b'X', Vec::new()).await;
        server.await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pgwire_wires_pre_auth_and_transaction_admission_gate_without_deadlock_or_idle_hold() {
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
        runtime.set_execution_admission_gate_disabled(false);
        runtime.configure_transaction_admission(1, 0, 2);

        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(handle_connection(
            server_io,
            Arc::clone(&runtime),
            Arc::new(PgWireConfig::default()),
            None,
            Default::default(),
        ));
        write_startup(&mut client).await;
        read_until_ready(&mut client).await;

        // 1. Startup handshake consumed and released a PreAuthAdmission slot.
        let pre_snap = runtime.execution_admission().pre_auth().snapshot();
        assert_eq!(pre_snap.admitted_total, 1);
        assert_eq!(pre_snap.active, 0);

        // 2. Autocommit SELECT acquires a TransactionPermit and releases it
        //    immediately once Idle (never held across idle socket reads).
        write_frontend_frame(&mut client, b'Q', b"SELECT 1\0".to_vec()).await;
        let frames = read_until_ready(&mut client).await;
        assert!(frames.iter().any(|(tag, _)| *tag == b'D'));
        let txn_after_select = runtime.execution_admission().transaction_gate().snapshot();
        assert_eq!(txn_after_select.admitted_total, 1);
        assert_eq!(txn_after_select.active, 0);

        // 3. Explicit multi-statement transaction (`BEGIN` -> `SELECT 2` -> `COMMIT`):
        //    holds the single permit (active_max=1, queued_max=0) across statements
        //    WITHOUT deadlocking on `SELECT 2` or `COMMIT`, and releases on `COMMIT`.
        write_frontend_frame(&mut client, b'Q', b"BEGIN\0".to_vec()).await;
        let _ = read_until_ready(&mut client).await;
        assert_eq!(
            runtime
                .execution_admission()
                .transaction_gate()
                .snapshot()
                .active,
            1,
            "open PGWire BEGIN transaction must hold its transaction-grain permit"
        );

        write_frontend_frame(&mut client, b'Q', b"SELECT 2\0".to_vec()).await;
        let in_tx_frames = read_until_ready(&mut client).await;
        assert!(
            in_tx_frames.iter().any(|(tag, _)| *tag == b'D'),
            "statement inside open transaction must reuse permit without deadlock"
        );

        write_frontend_frame(&mut client, b'Q', b"COMMIT\0".to_vec()).await;
        let _ = read_until_ready(&mut client).await;
        let txn_after_commit = runtime.execution_admission().transaction_gate().snapshot();
        assert_eq!(
            txn_after_commit.active, 0,
            "COMMIT must immediately release the transaction permit"
        );
        assert_eq!(
            txn_after_commit.admitted_total, 2,
            "BEGIN..SELECT..COMMIT must consume exactly one transaction admission permit"
        );

        // 4. External saturation rejects a new idle query with SQLSTATE 53000 +
        //    `transaction_queue_full` and increments rejected_total.
        let held = runtime
            .execution_admission()
            .transaction_gate()
            .acquire()
            .await
            .expect("saturate single slot");
        write_frontend_frame(&mut client, b'Q', b"SELECT 3\0".to_vec()).await;
        let sat_frames = read_until_ready(&mut client).await;
        let err_body = sat_frames
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .map(|(_, body)| String::from_utf8_lossy(body).into_owned())
            .expect("saturated PGWire query must emit ErrorResponse");
        assert!(
            err_body.contains("53000"),
            "expected SQLSTATE 53000: {err_body}"
        );
        assert!(
            err_body.contains("transaction_queue_full"),
            "expected transaction_queue_full: {err_body}"
        );
        assert_eq!(
            runtime
                .execution_admission()
                .transaction_gate()
                .snapshot()
                .rejected_total,
            1
        );

        // 5. Rollback switch cleanly bypasses the saturated gate.
        runtime.set_execution_admission_gate_disabled(true);
        write_frontend_frame(&mut client, b'Q', b"SELECT 4\0".to_vec()).await;
        let bypass_frames = read_until_ready(&mut client).await;
        assert!(
            bypass_frames.iter().any(|(tag, _)| *tag == b'D'),
            "rollback switch must bypass saturated transaction gate on PGWire"
        );

        drop(held);
        write_frontend_frame(&mut client, b'X', Vec::new()).await;
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn b118a_pgwire_default_transaction_read_only_enforces_25006_and_isolates_rw_sibling() {
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        runtime
            .execute_query("CREATE TABLE pg_b118a (id INTEGER PRIMARY KEY, name TEXT)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO pg_b118a (id, name) VALUES (1, 'seed')")
            .expect("seed row");

        // 1. Read-only PGWire session via startup parameter `default_transaction_read_only=on`.
        let (ro_server_io, mut ro_client) = tokio::io::duplex(64 * 1024);
        let ro_rt = Arc::clone(&runtime);
        let ro_server = tokio::spawn(handle_connection(
            ro_server_io,
            ro_rt,
            Arc::new(PgWireConfig::default()),
            None,
            Default::default(),
        ));
        write_startup_params(
            &mut ro_client,
            &[("user", "reddb"), ("default_transaction_read_only", "on")],
        )
        .await;
        let startup_frames = read_until_ready(&mut ro_client).await;
        let has_ro_param = startup_frames.iter().any(|(tag, body)| {
            *tag == b'S' && body.as_slice() == b"default_transaction_read_only\0on\0"
        });
        assert!(
            has_ro_param,
            "startup ParameterStatus must advertise default_transaction_read_only=on"
        );

        // SHOW default_transaction_read_only and SHOW transaction_read_only both report "on".
        for show_sql in [
            "SHOW default_transaction_read_only",
            "SHOW transaction_read_only",
        ] {
            write_frontend_frame(&mut ro_client, b'Q', cstring_body(show_sql)).await;
            let frames = read_until_ready(&mut ro_client).await;
            let row = frames
                .iter()
                .find(|(tag, _)| *tag == b'D')
                .map(|(_, body)| decode_data_row(body))
                .unwrap_or_else(|| panic!("expected DataRow for `{show_sql}`"));
            assert_eq!(row, vec![Some(b"on".to_vec())], "for `{show_sql}`");
        }

        // Reads & read-only transactions succeed.
        for ok_sql in [
            "SELECT id, name FROM pg_b118a WHERE id = 1",
            "BEGIN READ ONLY",
            "SELECT COUNT(*) FROM pg_b118a",
            "COMMIT",
        ] {
            write_frontend_frame(&mut ro_client, b'Q', cstring_body(ok_sql)).await;
            let frames = read_until_ready(&mut ro_client).await;
            assert!(
                !frames.iter().any(|(tag, _)| *tag == b'E'),
                "read-only PGWire session must allow `{ok_sql}`: {frames:?}"
            );
        }

        // Extended query SELECT succeeds.
        write_frontend_frame(
            &mut ro_client,
            b'P',
            parse_body("ro_sel", "SELECT name FROM pg_b118a WHERE id = $1", &[23]),
        )
        .await;
        write_frontend_frame(
            &mut ro_client,
            b'B',
            bind_body("", "ro_sel", &[], &[Some(b"1")], &[]),
        )
        .await;
        write_frontend_frame(&mut ro_client, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut ro_client, b'S', Vec::new()).await;
        let ext_sel_frames = read_until_ready(&mut ro_client).await;
        assert!(
            ext_sel_frames.iter().any(|(tag, _)| *tag == b'D'),
            "extended query SELECT must succeed on read-only PGWire session"
        );
        assert!(!ext_sel_frames.iter().any(|(tag, _)| *tag == b'E'));

        // All writes, DDL, FOR UPDATE, COPY FROM, and read-write escalations
        // fail closed with SQLSTATE 25006.
        for blocked_sql in [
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
            write_frontend_frame(&mut ro_client, b'Q', cstring_body(blocked_sql)).await;
            let frames = read_until_ready(&mut ro_client).await;
            let err_body = frames
                .iter()
                .find(|(tag, _)| *tag == b'E')
                .map(|(_, body)| body.as_slice())
                .unwrap_or_else(|| panic!("expected ErrorResponse for `{blocked_sql}`"));
            assert_eq!(
                error_response_field(err_body, b'C'),
                Some("25006"),
                "expected SQLSTATE 25006 for `{blocked_sql}`, got {:?}",
                String::from_utf8_lossy(err_body)
            );
        }

        // RESET default_transaction_read_only preserves the startup "on" value
        // and keeps writes rejected with SQLSTATE 25006.
        write_frontend_frame(
            &mut ro_client,
            b'Q',
            cstring_body("RESET default_transaction_read_only"),
        )
        .await;
        let reset_frames = read_until_ready(&mut ro_client).await;
        assert!(reset_frames.iter().any(|(tag, body)| {
            *tag == b'S' && body.as_slice() == b"default_transaction_read_only\0on\0"
        }));
        write_frontend_frame(
            &mut ro_client,
            b'Q',
            cstring_body("INSERT INTO pg_b118a (id, name) VALUES (98, 'still-blocked')"),
        )
        .await;
        let after_reset = read_until_ready(&mut ro_client).await;
        let after_reset_err = after_reset
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .map(|(_, body)| body.as_slice())
            .expect("writes must stay blocked after RESET default_transaction_read_only");
        assert_eq!(error_response_field(after_reset_err, b'C'), Some("25006"));

        // Extended query INSERT fails with SQLSTATE 25006.
        write_frontend_frame(
            &mut ro_client,
            b'P',
            parse_body(
                "ro_ins",
                "INSERT INTO pg_b118a (id, name) VALUES ($1, $2)",
                &[23, 25],
            ),
        )
        .await;
        write_frontend_frame(
            &mut ro_client,
            b'B',
            bind_body("", "ro_ins", &[], &[Some(b"99"), Some(b"nope")], &[]),
        )
        .await;
        write_frontend_frame(&mut ro_client, b'E', execute_body("", 0)).await;
        write_frontend_frame(&mut ro_client, b'S', Vec::new()).await;
        let ext_ins_frames = read_until_ready(&mut ro_client).await;
        let ext_err = ext_ins_frames
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .map(|(_, body)| body.as_slice())
            .expect("extended query INSERT must fail on read-only session");
        assert_eq!(error_response_field(ext_err, b'C'), Some("25006"));

        // 2. Concurrent sibling read-write PGWire session writes cleanly and can
        //    toggle `SET default_transaction_read_only = on/off`.
        let (rw_server_io, mut rw_client) = tokio::io::duplex(64 * 1024);
        let rw_rt = Arc::clone(&runtime);
        let rw_server = tokio::spawn(handle_connection(
            rw_server_io,
            rw_rt,
            Arc::new(PgWireConfig::default()),
            None,
            Default::default(),
        ));
        write_startup(&mut rw_client).await;
        let rw_startup = read_until_ready(&mut rw_client).await;
        assert!(rw_startup.iter().any(|(tag, body)| {
            *tag == b'S' && body.as_slice() == b"default_transaction_read_only\0off\0"
        }));

        write_frontend_frame(
            &mut rw_client,
            b'Q',
            cstring_body("INSERT INTO pg_b118a (id, name) VALUES (2, 'rw-ok')"),
        )
        .await;
        let rw_ins_frames = read_until_ready(&mut rw_client).await;
        assert!(!rw_ins_frames.iter().any(|(tag, _)| *tag == b'E'));

        // Sibling RW session can opt into read-only and back out cleanly.
        write_frontend_frame(
            &mut rw_client,
            b'Q',
            cstring_body("SET default_transaction_read_only = on"),
        )
        .await;
        let set_on = read_until_ready(&mut rw_client).await;
        assert!(set_on.iter().any(|(tag, body)| {
            *tag == b'S' && body.as_slice() == b"default_transaction_read_only\0on\0"
        }));

        write_frontend_frame(
            &mut rw_client,
            b'Q',
            cstring_body("INSERT INTO pg_b118a (id, name) VALUES (3, 'temp-blocked')"),
        )
        .await;
        let temp_blocked = read_until_ready(&mut rw_client).await;
        let temp_err = temp_blocked
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .map(|(_, body)| body.as_slice())
            .expect("SET default_transaction_read_only=on must block writes");
        assert_eq!(error_response_field(temp_err, b'C'), Some("25006"));

        write_frontend_frame(
            &mut rw_client,
            b'Q',
            cstring_body("SET default_transaction_read_only = off"),
        )
        .await;
        let set_off = read_until_ready(&mut rw_client).await;
        assert!(set_off.iter().any(|(tag, body)| {
            *tag == b'S' && body.as_slice() == b"default_transaction_read_only\0off\0"
        }));

        write_frontend_frame(
            &mut rw_client,
            b'Q',
            cstring_body("INSERT INTO pg_b118a (id, name) VALUES (3, 'rw-restored')"),
        )
        .await;
        let restored = read_until_ready(&mut rw_client).await;
        assert!(!restored.iter().any(|(tag, _)| *tag == b'E'));

        // Verify final row count is exactly 3 (seed + 2 RW sibling inserts).
        let count = runtime
            .execute_query("SELECT COUNT(*) AS n FROM pg_b118a")
            .expect("count");
        assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(3)));

        write_frontend_frame(&mut ro_client, b'X', Vec::new()).await;
        write_frontend_frame(&mut rw_client, b'X', Vec::new()).await;
        ro_server.await.unwrap().unwrap();
        rw_server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn b126_pgwire_read_only_replication_slots_reject_create_and_drop() {
        use crate::auth::policies::Policy;
        use crate::auth::store::PrincipalRef;
        use crate::replication::ReplicationConfig;

        async fn connect(
            runtime: &Arc<RedDBRuntime>,
            read_only: bool,
        ) -> (
            tokio::io::DuplexStream,
            tokio::task::JoinHandle<Result<(), PgWireError>>,
        ) {
            let (server_io, mut client) = tokio::io::duplex(64 * 1024);
            let server = tokio::spawn(handle_connection(
                server_io,
                Arc::clone(runtime),
                Arc::new(PgWireConfig::default()),
                None,
                Default::default(),
            ));
            let mut params = vec![("user", "slot_admin"), ("replication", "database")];
            if read_only {
                params.push(("default_transaction_read_only", "on"));
            }
            write_startup_params(&mut client, &params).await;
            let (tag, body) = read_backend_frame(&mut client).await;
            assert_eq!(tag, b'R', "password challenge expected: {body:?}");
            assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 3);
            write_frontend_frame(&mut client, b'p', cstring_body("secret")).await;
            let startup = read_until_ready(&mut client).await;
            assert!(
                !startup.iter().any(|(tag, _)| *tag == b'E'),
                "replication startup failed: {startup:?}"
            );
            if read_only {
                assert!(startup.iter().any(|(tag, body)| {
                    *tag == b'S' && body.as_slice() == b"default_transaction_read_only\0on\0"
                }));
            }
            (client, server)
        }

        async fn query(client: &mut tokio::io::DuplexStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
            write_frontend_frame(client, b'Q', cstring_body(sql)).await;
            read_until_ready(client).await
        }

        let directory = tempfile::tempdir().expect("primary directory");
        let runtime = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(directory.path().join("primary.rdb"))
                    .with_replication(ReplicationConfig::primary()),
            )
            .expect("persistent primary"),
        );
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("slot_admin", "secret", Role::Admin)
            .expect("create user");
        auth.put_policy(
            Policy::from_json_str(
                r#"{"id":"b126_replication","version":1,"statements":[{"effect":"allow","actions":["cluster:replication:stream"],"resources":["cluster:replication"]}]}"#,
            )
            .expect("parse replication policy"),
        )
        .expect("put policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("slot_admin")),
            "b126_replication",
        )
        .expect("attach policy");
        runtime.set_auth_store(auth);

        let (mut rw, rw_server) = connect(&runtime, false).await;
        let create_existing = query(
            &mut rw,
            "CREATE_REPLICATION_SLOT b126_existing LOGICAL pgoutput NOEXPORT_SNAPSHOT",
        )
        .await;
        assert!(
            create_existing.iter().any(|(tag, _)| *tag == b'C'),
            "read-write slot create must succeed: {create_existing:?}"
        );

        let (mut ro, ro_server) = connect(&runtime, true).await;
        let identify = query(&mut ro, "IDENTIFY_SYSTEM").await;
        assert!(identify.iter().any(|(tag, _)| *tag == b'D'));
        let create = query(
            &mut ro,
            "CREATE_REPLICATION_SLOT b126_new LOGICAL pgoutput NOEXPORT_SNAPSHOT",
        )
        .await;
        let drop = query(&mut ro, "DROP_REPLICATION_SLOT b126_existing").await;
        let observed: Vec<Option<String>> = [&create, &drop]
            .iter()
            .map(|frames| {
                frames
                    .iter()
                    .find(|(tag, _)| *tag == b'E')
                    .and_then(|(_, body)| error_response_field(body, b'C'))
                    .map(str::to_owned)
            })
            .collect();
        let create_after = query(
            &mut rw,
            "CREATE_REPLICATION_SLOT b126_new LOGICAL pgoutput NOEXPORT_SNAPSHOT",
        )
        .await;
        assert!(
            create_after.iter().any(|(tag, _)| *tag == b'C'),
            "read-only CREATE must leave the slot absent: {create_after:?}"
        );
        let drop_after = query(&mut rw, "DROP_REPLICATION_SLOT b126_existing").await;
        let create_txn = query(
            &mut rw,
            "CREATE_REPLICATION_SLOT b126_txn LOGICAL pgoutput NOEXPORT_SNAPSHOT",
        )
        .await;
        assert!(create_txn.iter().any(|(tag, _)| *tag == b'C'));
        let begin_read_only =
            query(&mut rw, "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ").await;
        assert!(
            begin_read_only.iter().any(|(tag, _)| *tag == b'C'),
            "begin read-only synchronization transaction: {begin_read_only:?}"
        );
        let drop_in_txn = query(&mut rw, "DROP_REPLICATION_SLOT b126_txn").await;
        let txn_drop_code = drop_in_txn
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .and_then(|(_, body)| error_response_field(body, b'C'));
        let rollback = query(&mut rw, "ROLLBACK").await;
        assert!(rollback.iter().any(|(tag, _)| *tag == b'C'));
        let drop_txn_after = query(&mut rw, "DROP_REPLICATION_SLOT b126_txn").await;
        let create_regular = query(
            &mut rw,
            "CREATE_REPLICATION_SLOT b126_regular LOGICAL pgoutput NOEXPORT_SNAPSHOT",
        )
        .await;
        assert!(create_regular.iter().any(|(tag, _)| *tag == b'C'));
        let begin_regular = query(&mut rw, "BEGIN READ ONLY").await;
        assert!(begin_regular.iter().any(|(tag, _)| *tag == b'C'));
        let drop_regular = query(&mut rw, "DROP_REPLICATION_SLOT b126_regular").await;
        let regular_drop_code = drop_regular
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .and_then(|(_, body)| error_response_field(body, b'C'));
        let rollback_regular = query(&mut rw, "ROLLBACK").await;
        assert!(rollback_regular.iter().any(|(tag, _)| *tag == b'C'));
        let drop_regular_after = query(&mut rw, "DROP_REPLICATION_SLOT b126_regular").await;
        assert_eq!(
            txn_drop_code,
            Some("25006"),
            "read-only synchronization transaction must reject slot DROP: drop={drop_in_txn:?}, rw_drop_after={drop_txn_after:?}"
        );
        assert_eq!(
            observed,
            vec![Some("25006".to_string()), Some("25006".to_string())],
            "read-only replication slot CREATE and DROP must both fail; rw_drop_after={drop_after:?}"
        );
        assert_eq!(
            regular_drop_code,
            Some("25006"),
            "ordinary read-only transaction must reject slot DROP: {drop_regular:?}"
        );
        assert!(
            drop_after.iter().any(|(tag, _)| *tag == b'C'),
            "read-only DROP must leave the slot present: {drop_after:?}"
        );
        assert!(
            drop_txn_after.iter().any(|(tag, _)| *tag == b'C'),
            "read-only transaction DROP must leave the slot present: {drop_txn_after:?}"
        );
        assert!(
            drop_regular_after.iter().any(|(tag, _)| *tag == b'C'),
            "ordinary read-only transaction DROP must leave the slot present: {drop_regular_after:?}"
        );

        write_frontend_frame(&mut ro, b'X', Vec::new()).await;
        write_frontend_frame(&mut rw, b'X', Vec::new()).await;
        ro_server.await.expect("ro join").expect("ro close");
        rw_server.await.expect("rw join").expect("rw close");
    }
}
