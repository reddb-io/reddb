use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use crate::server_ports::RedDBRuntimeServerExt;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::application::{
    bulk_graph, OperationContext, OperationContextFactory, OperationContextInput,
};
use crate::auth::browser_token::{BrowserTokenError, TokenType, VerifiedBrowserCredential};
use crate::auth::store::AuthStore;
use crate::auth::Role;
use crate::runtime::execution_context as exec_ctx;
use crate::runtime::execution_watchdog::FastWatchdogSlot;
use crate::runtime::query_budget::RequestCancellation;
use crate::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use crate::runtime::RedDBRuntime;
use crate::serde_json::{self, Value as JsonValue};
use crate::server::route_catalog::{
    CommandAuthorizationError, CommandAuthorizer, CommandPolicyEngine, CommandSpec,
};
use crate::telemetry::span::{ConnectionLog, ConnectionLogGuard};
use crate::transport::execution_admission::{
    ExecutionAdmissionError, ExecutionPermit, PreAuthPermit, TransactionPermit,
};
use crate::utils::contains_ascii_ci;
use crate::wire::adaptive_buf::{AdaptiveWireSendBuf, ZERO_COPY_BYPASS_THRESHOLD};
use crate::wire::listener;
use reddb_wire::query_with_params::{
    decode_query_with_params_request, ParamValue as RedWireParamValue, FEATURE_BINARY_RESULTS,
    FEATURE_PARAMS,
};
use reddb_wire::redwire::handshake::{
    build_auth_fail_payload, build_auth_ok_frame_from_payload, build_hello_ack_frame,
    expect_auth_response_payload, parse_auth_response_bearer_token, parse_auth_response_oauth_jwt,
    Hello,
};
use reddb_wire::redwire::operations::{
    decode_delete_payload, decode_get_payload, decode_insert_dispatch_payload,
    encode_bulk_ok_payload_from_json_id_literals, encode_delete_ok_payload,
    encode_get_result_payload,
};
use reddb_wire::redwire::scram::{ScramServerHandshake, ScramServerInput, ScramServerOutput};
use reddb_wire::redwire::{
    build_dispatch_reply_frame, build_error_frame_lossy, build_reply_frame,
    choose_hello_minor_version, decode_typed_insert, encode_frame, read_frame_async,
    rewrap_length_prefixed_handler_response, Frame, MessageDirection, MessageKind,
    FEATURE_DURABLE_STREAM, FEATURE_QUEUE_STREAM, FEATURE_READ_ONLY, FEATURE_TYPED_MUTATIONS,
    REDWIRE_MAGIC,
};

use super::auth::{build_auth_ok, pick_auth_method, validate_auth_response, AuthOutcome};
use super::output_stream::FrameTx;
use super::validate_minor_version;

enum QueryResponse {
    Frame(Frame),
    Legacy(listener::LegacyQueryResponse, u64),
}

struct AuthedSession {
    username: String,
    authenticated: bool,
    role: Role,
    tenant: Option<String>,
    session_id: String,
    browser_login: Option<Arc<VerifiedBrowserCredential>>,
    read_only: bool,
    lease: Option<crate::auth::store::ConnectionLease>,
    log: Arc<ConnectionLog>,
}

impl AuthedSession {
    fn queue_caller(&self) -> crate::runtime::QueueCaller {
        let logged_in = self.authenticated;
        crate::runtime::QueueCaller {
            auth_identity: logged_in.then(|| (self.username.clone(), self.role)),
            auth_principal: logged_in
                .then(|| crate::auth::UserId::from_parts(self.tenant.as_deref(), &self.username)),
            tenant: self.tenant.clone(),
            account: self.lease.as_ref().map(|lease| lease.account()),
            browser_login: self
                .browser_login
                .clone()
                .map(|c| c as Arc<dyn std::any::Any + Send + Sync>),
        }
    }
}

fn redwire_frame_rejected_in_read_only(frame: &Frame) -> Option<&'static str> {
    let is_write = match frame.kind {
        MessageKind::TypedInsert
        | MessageKind::BulkInsert
        | MessageKind::BulkInsertBinary
        | MessageKind::BulkInsertPrevalidated
        | MessageKind::BulkStreamStart
        | MessageKind::BulkStreamRows
        | MessageKind::BulkStreamCommit
        | MessageKind::Delete
        | MessageKind::QueuePush
        | MessageKind::QueueAck
        | MessageKind::QueueWaitOpen
        | MessageKind::QueueSubscribe
        | MessageKind::StreamAppend
        | MessageKind::StreamCommitOffset
        | MessageKind::StreamChunk => true,
        MessageKind::StreamFetch => super::stream_binary::stream_fetch_is_mutating(&frame.payload),
        MessageKind::StreamSubscribe => {
            super::stream_binary::stream_subscribe_is_mutating(&frame.payload)
        }
        MessageKind::OpenStream => super::input_stream::open_stream_is_input(&frame.payload),
        _ => false,
    };
    is_write
        .then_some("read-only violation: session is in read-only mode; write operation rejected")
}

fn require_live_browser_login(
    runtime: &RedDBRuntime,
    login: &VerifiedBrowserCredential,
) -> Result<(), BrowserTokenError> {
    runtime
        .browser_token_authority()
        .ok_or(BrowserTokenError::Unavailable)?
        .require_live(login, crate::auth::now_ms())
}

fn acquire_local_connection_lease(
    auth_store: Option<&Arc<AuthStore>>,
    tenant: Option<&str>,
    username: &str,
) -> Result<Option<crate::auth::store::ConnectionLease>, String> {
    crate::bail_if!(username.is_empty(), "authentication refused".to_string());
    let Some(store) = auth_store else {
        return Ok(None);
    };
    let principal = crate::auth::UserId::from_parts(tenant, username);
    if store.get_user(tenant, username).is_none() {
        return Ok(None);
    }
    store
        .acquire_connection_lease(&principal)
        .map(Some)
        .map_err(|_| "authentication refused".to_string())
}

pub(crate) trait RedWireAsyncStream:
    AsyncRead + AsyncWrite + Unpin + Send + 'static
{
}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> RedWireAsyncStream for T {}

pub(crate) enum RedWireStream {
    Tcp(tokio::net::TcpStream),
    Tls(Box<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>),
    Duplex(tokio::io::DuplexStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
    Boxed(Box<dyn RedWireAsyncStream>),
}

impl From<tokio::net::TcpStream> for RedWireStream {
    fn from(stream: tokio::net::TcpStream) -> Self {
        Self::Tcp(stream)
    }
}

impl From<tokio::io::DuplexStream> for RedWireStream {
    fn from(stream: tokio::io::DuplexStream) -> Self {
        Self::Duplex(stream)
    }
}

impl AsyncRead for RedWireStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match &mut *self {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => std::pin::Pin::new(stream.as_mut()).poll_read(cx, buf),
            Self::Duplex(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
            #[cfg(unix)]
            Self::Unix(stream) => std::pin::Pin::new(stream).poll_read(cx, buf),
            Self::Boxed(stream) => std::pin::Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for RedWireStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        match &mut *self {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => std::pin::Pin::new(stream.as_mut()).poll_write(cx, buf),
            Self::Duplex(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
            #[cfg(unix)]
            Self::Unix(stream) => std::pin::Pin::new(stream).poll_write(cx, buf),
            Self::Boxed(stream) => std::pin::Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match &mut *self {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => std::pin::Pin::new(stream.as_mut()).poll_flush(cx),
            Self::Duplex(stream) => std::pin::Pin::new(stream).poll_flush(cx),
            #[cfg(unix)]
            Self::Unix(stream) => std::pin::Pin::new(stream).poll_flush(cx),
            Self::Boxed(stream) => std::pin::Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match &mut *self {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => std::pin::Pin::new(stream.as_mut()).poll_shutdown(cx),
            Self::Duplex(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
            #[cfg(unix)]
            Self::Unix(stream) => std::pin::Pin::new(stream).poll_shutdown(cx),
            Self::Boxed(stream) => std::pin::Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
        match &mut *self {
            Self::Tcp(stream) => std::pin::Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::Tls(stream) => std::pin::Pin::new(stream.as_mut()).poll_write_vectored(cx, bufs),
            Self::Duplex(stream) => std::pin::Pin::new(stream).poll_write_vectored(cx, bufs),
            #[cfg(unix)]
            Self::Unix(stream) => std::pin::Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::Boxed(stream) => {
                std::pin::Pin::new(stream.as_mut()).poll_write_vectored(cx, bufs)
            }
        }
    }
    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(stream) => stream.is_write_vectored(),
            Self::Tls(stream) => stream.is_write_vectored(),
            Self::Duplex(stream) => stream.is_write_vectored(),
            #[cfg(unix)]
            Self::Unix(stream) => stream.is_write_vectored(),
            Self::Boxed(stream) => stream.is_write_vectored(),
        }
    }
}

async fn write_frame_reply(
    stream: &mut RedWireStream,
    correlation_id: u64,
    kind: MessageKind,
    payload: Vec<u8>,
) -> io::Result<()> {
    let encoded = encode_frame(&reply_frame_or_io_error(correlation_id, kind, payload)?);
    stream.write_all(&encoded).await
}

async fn send_auth_refusal(
    stream: &mut RedWireStream,
    correlation_id: u64,
    reason: &str,
) -> io::Result<()> {
    write_frame_reply(
        stream,
        correlation_id,
        MessageKind::AuthFail,
        build_auth_fail_payload(reason),
    )
    .await
}

async fn fail_handshake(
    stream: &mut RedWireStream,
    correlation_id: u64,
    reason: &str,
) -> io::Result<Option<AuthedSession>> {
    let encoded = encode_frame(&reply_frame_or_io_error(
        correlation_id,
        MessageKind::AuthFail,
        build_auth_fail_payload(reason),
    )?);
    let _ = stream.write_all(&encoded).await;
    Ok(None)
}

struct RedWireAuthenticatedSessionPolicy;

impl CommandPolicyEngine for RedWireAuthenticatedSessionPolicy {
    fn allows(&self, _ctx: &OperationContext, _command: &CommandSpec) -> bool {
        true
    }
}

fn redwire_operation_context(
    session: &AuthedSession,
    connection_id: u64,
    correlation_id: u64,
) -> OperationContext {
    OperationContextFactory::build(OperationContextInput {
        request_id: Some(format!("redwire-{}-{correlation_id}", session.session_id)),
        connection_id: Some(connection_id),
        principal: session.authenticated.then(|| session.username.clone()),
        tenant: session.tenant.clone(),
        log: Some(Arc::clone(&session.log)),
        ..OperationContextInput::default()
    })
}

fn authorize_redwire_frame<P: CommandPolicyEngine + ?Sized>(
    ctx: &OperationContext,
    kind: MessageKind,
    policy: &P,
) -> Result<(), CommandAuthorizationError> {
    let Some(command_id) = redwire_command_id(kind) else {
        return Ok(());
    };
    CommandAuthorizer::new(crate::server::discovered_route_catalog(), policy)
        .authorize(ctx, command_id)
}

const REDWIRE_AUTH_COMMANDS: [&str; 11] = [
    "auth.login",
    "health.live",
    "client.topology",
    "query.execute",
    "collections.rows.create",
    "collections.batch.insert",
    "collections.entities.get",
    "collections.entities.delete",
    "streams.query.output",
    "streams.input",
    "streams.query.cancel",
];

#[derive(Clone, Copy)]
struct RedWireAuthorizedMask(u16);

impl RedWireAuthorizedMask {
    fn command_bit(command_id: &str) -> Option<u16> {
        REDWIRE_AUTH_COMMANDS
            .iter()
            .position(|&c| c == command_id)
            .map(|idx| 1u16 << idx)
    }
    fn precompute<P: CommandPolicyEngine + ?Sized>(ctx: &OperationContext, policy: &P) -> Self {
        let authorizer = CommandAuthorizer::new(crate::server::discovered_route_catalog(), policy);
        let mut mask = 0u16;
        for (idx, command_id) in REDWIRE_AUTH_COMMANDS.iter().enumerate() {
            if authorizer.authorize(ctx, command_id).is_ok() {
                mask |= 1u16 << idx;
            }
        }
        Self(mask)
    }
    #[inline]
    fn allows(self, kind: MessageKind) -> bool {
        let Some(command_id) = redwire_command_id(kind) else {
            return true;
        };
        Self::command_bit(command_id).is_some_and(|bit| (self.0 & bit) != 0)
    }
}

pub(crate) const fn redwire_command_id(kind: MessageKind) -> Option<&'static str> {
    match kind {
        MessageKind::Hello
        | MessageKind::HelloAck
        | MessageKind::AuthRequest
        | MessageKind::AuthResponse
        | MessageKind::AuthOk
        | MessageKind::AuthFail => Some("auth.login"),
        MessageKind::Bye | MessageKind::Ping | MessageKind::Pong => Some("health.live"),
        MessageKind::Topology => Some("client.topology"),
        MessageKind::Query
        | MessageKind::Result
        | MessageKind::Error
        | MessageKind::QueryBinary
        | MessageKind::Prepare
        | MessageKind::PreparedOk
        | MessageKind::ExecutePrepared
        | MessageKind::QueryWithParams
        | MessageKind::QueueWaitOpen
        | MessageKind::QueueSubscribe
        | MessageKind::QueueAck
        | MessageKind::QueuePush
        | MessageKind::QueueEventPush
        | MessageKind::QueueWaitTimeout
        | MessageKind::StreamAppend
        | MessageKind::StreamFetch
        | MessageKind::StreamCommitOffset
        | MessageKind::StreamSubscribe
        | MessageKind::StreamEventPush
        | MessageKind::MovedRedirect
        | MessageKind::Compress => Some("query.execute"),
        MessageKind::TypedInsert => Some("collections.rows.create"),
        MessageKind::BulkInsert
        | MessageKind::BulkOk
        | MessageKind::BulkInsertBinary
        | MessageKind::BulkInsertPrevalidated
        | MessageKind::BulkStreamStart
        | MessageKind::BulkStreamRows
        | MessageKind::BulkStreamCommit
        | MessageKind::BulkStreamAck => Some("collections.batch.insert"),
        MessageKind::Get => Some("collections.entities.get"),
        MessageKind::Delete | MessageKind::DeleteOk => Some("collections.entities.delete"),
        MessageKind::OpenStream
        | MessageKind::OpenAck
        | MessageKind::RowDescription
        | MessageKind::StreamEnd => Some("streams.query.output"),
        MessageKind::StreamChunk => Some("streams.input"),
        MessageKind::Cancel | MessageKind::StreamCancel | MessageKind::StreamError => {
            Some("streams.query.cancel")
        }
        MessageKind::SetSession
        | MessageKind::Notice
        | MessageKind::VectorSearch
        | MessageKind::GraphTraverse => None,
    }
}

struct RedWireExecutionContextGuard {
    previous_connection_id: u64,
    previous_tenant: Option<String>,
    previous_identity: Option<(String, Role)>,
    previous_principal: Option<crate::auth::UserId>,
    previous_read_only: bool,
    _log: ConnectionLogGuard,
}

impl RedWireExecutionContextGuard {
    fn install(ctx: &OperationContext, role: Role, read_only: bool) -> Self {
        let previous_connection_id = exec_ctx::current_connection_id();
        if let Some(connection_id) = ctx.connection_id {
            exec_ctx::set_current_connection_id(connection_id);
        }
        let previous_tenant = exec_ctx::current_tenant();
        let previous_identity = exec_ctx::current_auth_identity();
        let previous_principal = exec_ctx::current_auth_principal();
        let previous_read_only = exec_ctx::set_session_read_only(read_only);
        match &ctx.tenant {
            Some(tenant) => exec_ctx::set_current_tenant(tenant.clone()),
            None => exec_ctx::clear_current_tenant(),
        }
        if ctx.authenticated {
            exec_ctx::set_current_auth_principal(
                crate::auth::UserId::from_parts(ctx.tenant.as_deref(), &ctx.audit_principal),
                role,
            );
        } else {
            exec_ctx::clear_current_auth_identity();
        }
        Self {
            previous_connection_id,
            previous_tenant,
            previous_identity,
            previous_principal,
            previous_read_only,
            _log: ConnectionLog::enter(ctx.log.clone()),
        }
    }
}

impl Drop for RedWireExecutionContextGuard {
    fn drop(&mut self) {
        exec_ctx::set_session_read_only(self.previous_read_only);
        exec_ctx::set_current_connection_id(self.previous_connection_id);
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

pub(super) fn execute_with_redwire_context<T>(
    ctx: &OperationContext,
    role: Role,
    execute: impl FnOnce() -> T,
) -> T {
    execute_with_redwire_session_context(ctx, role, false, execute)
}

fn execute_with_redwire_session_context<T>(
    ctx: &OperationContext,
    role: Role,
    read_only: bool,
    execute: impl FnOnce() -> T,
) -> T {
    let _guard = RedWireExecutionContextGuard::install(ctx, role, read_only);
    execute()
}

#[derive(Debug)]
pub(super) enum RedWireExecutionError {
    QueueFull,
    QueueTimeout,
    TransactionQueueFull,
    Closed,
    Task(tokio::task::JoinError),
}

impl RedWireExecutionError {
    pub(super) fn code(&self) -> &'static str {
        match self {
            Self::QueueFull => "execution_queue_full",
            Self::QueueTimeout => "execution_queue_timeout",
            Self::TransactionQueueFull => "transaction_queue_full",
            Self::Closed => "execution_admission_closed",
            Self::Task(_) => "execution_task_failed",
        }
    }
    pub(super) fn client_message(&self) -> String {
        match self {
            Self::QueueFull => {
                "execution_queue_full: engine execution queue is full; retryable=true".into()
            }
            Self::QueueTimeout => {
                "execution_queue_timeout: deadline expired while waiting to execute; retryable=true"
                    .into()
            }
            Self::TransactionQueueFull => {
                "transaction_queue_full: transaction admission queue is full; retryable=true".into()
            }
            Self::Closed => {
                "execution_admission_closed: engine execution admission is unavailable".into()
            }
            Self::Task(error) => format!("engine execution task failed: {error}"),
        }
    }
}

fn run_redwire_blocking<T>(execute: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(execute),
        _ => execute(),
    }
}

#[cfg(test)]
static REDWIRE_TEST_BLOCKING_GATE_CORRELATION: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
static REDWIRE_TEST_BLOCKING_GATE_ENTERED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
fn redwire_test_blocking_gate(correlation_id: u64) {
    use std::sync::atomic::Ordering;
    if REDWIRE_TEST_BLOCKING_GATE_CORRELATION.load(Ordering::Acquire) != correlation_id {
        return;
    }
    REDWIRE_TEST_BLOCKING_GATE_ENTERED.store(correlation_id, Ordering::Release);
    while REDWIRE_TEST_BLOCKING_GATE_CORRELATION.load(Ordering::Acquire) == correlation_id
        && crate::runtime::query_budget::charge(0).is_ok()
    {
        std::thread::yield_now();
    }
}

pub(super) async fn redwire_spawn_blocking<F, R>(
    runtime: &RedDBRuntime,
    execute: F,
) -> Result<R, RedWireExecutionError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    redwire_spawn_blocking_classified(runtime, false, execute).await
}

async fn redwire_spawn_blocking_classified<F, R>(
    runtime: &RedDBRuntime,
    latency_sensitive: bool,
    execute: F,
) -> Result<R, RedWireExecutionError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let permit = redwire_execution_permit(runtime, latency_sensitive).await?;
    redwire_spawn_blocking_with_ticket(runtime, permit, None, execute).await
}

async fn redwire_spawn_blocking_with_ticket<F, R>(
    runtime: &RedDBRuntime,
    permit: ExecutionPermit,
    cancellation: Option<RequestCancellation>,
    execute: F,
) -> Result<R, RedWireExecutionError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let ticket = runtime.execution_watchdog().start();
    let marker = tokio::spawn(crate::runtime::execution_watchdog::enforce_deadline(
        Arc::clone(&ticket),
        runtime.execution_queue_timeout(),
    ));
    let result = redwire_spawn_blocking_with_permit_cancellation(
        permit,
        cancellation,
        Some(ticket),
        execute,
    )
    .await;
    marker.abort();
    result
}

async fn redwire_pre_auth_permit(
    runtime: &RedDBRuntime,
) -> Result<Option<PreAuthPermit>, &'static str> {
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

async fn redwire_transaction_permit(
    runtime: &RedDBRuntime,
) -> Result<Option<TransactionPermit>, RedWireExecutionError> {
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
            Err(RedWireExecutionError::TransactionQueueFull)
        }
        Ok(Err(ExecutionAdmissionError::Closed)) => Err(RedWireExecutionError::Closed),
        Err(_) => {
            gate.record_timeout_rejection();
            Err(RedWireExecutionError::TransactionQueueFull)
        }
    }
}

fn redwire_frame_counts(frame: &Frame) -> bool {
    match frame.kind {
        MessageKind::Query => !std::str::from_utf8(&frame.payload)
            .is_ok_and(crate::runtime::quota_bucket::ends_transaction),
        MessageKind::QueryWithParams
        | MessageKind::QueryBinary
        | MessageKind::ExecutePrepared
        | MessageKind::BulkInsert
        | MessageKind::BulkInsertBinary
        | MessageKind::BulkInsertPrevalidated
        | MessageKind::BulkStreamStart
        | MessageKind::TypedInsert
        | MessageKind::Get
        | MessageKind::Delete
        | MessageKind::VectorSearch
        | MessageKind::GraphTraverse
        | MessageKind::OpenStream
        | MessageKind::QueueWaitOpen
        | MessageKind::QueueSubscribe
        | MessageKind::QueuePush
        | MessageKind::QueueAck
        | MessageKind::StreamAppend
        | MessageKind::StreamFetch
        | MessageKind::StreamCommitOffset
        | MessageKind::StreamSubscribe => true,
        _ => false,
    }
}

fn redwire_frame_uses_transaction_gate(kind: MessageKind) -> bool {
    matches!(
        kind,
        MessageKind::Query
            | MessageKind::QueryWithParams
            | MessageKind::QueryBinary
            | MessageKind::ExecutePrepared
            | MessageKind::BulkInsert
            | MessageKind::TypedInsert
            | MessageKind::QueuePush
            | MessageKind::QueueAck
            | MessageKind::StreamAppend
            | MessageKind::StreamCommitOffset
            | MessageKind::BulkInsertBinary
            | MessageKind::BulkInsertPrevalidated
            | MessageKind::BulkStreamRows
            | MessageKind::BulkStreamCommit
            | MessageKind::Get
            | MessageKind::Delete
    )
}

fn sync_redwire_txn_permit(
    runtime: &RedDBRuntime,
    connection_id: u64,
    active_txn_permit: &mut Option<TransactionPermit>,
    stmt_txn_permit: Option<TransactionPermit>,
) {
    if runtime.connection_in_transaction(connection_id) {
        if active_txn_permit.is_none() {
            *active_txn_permit = stmt_txn_permit;
        }
    } else {
        *active_txn_permit = None;
        drop(stmt_txn_permit);
    }
}

async fn redwire_execution_permit(
    runtime: &RedDBRuntime,
    latency_sensitive: bool,
) -> Result<ExecutionPermit, RedWireExecutionError> {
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
        Ok(Err(ExecutionAdmissionError::QueueFull)) => Err(RedWireExecutionError::QueueFull),
        Ok(Err(ExecutionAdmissionError::Closed)) => Err(RedWireExecutionError::Closed),
        Err(_) => Err(RedWireExecutionError::QueueTimeout),
    }
}

#[inline]
fn is_sql_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

#[inline]
fn trim_ascii_ws_start(raw: &[u8]) -> &[u8] {
    let start = raw
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(raw.len());
    &raw[start..]
}

#[inline]
fn u32_le_prefix(payload: &[u8]) -> Option<u32> {
    payload.get(..4)?.try_into().ok().map(u32::from_le_bytes)
}

#[inline]
fn qwp_sql_bytes(payload: &[u8]) -> Option<&[u8]> {
    let sql_len = u32_le_prefix(payload)? as usize;
    payload.get(4..4usize.saturating_add(sql_len))
}

fn contains_keyword_ci(haystack: &[u8], keyword_upper: &[u8]) -> bool {
    if keyword_upper.is_empty() || haystack.len() < keyword_upper.len() {
        return false;
    }
    let klen = keyword_upper.len();
    let first = keyword_upper[0];
    memchr::memchr2_iter(
        first,
        first.to_ascii_lowercase(),
        &haystack[..=haystack.len() - klen],
    )
    .any(|i| {
        !(i > 0 && is_sql_ident_byte(haystack[i - 1]))
            && !(i + klen < haystack.len() && is_sql_ident_byte(haystack[i + klen]))
            && haystack[i..i + klen].eq_ignore_ascii_case(keyword_upper)
    })
}

fn contains_fn_call_ci(haystack: &[u8], fn_name_upper: &[u8]) -> bool {
    if fn_name_upper.is_empty() || haystack.len() <= fn_name_upper.len() {
        return false;
    }
    let flen = fn_name_upper.len();
    let first = fn_name_upper[0];
    memchr::memchr2_iter(
        first,
        first.to_ascii_lowercase(),
        &haystack[..haystack.len() - flen],
    )
    .any(|i| {
        if (i > 0 && is_sql_ident_byte(haystack[i - 1]))
            || !haystack[i..i + flen].eq_ignore_ascii_case(fn_name_upper)
        {
            return false;
        }
        trim_ascii_ws_start(&haystack[i + flen..]).first() == Some(&b'(')
    })
}

fn starts_with_keyword_ci(bytes: &[u8], keyword_upper: &[u8]) -> bool {
    bytes.len() >= keyword_upper.len()
        && bytes[..keyword_upper.len()].eq_ignore_ascii_case(keyword_upper)
        && bytes
            .get(keyword_upper.len())
            .is_none_or(|next| !is_sql_ident_byte(*next))
}

fn redwire_sql_is_latency_sensitive(raw: &[u8]) -> bool {
    const OLTP: &[u8] = b"INSERT UPDATE DELETE UPSERT MERGE PUT SET BEGIN COMMIT ROLLBACK SAVEPOINT RELEASE KV QUEUE GET PING";
    const ANALYTICS_KW: &[u8] = b"JOIN GROUP ORDER HAVING UNION DISTINCT OVER FOR";
    const ANALYTICS_FN: &[u8] = b"COUNT SUM AVG MIN MAX STDDEV PERCENTILE_CONT PERCENTILE_DISC ARRAY_AGG STRING_AGG GROUP_CONCAT";
    let bytes = trim_ascii_ws_start(raw);
    if bytes.is_empty() {
        return false;
    }
    if OLTP
        .split(|&b| b == b' ')
        .any(|kw| starts_with_keyword_ci(bytes, kw))
    {
        return true;
    }
    if !starts_with_keyword_ci(bytes, b"SELECT") {
        return false;
    }
    if !contains_keyword_ci(bytes, b"FROM") {
        return true;
    }
    if bytes.len() > 512
        || !contains_keyword_ci(bytes, b"WHERE")
        || !(bytes.contains(&b'=') || contains_keyword_ci(bytes, b"IN"))
    {
        return false;
    }
    !ANALYTICS_KW
        .split(|&b| b == b' ')
        .any(|kw| contains_keyword_ci(bytes, kw))
        && !ANALYTICS_FN
            .split(|&b| b == b' ')
            .any(|f| contains_fn_call_ci(bytes, f))
        && !contains_ascii_ci(bytes, b"(SELECT")
}

fn redwire_frame_is_latency_sensitive(
    frame: &Frame,
    prepared_latency: &HashMap<u32, bool>,
) -> bool {
    match frame.kind {
        MessageKind::Query | MessageKind::QueryBinary => {
            redwire_sql_is_latency_sensitive(&frame.payload)
        }
        MessageKind::QueryWithParams => {
            qwp_sql_bytes(&frame.payload).is_some_and(redwire_sql_is_latency_sensitive)
        }
        MessageKind::ExecutePrepared => u32_le_prefix(&frame.payload)
            .and_then(|id| prepared_latency.get(&id).copied())
            .unwrap_or(false),
        MessageKind::TypedInsert
        | MessageKind::QueuePush
        | MessageKind::QueueAck
        | MessageKind::StreamAppend
        | MessageKind::StreamCommitOffset
        | MessageKind::Get
        | MessageKind::Delete => true,
        _ => false,
    }
}

fn record_prepared_latency_from_reply(
    prepare_sql: &[u8],
    reply: &Frame,
    prepared_latency: &mut HashMap<u32, bool>,
) {
    if reply.kind == MessageKind::PreparedOk {
        if let Some(stmt_id) = u32_le_prefix(&reply.payload) {
            prepared_latency.insert(stmt_id, redwire_sql_is_latency_sensitive(prepare_sql));
        }
    }
}

fn redwire_query_may_park(frame: &Frame) -> bool {
    const PARK_TOKENS: &[&[u8]] = &[b"WAIT", b"VACUUM", b"BACKUP", b"RESTORE", b"ASK ", b"ASK\t"];
    let bytes = match frame.kind {
        MessageKind::Query => frame.payload.as_slice(),
        MessageKind::QueryWithParams => {
            if frame.payload.len() < 4 {
                return false;
            }
            qwp_sql_bytes(&frame.payload).unwrap_or(&frame.payload)
        }
        _ => return false,
    };
    PARK_TOKENS.iter().any(|tok| contains_ascii_ci(bytes, tok))
}

fn redwire_is_fast_point_select(frame: &Frame) -> bool {
    const DISALLOWED: &[&[u8]] = &[
        b"JOIN", b"GROUP", b"ORDER", b"HAVING", b"UNION", b"FOR ", b"(SELECT",
    ];
    let raw = match frame.kind {
        MessageKind::Query => frame.payload.as_slice(),
        MessageKind::QueryWithParams => match qwp_sql_bytes(&frame.payload) {
            Some(slice) => slice,
            None => return false,
        },
        _ => return false,
    };
    let bytes = trim_ascii_ws_start(raw);
    if bytes.len() < 16
        || bytes.len() > 512
        || !bytes[..6].eq_ignore_ascii_case(b"SELECT")
        || !bytes[6].is_ascii_whitespace()
        || !contains_ascii_ci(bytes, b"WHERE")
    {
        return false;
    }
    if !(bytes.contains(&b'=')
        || contains_ascii_ci(bytes, b" IN ")
        || contains_ascii_ci(bytes, b" IN("))
    {
        return false;
    }
    !DISALLOWED.iter().any(|tok| contains_ascii_ci(bytes, tok))
}

async fn write_encoded_direct(
    writer: &mut RedWireStream,
    send_buf: &mut AdaptiveWireSendBuf,
    runtime: &RedDBRuntime,
    capacity: usize,
    scratch_bytes: usize,
    encode: impl FnOnce(&mut Vec<u8>),
) -> io::Result<()> {
    if capacity <= ZERO_COPY_BYPASS_THRESHOLD {
        let buf = send_buf.as_mut_vec();
        buf.clear();
        buf.reserve(capacity);
        encode(buf);
        return send_buf.flush_and_trim(writer).await;
    }
    let bytes = runtime
        .serialize_query_buffer(capacity, scratch_bytes, encode)
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "redwire: response exceeds shared memory budget",
            )
        })?;
    send_buf.write_or_bypass(writer, &bytes).await?;
    send_buf.flush_and_trim(writer).await
}

async fn write_frame_direct(
    writer: &mut RedWireStream,
    send_buf: &mut AdaptiveWireSendBuf,
    runtime: &RedDBRuntime,
    mut frame: Frame,
) -> io::Result<()> {
    use reddb_wire::redwire::Flags;
    frame.flags = Flags::from_bits(frame.flags.bits() & !Flags::COMPRESSED.bits());
    let capacity = frame.encoded_len_within_limit().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "redwire: response exceeds frame limit",
        )
    })?;
    let scratch = frame.payload.capacity();
    write_encoded_direct(writer, send_buf, runtime, capacity, scratch, move |buf| {
        reddb_wire::redwire::codec::encode_uncompressed_frame_into(&frame, buf);
        drop(frame);
    })
    .await
}

async fn write_legacy_response_direct(
    writer: &mut RedWireStream,
    send_buf: &mut AdaptiveWireSendBuf,
    runtime: &RedDBRuntime,
    response: listener::LegacyQueryResponse,
    correlation_id: u64,
) -> io::Result<()> {
    use reddb_wire::redwire::builder::BorrowedLegacyReply;
    let capacity = BorrowedLegacyReply::new(&response, correlation_id)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?
        .encoded_len();
    let scratch = response.unadmitted_capacity();
    write_encoded_direct(writer, send_buf, runtime, capacity, scratch, move |buf| {
        BorrowedLegacyReply::new(&response, correlation_id)
            .expect("validated immutable legacy response")
            .encode_into(buf);
        drop(response);
    })
    .await
}

async fn write_query_response_direct(
    writer: &mut RedWireStream,
    send_buf: &mut AdaptiveWireSendBuf,
    runtime: &RedDBRuntime,
    response: QueryResponse,
) -> io::Result<()> {
    match response {
        QueryResponse::Frame(reply) => write_frame_direct(writer, send_buf, runtime, reply).await,
        QueryResponse::Legacy(legacy, corr) => {
            write_legacy_response_direct(writer, send_buf, runtime, legacy, corr).await
        }
    }
}

async fn send_query_response(out_tx: &FrameTx, response: QueryResponse) -> io::Result<()> {
    match response {
        QueryResponse::Frame(reply) => queue_send(out_tx, reply).await,
        QueryResponse::Legacy(legacy, corr) => out_tx.send_legacy_response(legacy, corr).await,
    }
}

fn can_run_redwire_inline_for_runtime(runtime: &RedDBRuntime) -> bool {
    runtime.cluster_coordinator().is_none() && runtime.primary_replication().is_none()
}

fn can_run_redwire_inline(runtime: &RedDBRuntime) -> bool {
    #[cfg(test)]
    {
        let _ = runtime;
        false
    }
    #[cfg(not(test))]
    {
        can_run_redwire_inline_for_runtime(runtime)
            && tokio::runtime::Handle::try_current().is_ok_and(|h| {
                matches!(
                    h.runtime_flavor(),
                    tokio::runtime::RuntimeFlavor::MultiThread
                )
            })
    }
}

pub(super) async fn redwire_spawn_blocking_with_permit<F, R>(
    runtime: &RedDBRuntime,
    permit: ExecutionPermit,
    execute: F,
) -> Result<R, RedWireExecutionError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    redwire_spawn_blocking_with_ticket(runtime, permit, None, execute).await
}

async fn redwire_spawn_blocking_with_permit_cancellation<F, R>(
    mut permit: ExecutionPermit,
    cancellation: Option<RequestCancellation>,
    ticket: Option<Arc<crate::runtime::execution_watchdog::ExecutionTicket>>,
    execute: F,
) -> Result<R, RedWireExecutionError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let completion = ticket.as_ref().map(|ticket| ticket.completion());
    let peer = exec_ctx::current_peer_ip();
    tokio::task::spawn_blocking(move || {
        let _peer = exec_ctx::RequestPeerGuard::install(peer);
        let _completion = completion;
        let _ticket_scope = ticket.as_ref().map(|ticket| ticket.install());
        let _cancellation_scope = cancellation.map(|cancellation| cancellation.install());
        ExecutionPermit::with_scan_caller(Some(&mut permit), execute)
    })
    .await
    .map_err(RedWireExecutionError::Task)
}

async fn send_execution_error(
    out_tx: &FrameTx,
    correlation_id: u64,
    error: RedWireExecutionError,
) -> io::Result<()> {
    queue_send(
        out_tx,
        build_error_frame_lossy(correlation_id, &error.client_message()),
    )
    .await
}

const ACCOUNT_ENDED: &str = "connection closed: the user was removed or changed";

async fn account_ended(account: &mut Option<crate::auth::store::AccountWatch>) {
    match account {
        Some(account) => account.until_ended().await,
        None => std::future::pending().await,
    }
}

fn validate_incoming_frame(
    rt: &RedDBRuntime,
    session: &AuthedSession,
    conn_id: u64,
    mask: RedWireAuthorizedMask,
    caller: &str,
    counted: bool,
    frame: &Frame,
) -> Option<Frame> {
    let cid = frame.correlation_id;
    if !mask.allows(frame.kind) {
        let ctx = redwire_operation_context(session, conn_id, cid);
        if let Err(err) =
            authorize_redwire_frame(&ctx, frame.kind, &RedWireAuthenticatedSessionPolicy)
        {
            return Some(build_error_frame_lossy(cid, &err.to_string()));
        }
    }
    if frame.kind.direction() == MessageDirection::ServerToClient {
        return Some(build_error_frame_lossy(
            cid,
            &format!("redwire: {:?} is server-only", frame.kind),
        ));
    }
    if session.read_only {
        if let Some(reason) = redwire_frame_rejected_in_read_only(frame) {
            return Some(build_error_frame_lossy(cid, reason));
        }
    }
    if !counted && redwire_frame_counts(frame) {
        if let Err(msg) = rt.quota_bucket().admit(caller) {
            return Some(build_error_frame_lossy(cid, &msg));
        }
    }
    None
}

fn legacy_or_moved(
    cid: u64,
    res: Result<listener::LegacyQueryResponse, reddb_wire::MovedRedirect>,
) -> QueryResponse {
    match res {
        Ok(legacy) => QueryResponse::Legacy(legacy, cid),
        Err(moved) => QueryResponse::Frame(reddb_wire::build_moved_redirect_frame(cid, &moved)),
    }
}

fn dispatch_query_frame(
    rt: &RedDBRuntime,
    stmts: &listener::PreparedStatements,
    frame: &Frame,
) -> QueryResponse {
    match frame.kind {
        MessageKind::Query => QueryResponse::Frame(run_query(rt, stmts.registry(), frame)),
        MessageKind::QueryWithParams => run_query_with_params_response(rt, stmts.registry(), frame),
        MessageKind::QueryBinary => legacy_or_moved(
            frame.correlation_id,
            listener::handle_query_binary_or_moved(rt, &frame.payload),
        ),
        MessageKind::ExecutePrepared => legacy_or_moved(
            frame.correlation_id,
            listener::handle_execute_prepared_or_moved(rt, &frame.payload, stmts),
        ),
        _ => unreachable!("only query frames enter the dispatcher"),
    }
}

struct InputErrCtx<'a> {
    out: &'a FrameTx,
    fid: u64,
    sid: u16,
}

impl InputErrCtx<'_> {
    async fn send(&self, code: &str, msg: &str, chunks: u64, committed: u64) -> io::Result<()> {
        let err = super::input_stream::build_input_stream_error_frame(
            self.fid, self.sid, code, msg, chunks, committed,
        )?;
        queue_send(self.out, err).await
    }
    async fn drop_and_send(
        &self,
        reg: &mut super::input_stream::InputStreamRegistry,
        code: &str,
        msg: &str,
    ) -> io::Result<()> {
        let st = reg.remove(self.sid).expect("stream presence checked");
        self.send(code, msg, st.chunk_count, st.committed_rid).await
    }
}

struct DirectWire<'a> {
    stream: tokio::io::BufReader<RedWireStream>,
    buf: AdaptiveWireSendBuf,
    rt: &'a RedDBRuntime,
}

impl DirectWire<'_> {
    async fn frame(&mut self, frame: Frame) -> io::Result<()> {
        write_frame_direct(self.stream.get_mut(), &mut self.buf, self.rt, frame).await
    }
    async fn resp(&mut self, resp: QueryResponse) -> io::Result<()> {
        write_query_response_direct(self.stream.get_mut(), &mut self.buf, self.rt, resp).await
    }
}

struct SessionCtx<'a> {
    rt: &'a Arc<RedDBRuntime>,
    out: &'a FrameTx,
    wd: &'a Arc<FastWatchdogSlot>,
    session: &'a AuthedSession,
    conn_id: u64,
    mask: RedWireAuthorizedMask,
    caller: &'a str,
}

impl SessionCtx<'_> {
    fn validate(&self, counted: bool, frame: &Frame) -> Option<Frame> {
        validate_incoming_frame(
            self.rt,
            self.session,
            self.conn_id,
            self.mask,
            self.caller,
            counted,
            frame,
        )
    }
    async fn op(
        &self,
        ctx: OperationContext,
        frame: Frame,
        ls: bool,
        inl: bool,
        f: impl FnOnce(&RedDBRuntime, &Frame) -> Frame + Send + 'static,
    ) -> io::Result<bool> {
        let cid = frame.correlation_id;
        let role = self.session.role;
        if inl && can_run_redwire_inline(self.rt) {
            let permit = match redwire_execution_permit(self.rt, ls).await {
                Ok(p) => p,
                Err(e) => {
                    send_execution_error(self.out, cid, e).await?;
                    return Ok(false);
                }
            };
            let resp = tokio::task::block_in_place(|| {
                let _p = permit;
                let _w = self.wd.arm(self.rt.execution_queue_timeout());
                execute_with_redwire_context(&ctx, role, || f(self.rt, &frame))
            });
            queue_send(self.out, resp).await?;
            return Ok(true);
        }
        let rt = Arc::clone(self.rt);
        match redwire_spawn_blocking_classified(self.rt, ls, move || {
            execute_with_redwire_context(&ctx, role, || f(&rt, &frame))
        })
        .await
        {
            Ok(resp) => queue_send(self.out, resp).await?,
            Err(e) => send_execution_error(self.out, cid, e).await?,
        }
        Ok(true)
    }
    async fn raw_op(
        &self,
        ctx: OperationContext,
        frame: Frame,
        f: fn(&RedDBRuntime, &[u8]) -> Vec<u8>,
    ) -> io::Result<()> {
        self.op(ctx, frame, false, false, move |rt, fr| {
            rewrap_length_prefixed_handler_response(&f(rt, &fr.payload), fr.correlation_id)
        })
        .await?;
        Ok(())
    }
    async fn bulk_step(
        &self,
        ctx: OperationContext,
        ss: &mut Option<listener::BulkStreamSession>,
        cid: u64,
        skip_empty: bool,
        f: impl FnOnce(&RedDBRuntime, &mut Option<listener::BulkStreamSession>) -> Vec<u8>
            + Send
            + 'static,
    ) -> io::Result<bool> {
        let permit = match redwire_execution_permit(self.rt, false).await {
            Ok(p) => p,
            Err(e) => {
                send_execution_error(self.out, cid, e).await?;
                return Ok(false);
            }
        };
        let (rt, role, mut task_ss) = (Arc::clone(self.rt), self.session.role, ss.take());
        match redwire_spawn_blocking_with_permit(self.rt, permit, move || {
            let raw = execute_with_redwire_context(&ctx, role, || f(&rt, &mut task_ss));
            (raw, task_ss)
        })
        .await
        {
            Ok((raw, returned)) => {
                *ss = returned;
                if !skip_empty || !raw.is_empty() {
                    queue_send(self.out, rewrap_length_prefixed_handler_response(&raw, cid))
                        .await?;
                }
            }
            Err(e) => send_execution_error(self.out, cid, e).await?,
        }
        Ok(true)
    }
    async fn open_stream(
        &self,
        frame: &Frame,
        ctx: &OperationContext,
        in_reg: &mut super::input_stream::InputStreamRegistry,
        out_reg: &Arc<super::output_stream::StreamRegistry>,
        tasks: &mut tokio::task::JoinSet<()>,
    ) -> io::Result<()> {
        use super::{input_stream as is, output_stream as os};
        let (fid, sid) = (frame.correlation_id, frame.stream_id);
        let ie = InputErrCtx {
            out: self.out,
            fid,
            sid,
        };
        if is::open_stream_is_input(&frame.payload) {
            let req = match is::parse_open_input(&frame.payload) {
                Ok(r) => r,
                Err(e) => return ie.send(e.code(), e.message(), 0, 0).await,
            };
            let in_tx = self.rt.connection_in_transaction(self.conn_id);
            let config = match crate::server::output_stream::StreamConfig::load(self.rt) {
                Ok(c) => c,
                Err(e) => {
                    return ie
                        .send(
                            "stream_config_unavailable",
                            &e.to_string(),
                            0,
                            self.rt.cdc_current_lsn(),
                        )
                        .await
                }
            };
            let lsn = self.rt.cdc_current_lsn();
            let lease = match is::open_input_lease(
                config,
                lsn,
                in_tx,
                &crate::server::output_stream::SystemClock,
            ) {
                Ok(l) => l,
                Err(e) => return ie.send(e.code(), e.message(), 0, lsn).await,
            };
            let (lid, lsnap) = (lease.id, lease.snapshot_lsn);
            if let Err(e) = in_reg.register(
                sid,
                is::InputStreamState::new(lease, req.target, req.columns),
            ) {
                return ie.send(e.code(), e.message(), 0, lsn).await;
            }
            let ack = os::build_open_ack_frame(fid, sid, lid, lsnap, false)
                .map_err(|e| io::Error::other(format!("build OpenAck: {e}")))?;
            return queue_send(self.out, ack).await;
        }
        let req = match os::parse_open_stream(&frame.payload) {
            Ok(r) => r,
            Err(e) => {
                return queue_send(
                    self.out,
                    os::build_stream_error_frame(fid, sid, e.code(), e.message())?,
                )
                .await
            }
        };
        if self.session.read_only {
            let _ro = exec_ctx::SessionReadOnlyGuard::install(true);
            if let Err(e) =
                crate::runtime::query_request::check_session_read_only_sql(&req.sql, None)
            {
                return queue_send(
                    self.out,
                    os::build_stream_error_frame(fid, sid, "read_only", &e.to_string())?,
                )
                .await;
            }
        }
        let cancel_rx = match out_reg.register(sid).await {
            Ok(rx) => rx,
            Err(e) => {
                return queue_send(
                    self.out,
                    os::build_stream_error_frame(fid, sid, e.code(), e.message())?,
                )
                .await
            }
        };
        let (rt, reg, send, role) = (
            Arc::clone(self.rt),
            Arc::clone(out_reg),
            self.out.clone(),
            self.session.role,
        );
        let in_tx = self.rt.connection_in_transaction(self.conn_id);
        let sconn = self
            .rt
            .acquire_wire_connection()
            .map_err(|e| io::Error::other(e.to_string()))?;
        let mut sctx = ctx.clone();
        sctx.connection_id = Some(sconn.id());
        tasks.spawn(async move {
            let _c = sconn;
            os::run_output_stream(rt, fid, sid, req, in_tx, cancel_rx, send, sctx, role).await;
            reg.unregister(sid).await;
        });
        Ok(())
    }
    async fn queue_wait(
        &self,
        frame: &Frame,
        tasks: &mut tokio::task::JoinSet<()>,
    ) -> io::Result<()> {
        use super::queue_wait as qw;
        let (fid, sid) = (frame.correlation_id, frame.stream_id);
        let req = match qw::parse_queue_wait_open(&frame.payload) {
            Ok(r) => r,
            Err(e) => {
                let err = qw::build_queue_wait_error_frame(fid, sid, e.code(), e.message())
                    .map_err(|e| io::Error::other(format!("build queue-wait error: {e}")))?;
                return queue_send(self.out, err).await;
            }
        };
        if let Err(msg) = self.rt.redwire_queue_wait_cap_check(req.wait_ms) {
            let err = qw::build_queue_wait_error_frame(fid, sid, qw::WAIT_EXCEEDS_CAP_CODE, &msg)
                .map_err(|e| io::Error::other(format!("build queue-wait cap error: {e}")))?;
            return queue_send(self.out, err).await;
        }
        let (rt, out, caller) = (
            Arc::clone(self.rt),
            self.out.clone(),
            self.session.queue_caller(),
        );
        tasks.spawn(async move {
            use crate::runtime::RedwireWaitOutcome as O;
            let reply = match rt
                .redwire_queue_wait_json(
                    &req.queue,
                    req.group.as_deref(),
                    &req.consumer,
                    req.count,
                    req.wait_ms,
                    caller,
                )
                .await
            {
                Ok(O::Delivered(msgs)) => {
                    for m in msgs {
                        let Ok(push) = qw::build_event_push_frame(fid, sid, &m) else {
                            return;
                        };
                        if queue_send(&out, push).await.is_err() {
                            return;
                        }
                    }
                    return;
                }
                Ok(O::TimedOut) => {
                    qw::build_queue_wait_timeout_frame(fid, sid, &req.queue, req.wait_ms)
                }
                Ok(O::Cancelled) => qw::build_queue_wait_error_frame(
                    fid,
                    sid,
                    qw::WAIT_CANCELLED_CODE,
                    "queue wait cancelled by server",
                ),
                Err(e) => {
                    qw::build_queue_wait_error_frame(fid, sid, qw::WAIT_FAILED_CODE, &e.to_string())
                }
            };
            if let Ok(f) = reply {
                let _ = queue_send(&out, f).await;
            }
        });
        Ok(())
    }
    async fn stream_chunk(
        &self,
        frame: &Frame,
        ctx: &OperationContext,
        in_reg: &mut super::input_stream::InputStreamRegistry,
    ) -> io::Result<()> {
        use super::input_stream as is;
        use crate::server::output_stream::{Clock, OpenStreamError, SystemClock};
        let ie = InputErrCtx {
            out: self.out,
            fid: frame.correlation_id,
            sid: frame.stream_id,
        };
        if !in_reg.contains(ie.sid) {
            return ie
                .send(
                    "unknown_stream",
                    "no active input stream for this stream_id",
                    0,
                    0,
                )
                .await;
        }
        if self.rt.connection_in_transaction(self.conn_id) {
            let e = OpenStreamError::TransactionActive;
            return ie.drop_and_send(in_reg, e.code(), e.message()).await;
        }
        let chunk = match is::parse_input_chunk(&frame.payload) {
            Ok(c) => c,
            Err(e) => return ie.drop_and_send(in_reg, e.code(), e.message()).await,
        };
        let permit = match redwire_execution_permit(self.rt, false).await {
            Ok(p) => p,
            Err(e) => {
                return ie
                    .drop_and_send(in_reg, e.code(), &e.client_message())
                    .await
            }
        };
        let commit_result = {
            let _permit = permit;
            let state = in_reg.get_mut(ie.sid).expect("stream presence checked");
            if state.lease.snapshot_expired(SystemClock.now_ms()) {
                Err((
                    "snapshot_expired".into(),
                    "stream snapshot pin TTL elapsed".into(),
                ))
            } else {
                run_redwire_blocking(|| {
                    execute_with_redwire_context(ctx, self.session.role, || {
                        state.commit_chunk(self.rt, &chunk.rows)
                    })
                })
            }
        };
        match commit_result {
            Err((code, msg)) => ie.drop_and_send(in_reg, &code, &msg).await,
            Ok(()) if chunk.terminal => {
                let s = in_reg.remove(ie.sid).expect("stream presence checked");
                let end = is::build_input_stream_end_frame(
                    ie.fid,
                    ie.sid,
                    s.row_count,
                    s.chunk_count,
                    s.committed_rid,
                    s.snapshot_lsn,
                    false,
                )?;
                queue_send(self.out, end).await
            }
            Ok(()) => Ok(()),
        }
    }
}

pub async fn handle_session<S>(
    stream: S,
    runtime: Arc<RedDBRuntime>,
    auth_store: Option<Arc<AuthStore>>,
    oauth: Option<Arc<crate::auth::oauth::OAuthValidator>>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    handle_session_stream(
        RedWireStream::Boxed(Box::new(stream)),
        runtime,
        auth_store,
        oauth,
    )
    .await
}

pub(super) async fn handle_session_stream(
    mut stream: RedWireStream,
    runtime: Arc<RedDBRuntime>,
    auth_store: Option<Arc<AuthStore>>,
    oauth: Option<Arc<crate::auth::oauth::OAuthValidator>>,
) -> io::Result<()> {
    let Some(session) = perform_handshake(
        &mut stream,
        runtime.as_ref(),
        auth_store.as_ref(),
        oauth.as_deref(),
    )
    .await?
    else {
        return Ok(());
    };
    let connection = Arc::new(
        runtime
            .acquire_wire_connection()
            .map_err(|error| io::Error::other(error.to_string()))?,
    );
    let mut stream_session: Option<listener::BulkStreamSession> = None;
    let mut prepared_stmts = listener::PreparedStatements::default();
    let mut prepared_latency: HashMap<u32, bool> = HashMap::new();
    let fast_watchdog = runtime.execution_watchdog().register_fast_slot("RedWire");
    let base_op_ctx = redwire_operation_context(&session, connection.id(), 0);
    let authorized_mask =
        RedWireAuthorizedMask::precompute(&base_op_ctx, &RedWireAuthenticatedSessionPolicy);
    let session_cancellation = RequestCancellation::new();
    let caller = if session.authenticated {
        crate::runtime::quota_bucket::user_caller(session.tenant.as_deref(), &session.username)
    } else {
        crate::runtime::quota_bucket::ANONYMOUS_CALLER.to_string()
    };
    let mut account = session.lease.as_ref().map(|lease| lease.account());
    let mut pending_first_frame: Option<Frame> = None;
    let mut leftover_read_bytes: Vec<u8> = Vec::new();
    if session.browser_login.is_none() && can_run_redwire_inline(runtime.as_ref()) {
        let mut dw = DirectWire {
            stream: tokio::io::BufReader::with_capacity(8192, stream),
            buf: AdaptiveWireSendBuf::new(),
            rt: runtime.as_ref(),
        };
        loop {
            let read = tokio::select! {
                biased;
                read = read_frame_async(&mut dw.stream) => read,
                () = account_ended(&mut account) => {
                    return dw.frame(build_error_frame_lossy(0, ACCOUNT_ENDED)).await;
                }
            };
            let frame = match read {
                Ok(frame) => frame,
                Err(reddb_wire::redwire::RedWireIoError::Io(e))
                    if e.kind() == io::ErrorKind::UnexpectedEof =>
                {
                    return Ok(());
                }
                Err(err) => return Err(redwire_io_err(err)),
            };
            if account.as_mut().is_some_and(|a| a.ended()) {
                return dw
                    .frame(build_error_frame_lossy(frame.correlation_id, ACCOUNT_ENDED))
                    .await;
            }
            if let Some(err) = validate_incoming_frame(
                runtime.as_ref(),
                &session,
                connection.id(),
                authorized_mask,
                &caller,
                false,
                &frame,
            ) {
                dw.frame(err).await?;
                continue;
            }
            match frame.kind {
                MessageKind::Bye => return Ok(()),
                MessageKind::Ping => {
                    dw.frame(build_dispatch_reply_frame(
                        frame.correlation_id,
                        MessageKind::Pong,
                        Vec::new(),
                    ))
                    .await?;
                }
                MessageKind::Prepare => {
                    let raw = execute_with_redwire_session_context(
                        &base_op_ctx,
                        session.role,
                        session.read_only,
                        || listener::handle_prepare(&runtime, &frame.payload, &mut prepared_stmts),
                    );
                    let reply = rewrap_length_prefixed_handler_response(&raw, frame.correlation_id);
                    record_prepared_latency_from_reply(
                        &frame.payload,
                        &reply,
                        &mut prepared_latency,
                    );
                    dw.frame(reply).await?;
                }
                MessageKind::Query
                | MessageKind::QueryWithParams
                | MessageKind::QueryBinary
                | MessageKind::ExecutePrepared
                    if !redwire_query_may_park(&frame) =>
                {
                    let ls = redwire_frame_is_latency_sensitive(&frame, &prepared_latency);
                    let permit = match redwire_execution_permit(runtime.as_ref(), ls).await {
                        Ok(p) => p,
                        Err(e) => {
                            dw.frame(build_error_frame_lossy(
                                frame.correlation_id,
                                &e.client_message(),
                            ))
                            .await?;
                            continue;
                        }
                    };
                    let (role, read_only, corr) =
                        (session.role, session.read_only, frame.correlation_id);
                    let is_sql = matches!(
                        frame.kind,
                        MessageKind::Query | MessageKind::QueryWithParams
                    );
                    let cancellation = is_sql.then(|| session_cancellation.clone());
                    let inline_hit = if is_sql && redwire_is_fast_point_select(&frame) {
                        let _wd = fast_watchdog.arm(runtime.execution_queue_timeout());
                        let _c = cancellation.as_ref().map(|c| c.clone().install());
                        execute_with_redwire_session_context(&base_op_ctx, role, read_only, || {
                            try_run_fast_point_select_inline(runtime.as_ref(), &frame)
                        })
                    } else {
                        None
                    };
                    let response = if let Some(hit) = inline_hit {
                        drop(permit);
                        hit
                    } else {
                        let (rt_c, wd_c, ctx_c) = (
                            Arc::clone(&runtime),
                            Arc::clone(&fast_watchdog),
                            base_op_ctx.clone(),
                        );
                        let moved_stmts = std::mem::take(&mut prepared_stmts);
                        let peer = exec_ctx::current_peer_ip();
                        match tokio::task::spawn_blocking(move || {
                            let _p = permit;
                            let _peer = exec_ctx::RequestPeerGuard::install(peer);
                            let _wd = wd_c.arm(rt_c.execution_queue_timeout());
                            let _c = cancellation.map(|c| c.install());
                            let resp = execute_with_redwire_session_context(
                                &ctx_c,
                                role,
                                read_only,
                                || dispatch_query_frame(rt_c.as_ref(), &moved_stmts, &frame),
                            );
                            (moved_stmts, resp)
                        })
                        .await
                        {
                            Ok((returned_stmts, resp)) => {
                                prepared_stmts = returned_stmts;
                                resp
                            }
                            Err(e) => QueryResponse::Frame(build_error_frame_lossy(
                                corr,
                                &RedWireExecutionError::Task(e).client_message(),
                            )),
                        }
                    };
                    dw.resp(response).await?;
                }
                _ => {
                    leftover_read_bytes = dw.stream.buffer().to_vec();
                    stream = dw.stream.into_inner();
                    pending_first_frame = Some(frame);
                    break;
                }
            }
        }
    }
    let (reader, writer) = tokio::io::split(stream);
    let mut reader = tokio::io::BufReader::with_capacity(
        8192,
        std::io::Cursor::new(leftover_read_bytes).chain(reader),
    );
    let (out_tx, out_rx) = mpsc::channel::<bytes::Bytes>(OUTBOUND_QUEUE_FRAMES);
    let out_tx = FrameTx::new(out_tx, Arc::clone(&runtime));
    let _writer_task = out_tx.spawn_writer(out_rx, writer);
    let reader_cancellation = session_cancellation.clone();
    let (incoming_tx, mut incoming_rx) =
        mpsc::channel::<Result<Frame, reddb_wire::redwire::RedWireIoError>>(INBOUND_QUEUE_FRAMES);
    let mut reader_tasks = tokio::task::JoinSet::new();
    reader_tasks.spawn(async move {
        loop {
            let incoming = read_frame_async(&mut reader).await;
            let terminal = incoming.is_err();
            if terminal {
                reader_cancellation.cancel();
            }
            if incoming_tx.send(incoming).await.is_err() || terminal {
                return;
            }
        }
    });
    let stream_registry = Arc::new(super::output_stream::StreamRegistry::new());
    let mut output_stream_tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
    let mut input_registry = super::input_stream::InputStreamRegistry::new();
    let mut queue_wait_tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
    let queue_subs = Arc::new(super::queue_stream::QueueSubscriptionRegistry::new());
    let stream_subs = Arc::new(super::stream_binary::StreamSubscriptionRegistry::new());
    let mut active_txn_permit: Option<TransactionPermit> = None;
    let sc = SessionCtx {
        rt: &runtime,
        out: &out_tx,
        wd: &fast_watchdog,
        session: &session,
        conn_id: connection.id(),
        mask: authorized_mask,
        caller: &caller,
    };
    loop {
        while output_stream_tasks.try_join_next().is_some() {}
        while queue_wait_tasks.try_join_next().is_some() {}
        let mut counted = false;
        let frame = if let Some(first) = pending_first_frame.take() {
            counted = true;
            first
        } else {
            let incoming = tokio::select! {
                _ = out_tx.failed() => return Err(io::Error::other("redwire: outbound response unavailable")),
                frame = incoming_rx.recv() => match frame {
                    Some(frame) => frame,
                    None => return Err(io::Error::other("redwire: inbound frame reader unavailable")),
                },
                () = account_ended(&mut account) => {
                    return queue_send(&out_tx, build_error_frame_lossy(0, ACCOUNT_ENDED)).await;
                }
            };
            match incoming {
                Ok(frame) => frame,
                Err(reddb_wire::redwire::RedWireIoError::Io(e))
                    if e.kind() == io::ErrorKind::UnexpectedEof =>
                {
                    return Ok(())
                }
                Err(err) => return Err(redwire_io_err(err)),
            }
        };
        if account.as_mut().is_some_and(|a| a.ended()) {
            return queue_send(
                &out_tx,
                build_error_frame_lossy(frame.correlation_id, ACCOUNT_ENDED),
            )
            .await;
        }
        if let Some(err_frame) = sc.validate(counted, &frame) {
            queue_send(&out_tx, err_frame).await?;
            continue;
        }
        let stmt_txn_permit =
            if redwire_frame_uses_transaction_gate(frame.kind) && active_txn_permit.is_none() {
                match redwire_transaction_permit(runtime.as_ref()).await {
                    Ok(permit) => permit,
                    Err(error) => {
                        send_execution_error(&out_tx, frame.correlation_id, error).await?;
                        continue;
                    }
                }
            } else {
                None
            };
        if matches!(
            frame.kind,
            MessageKind::Query
                | MessageKind::QueryWithParams
                | MessageKind::QueryBinary
                | MessageKind::ExecutePrepared
        ) {
            let ls = redwire_frame_is_latency_sensitive(&frame, &prepared_latency);
            let permit = match redwire_execution_permit(runtime.as_ref(), ls).await {
                Ok(permit) => permit,
                Err(error) => {
                    send_execution_error(&out_tx, frame.correlation_id, error).await?;
                    continue;
                }
            };
            let (role, read_only, correlation_id) =
                (session.role, session.read_only, frame.correlation_id);
            let cancellation = matches!(
                frame.kind,
                MessageKind::Query | MessageKind::QueryWithParams
            )
            .then(|| session_cancellation.clone());
            if session.browser_login.is_none()
                && !redwire_query_may_park(&frame)
                && can_run_redwire_inline(runtime.as_ref())
            {
                let exec = || {
                    let _permit = permit;
                    let _watchdog = fast_watchdog.arm(runtime.execution_queue_timeout());
                    let _cancellation_scope = cancellation.map(|c| c.install());
                    execute_with_redwire_session_context(&base_op_ctx, role, read_only, || {
                        let rt = runtime.as_ref();
                        match frame.kind {
                            MessageKind::Query => dispatch_query_frame(rt, &prepared_stmts, &frame),
                            MessageKind::QueryWithParams => {
                                dispatch_query_frame(rt, &prepared_stmts, &frame)
                            }
                            MessageKind::QueryBinary => {
                                dispatch_query_frame(rt, &prepared_stmts, &frame)
                            }
                            MessageKind::ExecutePrepared => {
                                dispatch_query_frame(rt, &prepared_stmts, &frame)
                            }
                            _ => unreachable!("only query frames enter the dispatcher"),
                        }
                    })
                };
                let response = if redwire_is_fast_point_select(&frame) {
                    exec()
                } else {
                    tokio::task::block_in_place(exec)
                };
                send_query_response(&out_tx, response).await?;
                sync_redwire_txn_permit(
                    runtime.as_ref(),
                    connection.id(),
                    &mut active_txn_permit,
                    stmt_txn_permit,
                );
                continue;
            }
            let operation_context =
                redwire_operation_context(&session, connection.id(), frame.correlation_id);
            let (task_runtime, task_connection) = (Arc::clone(&runtime), Arc::clone(&connection));
            let statements = std::mem::take(&mut prepared_stmts);
            let browser_login = session.browser_login.clone();
            let result = redwire_spawn_blocking_with_ticket(
                runtime.as_ref(),
                permit,
                cancellation,
                move || -> Result<_, BrowserTokenError> {
                    #[cfg(test)]
                    redwire_test_blocking_gate(correlation_id);
                    if let Some(login) = browser_login {
                        require_live_browser_login(&task_runtime, &login)?;
                    }
                    let _connection = task_connection;
                    let response = execute_with_redwire_session_context(
                        &operation_context,
                        role,
                        read_only,
                        || match frame.kind {
                            MessageKind::Query => {
                                dispatch_query_frame(&task_runtime, &statements, &frame)
                            }
                            MessageKind::QueryWithParams => {
                                dispatch_query_frame(&task_runtime, &statements, &frame)
                            }
                            MessageKind::QueryBinary => {
                                dispatch_query_frame(&task_runtime, &statements, &frame)
                            }
                            MessageKind::ExecutePrepared => {
                                dispatch_query_frame(&task_runtime, &statements, &frame)
                            }
                            _ => unreachable!("only query frames enter the blocking dispatcher"),
                        },
                    );
                    Ok((response, statements))
                },
            )
            .await;
            let (response, statements) = match result {
                Ok(Ok(result)) => result,
                Ok(Err(reason)) => {
                    queue_send(
                        &out_tx,
                        build_error_frame_lossy(correlation_id, &reason.to_string()),
                    )
                    .await?;
                    return Ok(());
                }
                Err(error) => {
                    send_execution_error(&out_tx, correlation_id, error).await?;
                    prepared_stmts = listener::PreparedStatements::default();
                    continue;
                }
            };
            prepared_stmts = statements;
            send_query_response(&out_tx, response).await?;
            sync_redwire_txn_permit(
                runtime.as_ref(),
                connection.id(),
                &mut active_txn_permit,
                stmt_txn_permit,
            );
            continue;
        }
        let op_ctx = redwire_operation_context(&session, connection.id(), frame.correlation_id);
        if let Some(login) = session.browser_login.as_ref().filter(|_| {
            !matches!(
                frame.kind,
                MessageKind::Bye
                    | MessageKind::Ping
                    | MessageKind::StreamCancel
                    | MessageKind::Cancel
            )
        }) {
            let (rt, login) = (Arc::clone(&runtime), Arc::clone(login));
            match redwire_spawn_blocking_classified(&runtime, true, move || {
                require_live_browser_login(&rt, &login)
            })
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(reason)) => {
                    queue_send(
                        &out_tx,
                        build_error_frame_lossy(frame.correlation_id, &reason.to_string()),
                    )
                    .await?;
                    return Ok(());
                }
                Err(error) => {
                    send_execution_error(&out_tx, frame.correlation_id, error).await?;
                    continue;
                }
            }
        }
        match frame.kind {
            MessageKind::Topology => {
                let protocol = std::str::from_utf8(&frame.payload).unwrap_or("");
                if !reddb_wire::routing::ROUTING_PROTOCOLS.contains(&protocol) {
                    queue_send(
                        &out_tx,
                        build_error_frame_lossy(
                            frame.correlation_id,
                            "unsupported topology transport",
                        ),
                    )
                    .await?;
                    continue;
                }
                let auth = if !session.authenticated {
                    crate::auth::middleware::AuthResult::Anonymous
                } else {
                    crate::auth::middleware::AuthResult::password_principal(
                        crate::auth::UserId::from_parts(
                            session.tenant.as_deref(),
                            &session.username,
                        ),
                        session.role,
                    )
                };
                let topology = runtime.client_topology(protocol, &auth);
                let resp = reply_frame_or_io_error(
                    frame.correlation_id,
                    MessageKind::Result,
                    reddb_wire::encode_topology(&topology),
                )?;
                queue_send(&out_tx, resp).await?;
            }
            MessageKind::Bye => {
                let bye = reply_frame_or_io_error(frame.correlation_id, MessageKind::Bye, vec![])?;
                let _ = out_tx.send_frame(bye).await;
                return Ok(());
            }
            MessageKind::Ping => {
                let pong =
                    reply_frame_or_io_error(frame.correlation_id, MessageKind::Pong, vec![])?;
                queue_send(&out_tx, pong).await?;
            }
            MessageKind::BulkInsert => {
                sc.op(op_ctx, frame, true, false, run_insert_dispatch)
                    .await?;
            }
            MessageKind::TypedInsert => {
                if !sc.op(op_ctx, frame, true, true, run_typed_insert).await? {
                    continue;
                }
            }
            MessageKind::QueuePush => {
                if !sc
                    .op(
                        op_ctx,
                        frame,
                        true,
                        true,
                        super::queue_stream::run_queue_push,
                    )
                    .await?
                {
                    continue;
                }
            }
            MessageKind::QueueAck => {
                let subs = Arc::clone(&queue_subs);
                if !sc
                    .op(op_ctx, frame, true, true, move |rt, f| {
                        super::queue_stream::run_queue_ack(rt, f, &subs)
                    })
                    .await?
                {
                    continue;
                }
            }
            MessageKind::StreamAppend => {
                if !sc
                    .op(
                        op_ctx,
                        frame,
                        true,
                        true,
                        super::stream_binary::run_stream_append,
                    )
                    .await?
                {
                    continue;
                }
            }
            MessageKind::StreamFetch => {
                sc.op(
                    op_ctx,
                    frame,
                    false,
                    false,
                    super::stream_binary::run_stream_fetch,
                )
                .await?;
            }
            MessageKind::StreamCommitOffset => {
                let subs = Arc::clone(&stream_subs);
                if !sc
                    .op(op_ctx, frame, true, true, move |rt, f| {
                        super::stream_binary::run_stream_commit_offset(rt, f, &subs)
                    })
                    .await?
                {
                    continue;
                }
            }
            MessageKind::BulkInsertBinary => {
                sc.raw_op(op_ctx, frame, listener::handle_bulk_insert_binary)
                    .await?;
            }
            MessageKind::BulkInsertPrevalidated => {
                sc.raw_op(
                    op_ctx,
                    frame,
                    listener::handle_bulk_insert_binary_prevalidated,
                )
                .await?;
            }
            MessageKind::BulkStreamStart => {
                let raw = listener::handle_stream_start(&frame.payload, &mut stream_session);
                queue_send(
                    &out_tx,
                    rewrap_length_prefixed_handler_response(&raw, frame.correlation_id),
                )
                .await?;
            }
            MessageKind::BulkStreamRows => {
                let cid = frame.correlation_id;
                if !sc
                    .bulk_step(op_ctx, &mut stream_session, cid, true, move |rt, s| {
                        listener::handle_stream_rows(rt, &frame.payload, s)
                    })
                    .await?
                {
                    continue;
                }
            }
            MessageKind::BulkStreamCommit => {
                if !sc
                    .bulk_step(
                        op_ctx,
                        &mut stream_session,
                        frame.correlation_id,
                        false,
                        listener::handle_stream_commit,
                    )
                    .await?
                {
                    continue;
                }
            }
            MessageKind::Prepare => {
                let raw = execute_with_redwire_context(&op_ctx, session.role, || {
                    listener::handle_prepare(&runtime, &frame.payload, &mut prepared_stmts)
                });
                let reply = rewrap_length_prefixed_handler_response(&raw, frame.correlation_id);
                record_prepared_latency_from_reply(&frame.payload, &reply, &mut prepared_latency);
                queue_send(&out_tx, reply).await?;
            }
            MessageKind::Get => {
                sc.op(op_ctx, frame, true, false, run_get).await?;
            }
            MessageKind::Delete => {
                sc.op(op_ctx, frame, true, false, run_delete).await?;
            }
            MessageKind::OpenStream => {
                sc.open_stream(
                    &frame,
                    &op_ctx,
                    &mut input_registry,
                    &stream_registry,
                    &mut output_stream_tasks,
                )
                .await?;
            }
            MessageKind::QueueWaitOpen => sc.queue_wait(&frame, &mut queue_wait_tasks).await?,
            MessageKind::QueueSubscribe => {
                queue_wait_tasks.spawn(super::queue_stream::run_queue_subscribe_task(
                    Arc::clone(&runtime),
                    out_tx.clone(),
                    Arc::clone(&queue_subs),
                    frame,
                    session.queue_caller(),
                ));
            }
            MessageKind::StreamSubscribe => {
                queue_wait_tasks.spawn(super::stream_binary::run_stream_subscribe_task(
                    Arc::clone(&runtime),
                    out_tx.clone(),
                    Arc::clone(&stream_subs),
                    frame,
                    op_ctx,
                    session.role,
                ));
            }
            MessageKind::StreamChunk => {
                sc.stream_chunk(&frame, &op_ctx, &mut input_registry)
                    .await?
            }
            MessageKind::StreamCancel => {
                let sid = frame.stream_id;
                if !stream_registry.cancel(sid).await
                    && !queue_subs.cancel(sid)
                    && !stream_subs.cancel(sid)
                {
                    let reply = if let Some(s) = input_registry.remove(sid) {
                        super::input_stream::build_input_stream_end_frame(
                            frame.correlation_id,
                            sid,
                            s.row_count,
                            s.chunk_count,
                            s.committed_rid,
                            s.snapshot_lsn,
                            true,
                        )?
                    } else {
                        super::output_stream::build_stream_error_frame(
                            frame.correlation_id,
                            sid,
                            "unknown_stream",
                            "no active stream for this stream_id",
                        )?
                    };
                    queue_send(&out_tx, reply).await?;
                }
            }
            other => {
                queue_send(
                    &out_tx,
                    build_error_frame_lossy(
                        frame.correlation_id,
                        &format!("redwire: cannot dispatch {other:?} yet"),
                    ),
                )
                .await?;
            }
        }
        sync_redwire_txn_permit(
            runtime.as_ref(),
            connection.id(),
            &mut active_txn_permit,
            stmt_txn_permit,
        );
    }
}

const OUTBOUND_QUEUE_FRAMES: usize = 256;
const INBOUND_QUEUE_FRAMES: usize = 16;

async fn queue_send(out_tx: &FrameTx, frame: Frame) -> io::Result<()> {
    out_tx.send_frame(frame).await
}

#[allow(clippy::too_many_arguments)]
async fn finish_oauth_session(
    stream: &mut RedWireStream,
    auth_store: Option<&Arc<AuthStore>>,
    correlation_id: u64,
    server_features: u32,
    read_only: bool,
    username: String,
    role: Role,
    tenant: Option<String>,
    browser_login: Option<Arc<VerifiedBrowserCredential>>,
) -> io::Result<Option<AuthedSession>> {
    let lease = match acquire_local_connection_lease(auth_store, tenant.as_deref(), &username) {
        Ok(lease) => lease,
        Err(reason) => {
            send_auth_refusal(stream, correlation_id, &reason).await?;
            return Ok(None);
        }
    };
    let session_id = super::auth::new_session_id_for_scram();
    write_frame_reply(
        stream,
        correlation_id,
        MessageKind::AuthOk,
        build_auth_ok(&session_id, &username, role, server_features),
    )
    .await?;
    Ok(Some(AuthedSession {
        username,
        authenticated: true,
        role,
        tenant,
        browser_login,
        session_id,
        read_only,
        lease,
        log: Arc::default(),
    }))
}

async fn perform_handshake(
    stream: &mut RedWireStream,
    runtime: &RedDBRuntime,
    auth_store: Option<&Arc<AuthStore>>,
    oauth: Option<&crate::auth::oauth::OAuthValidator>,
) -> io::Result<Option<AuthedSession>> {
    let mut minor_buf = [0u8; 1];
    stream.read_exact(&mut minor_buf).await?;
    if validate_minor_version(minor_buf[0]).is_err() {
        return Ok(None);
    }
    let hello = read_frame(stream).await?;
    if hello.kind != MessageKind::Hello {
        return fail_handshake(
            stream,
            hello.correlation_id,
            "first frame after magic must be Hello",
        )
        .await;
    }
    let hello_msg = match Hello::from_payload(&hello.payload) {
        Ok(h) => h,
        Err(e) => return fail_handshake(stream, hello.correlation_id, &e).await,
    };
    let _pre_auth_permit = match redwire_pre_auth_permit(runtime).await {
        Ok(permit) => permit,
        Err(message) => return fail_handshake(stream, hello.correlation_id, message).await,
    };
    let Some(chosen_version) = choose_hello_minor_version(&hello_msg.versions) else {
        return fail_handshake(
            stream,
            hello.correlation_id,
            "no overlapping protocol version",
        )
        .await;
    };
    let server_anon_ok = auth_store.is_none_or(|s| !s.is_enabled());
    let Some(chosen) = pick_auth_method(&hello_msg.auth_methods, server_anon_ok) else {
        return fail_handshake(stream, hello.correlation_id, "no overlapping auth method").await;
    };
    let server_features = FEATURE_PARAMS
        | reddb_wire::routing::FEATURE_TOPOLOGY
        | FEATURE_TYPED_MUTATIONS
        | FEATURE_BINARY_RESULTS
        | FEATURE_QUEUE_STREAM
        | FEATURE_DURABLE_STREAM
        | FEATURE_READ_ONLY;
    let topology = build_topology_for_hello_ack(runtime);
    let ack_frame = build_hello_ack_frame(
        hello.correlation_id,
        chosen_version,
        chosen,
        server_features,
        topology.as_ref(),
    )
    .map_err(|e| io::Error::other(format!("build HelloAck: {e}")))?;
    stream.write_all(&encode_frame(&ack_frame)).await?;
    if chosen == "scram-sha-256" {
        return perform_scram_handshake(
            stream,
            auth_store,
            hello.correlation_id,
            server_features,
            hello_msg.read_only,
        )
        .await;
    }
    let resp = read_frame(stream).await?;
    let auth_payload = match expect_auth_response_payload(resp.kind, &resp.payload, "AuthResponse")
    {
        Ok(payload) => payload,
        Err(err) => return fail_handshake(stream, resp.correlation_id, &err.to_string()).await,
    };
    if chosen == "oauth-jwt" {
        let raw = match parse_auth_response_oauth_jwt(auth_payload) {
            Ok(raw) if !raw.is_empty() => raw,
            _ => {
                return fail_handshake(
                    stream,
                    resp.correlation_id,
                    "oauth-jwt: AuthResponse missing 'jwt' string",
                )
                .await;
            }
        };
        if let Some(authority) = runtime.browser_token_authority() {
            let browser_token = raw.clone();
            let validation = redwire_spawn_blocking_classified(runtime, true, move || {
                authority.validate(
                    &browser_token,
                    TokenType::Access,
                    (crate::auth::now_ms() / 1000) as i64,
                )
            })
            .await;
            let login = match validation {
                Ok(Ok(login)) => Some(login),
                Ok(Err(BrowserTokenError::Decode(_))) => None,
                _ => {
                    send_auth_refusal(
                        stream,
                        resp.correlation_id,
                        "oauth-jwt: browser session unavailable or invalid",
                    )
                    .await?;
                    return Ok(None);
                }
            };
            if let Some(login) = login {
                let id = login.identity.clone();
                return finish_oauth_session(
                    stream,
                    auth_store,
                    resp.correlation_id,
                    server_features,
                    hello_msg.read_only,
                    id.username,
                    id.role,
                    id.tenant,
                    Some(Arc::new(login)),
                )
                .await;
            }
        }
        let Some(validator) = oauth else {
            return fail_handshake(
                stream,
                resp.correlation_id,
                "oauth-jwt: token rejected (no browser-token authority or OAuth validator accepted it)",
            )
            .await;
        };
        return match super::auth::validate_oauth_jwt_full(validator, &raw) {
            Ok((tenant, username, role)) => {
                finish_oauth_session(
                    stream,
                    auth_store,
                    resp.correlation_id,
                    server_features,
                    hello_msg.read_only,
                    username,
                    role,
                    tenant,
                    None,
                )
                .await
            }
            Err(reason) => {
                fail_handshake(stream, resp.correlation_id, &format!("oauth-jwt: {reason}")).await
            }
        };
    }
    match validate_auth_response(chosen, auth_payload, auth_store.map(AsRef::as_ref)) {
        AuthOutcome::Authenticated {
            username,
            role,
            tenant,
            session_id,
        } => {
            let mut lease =
                match acquire_local_connection_lease(auth_store, tenant.as_deref(), &username) {
                    Ok(lease) => lease,
                    Err(reason) => {
                        send_auth_refusal(stream, resp.correlation_id, &reason).await?;
                        return Ok(None);
                    }
                };
            if let Some(lease) = lease.as_mut().filter(|_| chosen == "bearer") {
                lease.bind_bearer(
                    &parse_auth_response_bearer_token(auth_payload).unwrap_or_default(),
                );
            }
            let ok_frame = build_auth_ok_frame_from_payload(
                resp.correlation_id,
                build_auth_ok(&session_id, &username, role, server_features),
            )
            .map_err(|e| io::Error::other(format!("build AuthOk: {e}")))?;
            stream.write_all(&encode_frame(&ok_frame)).await?;
            Ok(Some(AuthedSession {
                username,
                authenticated: chosen != "anonymous",
                role,
                tenant,
                browser_login: None,
                session_id,
                read_only: hello_msg.read_only,
                lease,
                log: Arc::default(),
            }))
        }
        AuthOutcome::Refused(reason) => fail_handshake(stream, resp.correlation_id, &reason).await,
    }
}

async fn perform_scram_handshake(
    stream: &mut RedWireStream,
    auth_store: Option<&Arc<AuthStore>>,
    initial_correlation: u64,
    server_features: u32,
    read_only: bool,
) -> io::Result<Option<AuthedSession>> {
    let Some(store) = auth_store else {
        return fail_handshake(
            stream,
            initial_correlation,
            "scram-sha-256 requires an AuthStore",
        )
        .await;
    };
    let mut handshake = ScramServerHandshake::new(
        super::auth::new_server_nonce(),
        crate::auth::store::random_bytes(16),
    );
    let client_first = read_frame(stream).await?;
    let username = match handshake.step(ScramServerInput::ClientMessage {
        correlation_id: client_first.correlation_id,
        kind: client_first.kind,
        payload: client_first.payload,
    }) {
        ScramServerOutput::NeedVerifier { username } => username,
        ScramServerOutput::Failed {
            correlation_id,
            reason,
        } => return fail_handshake(stream, correlation_id, &reason).await,
        _ => unreachable!("client-first step must request a verifier or fail"),
    };
    let source = crate::wire::admission::connection_peer();
    let attempt = match store.admit_scram_login(None, &username, source) {
        Ok(attempt) => attempt,
        Err(err) => {
            let reason = match err {
                crate::auth::AuthError::RateLimited(_) => err.to_string(),
                _ => "authentication refused".to_string(),
            };
            send_auth_refusal(stream, client_first.correlation_id, &reason).await?;
            return Ok(None);
        }
    };
    let verifier = store.lookup_scram_verifier_global(&username);
    let ScramServerOutput::Challenge {
        correlation_id: challenge_cid,
        payload: challenge_payload,
    } = handshake.step(ScramServerInput::Verifier(verifier))
    else {
        unreachable!("verifier step must produce a SCRAM challenge");
    };
    write_frame_reply(
        stream,
        challenge_cid,
        MessageKind::AuthRequest,
        challenge_payload,
    )
    .await?;
    let client_final = read_frame(stream).await?;
    let (final_cid, username, server_signature) =
        match handshake.step(ScramServerInput::ClientMessage {
            correlation_id: client_final.correlation_id,
            kind: client_final.kind,
            payload: client_final.payload,
        }) {
            ScramServerOutput::Authenticated {
                correlation_id,
                username: proven,
                server_signature,
            } => {
                store.record_login_outcome::<()>(attempt, &Ok(()));
                (correlation_id, proven, server_signature)
            }
            ScramServerOutput::Failed {
                correlation_id,
                reason,
            } => {
                store.record_login_outcome::<()>(
                    attempt,
                    &Err(crate::auth::AuthError::InvalidCredentials),
                );
                return fail_handshake(stream, correlation_id, &reason).await;
            }
            _ => unreachable!("client-final step must authenticate or fail"),
        };
    let user = store.get_user(None, &username);
    let role = user.as_ref().map_or(Role::Read, |u| u.role);
    let Ok(Some(lease)) = acquire_local_connection_lease(auth_store, None, &username) else {
        send_auth_refusal(stream, final_cid, "authentication refused").await?;
        return Ok(None);
    };
    let session_id = super::auth::new_session_id_for_scram();
    write_frame_reply(
        stream,
        final_cid,
        MessageKind::AuthOk,
        super::auth::build_scram_auth_ok(
            &session_id,
            &username,
            role,
            server_features,
            &server_signature,
        ),
    )
    .await?;
    Ok(Some(AuthedSession {
        username,
        authenticated: true,
        role,
        tenant: user.and_then(|u| u.tenant_id),
        browser_login: None,
        session_id,
        read_only,
        lease: Some(lease),
        log: Arc::default(),
    }))
}

async fn read_frame(stream: &mut RedWireStream) -> io::Result<Frame> {
    read_frame_async(stream).await.map_err(redwire_io_err)
}

fn redwire_io_err(err: reddb_wire::redwire::RedWireIoError) -> io::Error {
    match err {
        reddb_wire::redwire::RedWireIoError::Io(err) => err,
        reddb_wire::redwire::RedWireIoError::Frame(err) => {
            io::Error::other(format!("decode frame: {err}"))
        }
    }
}

fn qwp_result_to_response(
    runtime: &RedDBRuntime,
    correlation_id: u64,
    binary_result: bool,
    result: Result<&crate::runtime::RuntimeQueryResult, &crate::api::RedDBError>,
) -> QueryResponse {
    if let Err(crate::api::RedDBError::MovedRedirect(moved)) = result {
        return QueryResponse::Frame(reddb_wire::build_moved_redirect_frame(
            correlation_id,
            moved,
        ));
    }
    if binary_result {
        return match result {
            Ok(qr) => QueryResponse::Legacy(listener::encode_result(runtime, qr), correlation_id),
            Err(err) => QueryResponse::Frame(build_error_frame_lossy(
                correlation_id,
                &crate::api::client_facing_message(err),
            )),
        };
    }
    QueryResponse::Frame(crate::presentation::query_result_server::envelope_frame(
        correlation_id,
        result.map_err(crate::api::client_facing_message),
    ))
}

fn try_run_fast_point_select_inline(
    runtime: &RedDBRuntime,
    frame: &Frame,
) -> Option<QueryResponse> {
    match frame.kind {
        MessageKind::Query => {
            let sql = std::str::from_utf8(&frame.payload).ok()?;
            let result = runtime.try_fast_point_select_inline(sql, &[])?;
            if let Err(crate::api::RedDBError::MovedRedirect(moved)) = &result {
                return Some(QueryResponse::Frame(
                    reddb_wire::build_moved_redirect_frame(frame.correlation_id, moved),
                ));
            }
            Some(QueryResponse::Frame(
                crate::presentation::query_result_server::summary_frame(
                    frame.correlation_id,
                    result.as_ref().map_err(crate::api::client_facing_message),
                ),
            ))
        }
        MessageKind::QueryWithParams => {
            let request = decode_query_with_params_request(&frame.payload).ok()?;
            if request.options.commit_policy.is_some() {
                return None;
            }
            let mut params = Vec::with_capacity(request.params.len());
            for param in request.params {
                params.push(match param {
                    RedWireParamValue::Null => reddb_types::Value::Null,
                    RedWireParamValue::Bool(v) => reddb_types::Value::Boolean(v),
                    RedWireParamValue::Int(v) => reddb_types::Value::Integer(v),
                    RedWireParamValue::Float(v) => reddb_types::Value::Float(v),
                    RedWireParamValue::Text(v) => reddb_types::Value::Text(v.into()),
                    RedWireParamValue::Bytes(v) => reddb_types::Value::Blob(v),
                    RedWireParamValue::Timestamp(v) => reddb_types::Value::Timestamp(v),
                    RedWireParamValue::Uuid(v) => reddb_types::Value::Uuid(v),
                    RedWireParamValue::Vector(_) | RedWireParamValue::Json(_) => return None,
                });
            }
            let result = runtime.try_fast_point_select_inline(&request.sql, &params)?;
            Some(qwp_result_to_response(
                runtime,
                frame.correlation_id,
                request.options.binary_result,
                result.as_ref(),
            ))
        }
        _ => None,
    }
}

fn run_query(runtime: &RedDBRuntime, prepared: &PreparedRegistry, frame: &Frame) -> Frame {
    let Ok(sql) = std::str::from_utf8(&frame.payload) else {
        return build_error_frame_lossy(frame.correlation_id, "Query payload must be UTF-8 SQL");
    };
    let result =
        QueryRequestExecutor::new(runtime, prepared).execute(QueryRequest::sql(sql, Vec::new()));
    if let Err(crate::api::RedDBError::MovedRedirect(moved)) = &result {
        return reddb_wire::build_moved_redirect_frame(frame.correlation_id, moved);
    }
    crate::presentation::query_result_server::summary_frame(
        frame.correlation_id,
        result
            .as_ref()
            .map(|result| &**result)
            .map_err(crate::api::client_facing_message),
    )
}

fn run_query_with_params_response(
    runtime: &RedDBRuntime,
    prepared: &PreparedRegistry,
    frame: &Frame,
) -> QueryResponse {
    let request = match decode_query_with_params_request(&frame.payload) {
        Ok(decoded) => decoded,
        Err(err) => {
            return QueryResponse::Frame(build_error_frame_lossy(
                frame.correlation_id,
                &err.to_string(),
            ))
        }
    };
    let commit_policy = match parse_redwire_commit_policy(request.options.commit_policy.as_deref())
    {
        Ok(policy) => policy,
        Err(err) => {
            return QueryResponse::Frame(build_error_frame_lossy(frame.correlation_id, &err))
        }
    };
    let params = match request
        .params
        .into_iter()
        .map(param_to_request_value)
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(params) => params,
        Err(error) => {
            return QueryResponse::Frame(build_error_frame_lossy(
                frame.correlation_id,
                &format!("invalid JSON parameter: {error}"),
            ))
        }
    };
    let mut query = QueryRequest::sql(request.sql, params);
    if let Some(policy) = commit_policy {
        query = query.with_commit_policy(policy);
    }
    let result = QueryRequestExecutor::new(runtime, prepared).execute(query);
    qwp_result_to_response(
        runtime,
        frame.correlation_id,
        request.options.binary_result,
        result.as_ref().map(|r| &**r),
    )
}

#[cfg(test)]
fn run_query_with_params(
    runtime: &RedDBRuntime,
    prepared: &PreparedRegistry,
    frame: &Frame,
) -> Frame {
    match run_query_with_params_response(runtime, prepared, frame) {
        QueryResponse::Frame(reply) => reply,
        QueryResponse::Legacy(legacy, correlation_id) => {
            let bytes: &[u8] = &legacy;
            let kind = if bytes.get(4).copied() == Some(MessageKind::Error as u8) {
                MessageKind::Error
            } else {
                MessageKind::Result
            };
            build_dispatch_reply_frame(correlation_id, kind, bytes[5..].to_vec())
        }
    }
}

fn parse_redwire_commit_policy(
    value: Option<&str>,
) -> Result<Option<crate::replication::CommitPolicy>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    crate::replication::CommitPolicy::parse_strict(value)
        .map(Some)
        .ok_or_else(|| format!("invalid commit_policy value '{value}'"))
}

fn param_to_request_value(value: RedWireParamValue) -> Result<ParamValue, String> {
    Ok(match value {
        RedWireParamValue::Null => ParamValue::Null,
        RedWireParamValue::Bool(v) => ParamValue::Bool(v),
        RedWireParamValue::Int(v) => ParamValue::Int64(v),
        RedWireParamValue::Float(v) => ParamValue::Float64(v),
        RedWireParamValue::Text(v) => ParamValue::Text(v),
        RedWireParamValue::Bytes(v) => ParamValue::Bytes(v),
        RedWireParamValue::Vector(v) => ParamValue::Vector(v),
        RedWireParamValue::Json(v) => ParamValue::Json(crate::json::canonicalize_v1_owned(v)?),
        RedWireParamValue::Timestamp(v) => ParamValue::Timestamp(v),
        RedWireParamValue::Uuid(v) => ParamValue::Uuid(v),
    })
}

pub(super) fn reply_after_commit_policy(
    runtime: &RedDBRuntime,
    frame: &Frame,
    write: impl FnOnce() -> Frame,
) -> Frame {
    runtime
        .write_under_commit_policy(write, |reply| reply.kind != MessageKind::Error)
        .unwrap_or_else(|error| {
            build_error_frame_lossy(
                frame.correlation_id,
                &crate::api::client_facing_message(&error),
            )
        })
}

fn run_typed_insert(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    let request = match decode_typed_insert(&frame.payload) {
        Ok(request) => request,
        Err(error) => return build_error_frame_lossy(frame.correlation_id, &error.to_string()),
    };
    let mut fields = Vec::with_capacity(request.fields.len());
    for field in request.fields {
        let value = match param_to_request_value(field.value) {
            Ok(value) => value,
            Err(error) => {
                return build_error_frame_lossy(
                    frame.correlation_id,
                    &format!("field '{}' contains invalid JSON: {error}", field.name),
                );
            }
        };
        fields.push((field.name, reddb_types::Value::from(value)));
    }
    let input = crate::application::CreateRowInput {
        collection: request.collection,
        fields,
        ..Default::default()
    };
    let (created, post_lsn) = runtime
        .with_commit_lsn(|| crate::application::EntityUseCases::new(runtime).create_row(input));
    let output = match created {
        Ok(output) => output,
        Err(error) => {
            return build_error_frame_lossy(
                frame.correlation_id,
                &crate::api::client_facing_message(&error),
            )
        }
    };
    if runtime.current_xid().is_none() {
        if let Err(error) = runtime.enforce_commit_policy(post_lsn) {
            return build_error_frame_lossy(frame.correlation_id, &error.to_string());
        }
    }
    let payload = format!("{{\"affected\":1,\"ids\":[\"{}\"]}}", output.id.raw()).into_bytes();
    build_dispatch_reply_frame(frame.correlation_id, MessageKind::BulkOk, payload)
}

fn insert_sql_returning_rid<'a, I>(collection: &str, fields: I) -> String
where
    I: Iterator<Item = (&'a String, &'a crate::json::Value)>,
{
    let mut sql = crate::rpc_stdio::build_insert_sql(collection, fields);
    sql.push_str(" RETURNING rid");
    sql
}

fn run_insert_dispatch(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    reply_after_commit_policy(runtime, frame, || insert_dispatch(runtime, frame))
}

fn insert_dispatch(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    let cid = frame.correlation_id;
    let request = match decode_insert_dispatch_payload(&frame.payload) {
        Ok(request) => request,
        Err(err) => return build_error_frame_lossy(cid, &err.to_string()),
    };
    let collection = request.collection.as_str();
    if let Err(msg) = crate::rpc_stdio::ensure_sql_collection(collection) {
        return build_error_frame_lossy(cid, &msg);
    }
    let payload = request.payload.map(wire_json_to_server_json);
    let payloads = request.payloads.map(|rows| {
        rows.into_iter()
            .map(wire_json_to_server_json)
            .collect::<Vec<_>>()
    });
    let idempotency_key = request.idempotency_key.as_deref();
    if idempotency_key.is_some() || request.batch {
        let Some(items) = payloads.as_deref() else {
            return build_error_frame_lossy(cid, "BatchInsert: missing 'payloads' array");
        };
        use crate::application::batch_insert::{self, BatchOutcome};
        let outcome = batch_insert::execute(runtime, collection, items, idempotency_key);
        let kind = match &outcome {
            BatchOutcome::Inserted { .. } => MessageKind::BulkOk,
            BatchOutcome::Replayed(receipt) if receipt.is_success() => MessageKind::BulkOk,
            _ => MessageKind::Error,
        };
        return build_dispatch_reply_frame(cid, kind, outcome.into_json());
    }
    if let Some(rows) = payloads.as_ref() {
        let mut objects = Vec::with_capacity(rows.len());
        for entry in rows {
            let Some(o) = entry.as_object() else {
                return build_error_frame_lossy(cid, "Insert: each payload must be a JSON object");
            };
            objects.push(o);
        }
        if bulk_graph::is_graph(runtime, collection, &objects) {
            let inserted = runtime
                .check_direct_write()
                .and_then(|()| bulk_graph::create_flat(runtime, collection, &objects));
            return match inserted {
                Ok(body) => build_dispatch_reply_frame(
                    cid,
                    MessageKind::BulkOk,
                    body.to_string_compact().into_bytes(),
                ),
                Err(err) => build_error_frame_lossy(cid, &err.to_string()),
            };
        }
        let (mut affected, mut ids) = (0u64, Vec::with_capacity(objects.len()));
        let inserted = runtime.store_whole_list(objects.len(), || {
            for row in &objects {
                let qr = runtime
                    .execute_client_query(&insert_sql_returning_rid(collection, row.iter()))?;
                affected += qr.affected_rows;
                if let Some(id) = crate::rpc_stdio::insert_result_to_json(&qr).get("id") {
                    ids.push(id.clone());
                }
            }
            Ok::<_, crate::api::RedDBError>(())
        });
        if let Err(err) = inserted.and_then(|rows| rows) {
            return build_error_frame_lossy(cid, &crate::api::client_facing_message(&err));
        }
        let payload = encode_bulk_ok_payload_from_json_id_literals(
            affected,
            ids.iter().map(|id| id.to_string()),
        );
        return build_dispatch_reply_frame(cid, MessageKind::BulkOk, payload);
    }
    let Some(row) = payload.as_ref().and_then(|x| x.as_object()) else {
        return build_error_frame_lossy(
            cid,
            "Insert: missing 'payload' object or 'payloads' array",
        );
    };
    match runtime.execute_client_query(&insert_sql_returning_rid(collection, row.iter())) {
        Ok(qr) => build_dispatch_reply_frame(
            cid,
            MessageKind::BulkOk,
            crate::rpc_stdio::insert_result_to_json(&qr)
                .to_string_compact()
                .into_bytes(),
        ),
        Err(err) => build_error_frame_lossy(cid, &crate::api::client_facing_message(&err)),
    }
}

fn build_topology_for_hello_ack(runtime: &RedDBRuntime) -> Option<reddb_wire::topology::Topology> {
    use crate::auth::middleware::AuthResult;
    use crate::replication::{LagConfig, TopologyAdvertiser};
    use reddb_wire::topology::Endpoint;
    let primary_endpoint = Endpoint {
        addr: runtime.config_string("redwire.advertise_addr", ""),
        region: runtime.db().options().replication.region.clone(),
    };
    let primary_repl = runtime.primary_replication();
    let (replicas, current_lsn, epoch) = match primary_repl.as_ref() {
        Some(repl) => (
            repl.replica_snapshots(),
            repl.wal_buffer.current_lsn(),
            repl.topology_epoch(),
        ),
        None => (Vec::new(), 0, 0),
    };
    Some(TopologyAdvertiser::advertise(
        &replicas,
        &AuthResult::Anonymous,
        epoch,
        primary_endpoint,
        current_lsn,
        &LagConfig::from_now(),
    ))
}

fn reply_frame_or_io_error(
    correlation_id: u64,
    kind: MessageKind,
    payload: Vec<u8>,
) -> io::Result<Frame> {
    build_reply_frame(correlation_id, kind, payload)
        .map_err(|e| io::Error::other(format!("build {kind:?}: {e}")))
}

fn wire_json_to_server_json(value: impl std::fmt::Display) -> JsonValue {
    serde_json::from_str::<JsonValue>(&value.to_string()).unwrap_or(JsonValue::Null)
}

fn run_get(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    let cid = frame.correlation_id;
    let request = match decode_get_payload(&frame.payload) {
        Ok(r) => r,
        Err(err) => return build_error_frame_lossy(cid, &err.to_string()),
    };
    if let Err(msg) = crate::rpc_stdio::ensure_sql_collection(&request.collection) {
        return build_error_frame_lossy(cid, &msg);
    }
    let Some(rid) = crate::rpc_stdio::rid_from_str(&request.id) else {
        return build_dispatch_reply_frame(
            cid,
            MessageKind::Result,
            encode_get_result_payload(false),
        );
    };
    match runtime.execute_query(&format!(
        "SELECT * FROM {} WHERE rid = {rid} LIMIT 1",
        request.collection
    )) {
        Ok(qr) => build_dispatch_reply_frame(
            cid,
            MessageKind::Result,
            encode_get_result_payload(!qr.result.records.is_empty()),
        ),
        Err(err) => build_error_frame_lossy(cid, &crate::api::client_facing_message(&err)),
    }
}

fn run_delete(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    reply_after_commit_policy(runtime, frame, || delete(runtime, frame))
}

fn delete(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    let cid = frame.correlation_id;
    let request = match decode_delete_payload(&frame.payload) {
        Ok(r) => r,
        Err(err) => return build_error_frame_lossy(cid, &err.to_string()),
    };
    if let Err(msg) = crate::rpc_stdio::ensure_sql_collection(&request.collection) {
        return build_error_frame_lossy(cid, &msg);
    }
    let Some(rid) = crate::rpc_stdio::rid_from_str(&request.id) else {
        return build_dispatch_reply_frame(cid, MessageKind::DeleteOk, encode_delete_ok_payload(0));
    };
    match runtime.execute_client_query(&format!(
        "DELETE FROM {} WHERE rid = {rid}",
        request.collection
    )) {
        Ok(qr) => build_dispatch_reply_frame(
            cid,
            MessageKind::DeleteOk,
            encode_delete_ok_payload(qr.affected_rows),
        ),
        Err(err) => build_error_frame_lossy(cid, &crate::api::client_facing_message(&err)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{policies::Policy, store::PrincipalRef, AuthConfig, UserAttributes, UserId};
    use reddb_types::Value;
    use reddb_wire::query_with_params::{
        encode_query_with_params, encode_query_with_params_request, QueryWithParamsOptions,
    };
    use reddb_wire::redwire::operations::{
        decode_delete_ok_affected, decode_get_result_payload, decode_query_result_payload,
        encode_key_payload,
    };
    use reddb_wire::redwire::{
        build_auth_response_frame, build_bulk_insert_frame, build_client_hello_frame,
        build_client_hello_frame_with_read_only, build_delete_frame, build_get_frame,
        build_query_frame, build_query_with_params_frame, build_request_frame, build_stream_frame,
        decode_bulk_ok_payload, encode_queue_ack, encode_queue_push, encode_queue_subscribe,
        encode_typed_insert, AuthOk, BinaryQueuePayload, BinaryQueueSide, HelloAck,
        QueueAckRequest, QueuePushRequest, QueueSubscribeRequest, TypedInsertField,
        TypedInsertRequest,
    };
    use std::cell::Cell;
    use std::time::Duration;
    fn all_message_kinds() -> Vec<MessageKind> {
        (u8::MIN..=u8::MAX)
            .filter_map(MessageKind::from_u8)
            .collect()
    }
    fn json_body(frame: &Frame) -> JsonValue {
        serde_json::from_slice(&frame.payload).unwrap()
    }
    fn body_str(frame: &Frame) -> String {
        String::from_utf8_lossy(&frame.payload).into_owned()
    }
    fn bulk_json(rt: &RedDBRuntime, cid: u64, body: &[u8], expected: MessageKind) -> JsonValue {
        let reply = run_insert_dispatch(rt, &bulk_insert_frame(cid, body.to_vec()));
        assert_eq!(reply.kind, expected);
        json_body(&reply)
    }
    fn qwp_raw(sql: &str) -> Vec<u8> {
        let mut p = Vec::with_capacity(4 + sql.len() + 4);
        p.extend_from_slice(&(sql.len() as u32).to_le_bytes());
        p.extend_from_slice(sql.as_bytes());
        p.extend_from_slice(&0u32.to_le_bytes());
        p
    }
    fn qwp_frame(
        cid: u64,
        sql: &str,
        params: &[RedWireParamValue],
        opts: Option<&QueryWithParamsOptions>,
    ) -> Frame {
        let payload = match opts {
            Some(o) => encode_query_with_params_request(sql, params, o).unwrap(),
            None => encode_query_with_params(sql, params).unwrap(),
        };
        build_query_with_params_frame(cid, payload).unwrap()
    }
    fn qwp_policy_reply(rt: &RedDBRuntime, cid: u64, sql: &str, policy: &str) -> Frame {
        let opts = QueryWithParamsOptions {
            commit_policy: Some(policy.into()),
            ..Default::default()
        };
        run_query_with_params(
            rt,
            &PreparedRegistry::new(),
            &qwp_frame(cid, sql, &[], Some(&opts)),
        )
    }
    fn primary_quorum_runtime() -> RedDBRuntime {
        RedDBRuntime::with_options(
            crate::api::RedDBOptions::in_memory().with_replication(
                crate::replication::ReplicationConfig::primary()
                    .with_quorum(crate::replication::QuorumConfig::sync(1)),
            ),
        )
        .unwrap()
    }
    struct TestClient {
        io: tokio::io::DuplexStream,
        task: tokio::task::JoinHandle<io::Result<()>>,
    }
    impl TestClient {
        fn spawn(
            rt: Arc<RedDBRuntime>,
            auth: Option<Arc<AuthStore>>,
            oauth: Option<Arc<crate::auth::oauth::OAuthValidator>>,
            peer: Option<std::net::IpAddr>,
            buf: usize,
        ) -> Self {
            let (server_io, io) = tokio::io::duplex(buf);
            let task = tokio::spawn(crate::wire::admission::with_connection_peer(
                peer,
                async move { handle_session(server_io, rt, auth, oauth).await },
            ));
            Self { io, task }
        }
        async fn send(&mut self, frame: &Frame) {
            self.io.write_all(&encode_frame(frame)).await.unwrap();
        }
        async fn recv(&mut self) -> Frame {
            read_frame_async(&mut self.io).await.unwrap()
        }
        async fn handshake(
            &mut self,
            method: &str,
            features: u32,
            name: Option<&str>,
            ro: bool,
            auth_payload: Vec<u8>,
        ) -> (Frame, Frame) {
            self.io.write_all(&[1u8]).await.unwrap();
            let hello = if ro {
                build_client_hello_frame_with_read_only(1, [method], features, name, true).unwrap()
            } else {
                build_client_hello_frame(1, [method], features, name).unwrap()
            };
            self.send(&hello).await;
            let ack = self.recv().await;
            assert_eq!(ack.kind, MessageKind::HelloAck);
            self.send(&build_auth_response_frame(2, auth_payload).unwrap())
                .await;
            (ack, self.recv().await)
        }
        async fn connect_anon(
            rt: Arc<RedDBRuntime>,
            features: u32,
            name: &str,
            ro: bool,
        ) -> (Self, Frame, Frame) {
            let mut c = Self::spawn(rt, None, None, None, 64 * 1024);
            let (ack, ok) = c
                .handshake("anonymous", features, Some(name), ro, b"{}".to_vec())
                .await;
            assert_eq!(ok.kind, MessageKind::AuthOk);
            (c, ack, ok)
        }
        async fn connect_bearer(
            rt: Arc<RedDBRuntime>,
            auth: Arc<AuthStore>,
            peer: Option<std::net::IpAddr>,
            token: &str,
        ) -> Self {
            let mut c = Self::spawn(rt, Some(auth), None, peer, 64 * 1024);
            let payload = reddb_wire::redwire::handshake::build_auth_response_bearer_payload(token);
            let (_, ok) = c.handshake("bearer", 0, None, false, payload).await;
            assert_eq!(ok.kind, MessageKind::AuthOk);
            c
        }
        async fn rpc(&mut self, cid: u64, kind: MessageKind, payload: Vec<u8>) -> Frame {
            self.send(&build_request_frame(cid, kind, payload).unwrap())
                .await;
            self.recv().await
        }
        async fn query(&mut self, cid: u64, sql: &str) -> Frame {
            self.rpc(cid, MessageKind::Query, sql.as_bytes().to_vec())
                .await
        }
        async fn ok_query(&mut self, cid: u64, sql: &str) {
            assert_eq!(self.query(cid, sql).await.kind, MessageKind::Result);
        }
        async fn finish(self) {
            drop(self.io);
            let _ = self.task.await.unwrap();
        }
        async fn close(mut self, cid: u64) {
            self.send(&build_request_frame(cid, MessageKind::Bye, Vec::new()).unwrap())
                .await;
            let _ = read_frame_async(&mut self.io).await;
            self.task.await.unwrap().unwrap();
        }
    }
    async fn assert_queue_err(max_q: usize, timeout_ms: u64, code: &str) {
        let rt = RedDBRuntime::mem();
        rt.configure_execution_admission(1, max_q, timeout_ms);
        let active = rt.execution_admission().acquire().await.unwrap();
        assert_eq!(
            redwire_execution_permit(&rt, false)
                .await
                .unwrap_err()
                .code(),
            code
        );
        drop(active);
    }
    #[tokio::test]
    async fn redwire_execution_refuses_when_shared_runtime_queue_is_full() {
        assert_queue_err(0, 100, "execution_queue_full").await;
    }
    #[tokio::test]
    async fn redwire_execution_reports_queue_deadline_separately() {
        assert_queue_err(1, 1, "execution_queue_timeout").await;
    }
    #[test]
    fn every_redwire_frame_kind_resolves_to_a_catalog_command() {
        let catalog = crate::server::discovered_route_catalog();
        for kind in all_message_kinds() {
            if let Some(command_id) = redwire_command_id(kind) {
                assert!(catalog.command(command_id).is_some());
            }
        }
    }
    #[test]
    fn command_coverage_matrix_reports_redwire_bindings() {
        let matrix = crate::server::route_catalog::render_command_coverage_matrix(
            crate::server::discovered_route_catalog(),
        );
        assert!(
            matrix.contains("| command | auth requirement | HTTP | gRPC | MCP | stdio | RedWire |")
        );
        for (command, expected) in [
            ("query.execute", "served"),
            ("catalog.snapshot", "undeclared"),
        ] {
            let row = matrix
                .lines()
                .find(|line| line.starts_with(&format!("| {command} |")))
                .unwrap();
            assert_eq!(row.rsplit('|').nth(1).map(str::trim), Some(expected));
        }
    }
    struct DenyAndCountPolicy(Cell<usize>);
    impl CommandPolicyEngine for DenyAndCountPolicy {
        fn allows(&self, _ctx: &OperationContext, _command: &CommandSpec) -> bool {
            self.0.set(self.0.get() + 1);
            false
        }
    }
    #[test]
    fn redwire_dispatch_consults_catalog_authorization() {
        let policy = DenyAndCountPolicy(Cell::new(0));
        let ctx = OperationContext::read_only("redwire-auth-test").with_principal("reader");
        let error = authorize_redwire_frame(&ctx, MessageKind::Query, &policy).unwrap_err();
        assert_eq!(policy.0.get(), 1);
        assert_eq!(
            error,
            CommandAuthorizationError::Denied {
                command_id: "query.execute"
            }
        );
    }
    #[test]
    fn redwire_local_admission_enforces_expiry_and_connection_limit() {
        let store = Arc::new(AuthStore::new(AuthConfig::strict()));
        store.create_user("alice", "secret", Role::Read).unwrap();
        let id = UserId::platform("alice");
        store
            .set_user_attributes(
                &id,
                UserAttributes {
                    valid_until: Some(1),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(acquire_local_connection_lease(Some(&store), None, "alice").is_err());
        store
            .set_user_attributes(
                &id,
                UserAttributes {
                    connection_limit: Some(1),
                    ..Default::default()
                },
            )
            .unwrap();
        let first = acquire_local_connection_lease(Some(&store), None, "alice")
            .unwrap()
            .unwrap();
        assert!(acquire_local_connection_lease(Some(&store), None, "alice").is_err());
        drop(first);
        assert!(acquire_local_connection_lease(Some(&store), None, "alice")
            .unwrap()
            .is_some());
    }
    #[test]
    fn redwire_query_uses_operation_context_tenant_for_rls() {
        exec_ctx::clear_current_tenant();
        exec_ctx::clear_current_auth_identity();
        let runtime = RedDBRuntime::mem();
        let prepared = PreparedRegistry::new();
        runtime.exec("CREATE TABLE docs (id INT, tenant_id TEXT)");
        runtime.exec(
            "INSERT INTO docs (id, tenant_id) VALUES (1, 'acme'), (2, 'acme'), (3, 'globex')",
        );
        runtime.exec(
            "CREATE POLICY tenant_read ON docs FOR SELECT USING (tenant_id = CURRENT_TENANT())",
        );
        runtime.exec("ALTER TABLE docs ENABLE ROW LEVEL SECURITY");
        let frame = qwp_frame(7, "SELECT id FROM docs", &[], None);
        let visible_rows = |tenant: &str| {
            let ctx = OperationContextFactory::build(OperationContextInput {
                request_id: Some(format!("redwire-rls-{tenant}")),
                principal: Some("reader".into()),
                tenant: Some(tenant.to_string()),
                ..Default::default()
            });
            let reply = execute_with_redwire_context(&ctx, Role::Read, || {
                run_query_with_params(&runtime, &prepared, &frame)
            });
            assert_eq!(reply.kind, MessageKind::Result);
            json_body(&reply)["result"]["records"]
                .as_array()
                .map_or(0, |a| a.len())
        };
        assert_eq!(visible_rows("acme"), 2);
        assert_eq!(visible_rows("globex"), 1);
        assert!(exec_ctx::current_tenant().is_none());
        assert!(exec_ctx::current_auth_identity().is_none());
    }
    fn temp_data_path(name: &str) -> std::path::PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "reddb-redwire-{name}-{}-{}.rdb",
            std::process::id(),
            crate::utils::now_unix_millis()
        ));
        let _ = std::fs::remove_file(&path);
        path
    }
    fn bulk_insert_frame(correlation_id: u64, payload: Vec<u8>) -> Frame {
        build_bulk_insert_frame(correlation_id, payload).unwrap()
    }
    fn typed_insert_frame(
        cid: u64,
        collection: &str,
        fields: Vec<(&str, RedWireParamValue)>,
    ) -> Frame {
        let payload = encode_typed_insert(&TypedInsertRequest {
            collection: collection.to_string(),
            fields: fields
                .into_iter()
                .map(|(n, v)| TypedInsertField {
                    name: n.to_string(),
                    value: v,
                })
                .collect(),
        })
        .unwrap();
        build_request_frame(cid, MessageKind::TypedInsert, payload).unwrap()
    }
    #[test]
    fn redwire_typed_insert_preserves_types_and_contract_defaults() {
        let runtime = RedDBRuntime::mem();
        runtime.exec("CREATE TABLE redwire_typed_users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, active BOOLEAN DEFAULT = true)");
        let frame = typed_insert_frame(
            40,
            "redwire_typed_users",
            vec![
                ("id", RedWireParamValue::Int(7)),
                ("name", RedWireParamValue::Text("Ada".into())),
            ],
        );
        let reply = run_typed_insert(&runtime, &frame);
        assert_eq!(reply.kind, MessageKind::BulkOk);
        let result = decode_bulk_ok_payload(&reply.payload).unwrap();
        assert_eq!((result.affected, result.rids.len()), (1, 1));
        let selected =
            runtime.exec("SELECT id, name, active FROM redwire_typed_users WHERE id = 7");
        assert_eq!(selected.result.records.len(), 1);
        let row = &selected.result.records[0];
        assert_eq!(row.get("id"), Some(&Value::Integer(7)));
        assert_eq!(row.get("name"), Some(&Value::text("Ada")));
        assert_eq!(row.get("active"), Some(&Value::Boolean(true)));
    }
    #[test]
    fn redwire_json_v1_reaches_storage_from_queries_and_typed_inserts() {
        let runtime = RedDBRuntime::mem();
        runtime.exec("CREATE TABLE json_v1 (id INTEGER PRIMARY KEY, body JSON)");
        let prepared = PreparedRegistry::new();
        let query = |raw: &[u8]| {
            let f = qwp_frame(
                1,
                "INSERT INTO json_v1 (id, body) VALUES (1, $1)",
                &[RedWireParamValue::Json(raw.to_vec())],
                None,
            );
            run_query_with_params(&runtime, &prepared, &f)
        };
        let bad = query(br#"{"key":1,"\u006bey":2}"#);
        assert_eq!(bad.kind, MessageKind::Error);
        assert!(body_str(&bad).contains("duplicate"));
        assert_eq!(
            query(br#"{ "z": [3,2,1], "a": 9007199254740993 }"#).kind,
            MessageKind::Result
        );
        let typed = typed_insert_frame(
            2,
            "json_v1",
            vec![
                ("id", RedWireParamValue::Int(2)),
                (
                    "body",
                    RedWireParamValue::Json(
                        br#"{"\u0061":9007199254740993, "z":[3, 2, 1]}"#.to_vec(),
                    ),
                ),
            ],
        );
        assert_eq!(run_typed_insert(&runtime, &typed).kind, MessageKind::BulkOk);
        runtime.exec(
            r#"INSERT INTO json_v1 (id, body) VALUES (3, {"z":[3,2,1],"a":9007199254740993})"#,
        );
        let rows = runtime.exec("SELECT body FROM json_v1");
        assert_eq!(rows.result.records.len(), 3);
        let expected = Value::Json(br#"{"a":9007199254740993,"z":[3,2,1]}"#.to_vec());
        for row in &rows.result.records {
            assert_eq!(row.get("body"), Some(&expected));
        }
    }
    #[test]
    fn redwire_typed_insert_rejects_invalid_json_before_write() {
        let runtime = RedDBRuntime::mem();
        runtime.exec("CREATE TABLE redwire_typed_json (id INTEGER PRIMARY KEY, body JSON)");
        let frame = typed_insert_frame(
            41,
            "redwire_typed_json",
            vec![
                ("id", RedWireParamValue::Int(1)),
                ("body", RedWireParamValue::Json(b"{".to_vec())),
            ],
        );
        let reply = run_typed_insert(&runtime, &frame);
        assert_eq!(reply.kind, MessageKind::Error);
        assert!(body_str(&reply).contains("invalid JSON"));
        assert!(runtime
            .exec("SELECT id FROM redwire_typed_json")
            .result
            .records
            .is_empty());
    }
    #[test]
    fn redwire_typed_insert_participates_in_connection_transaction() {
        let runtime = RedDBRuntime::mem();
        let prepared = PreparedRegistry::new();
        runtime.exec("CREATE TABLE redwire_typed_tx (id INTEGER PRIMARY KEY)");
        let ctx = OperationContextFactory::build(OperationContextInput {
            request_id: Some("redwire-typed-tx".into()),
            connection_id: Some(77),
            ..Default::default()
        });
        let begin = build_query_frame(42, "BEGIN").unwrap();
        let insert = typed_insert_frame(
            43,
            "redwire_typed_tx",
            vec![("id", RedWireParamValue::Int(9))],
        );
        let rollback = build_query_frame(44, "ROLLBACK").unwrap();
        execute_with_redwire_context(&ctx, Role::Read, || {
            assert_eq!(
                run_query(&runtime, &prepared, &begin).kind,
                MessageKind::Result
            );
        });
        execute_with_redwire_context(&ctx, Role::Read, || {
            assert_eq!(
                run_typed_insert(&runtime, &insert).kind,
                MessageKind::BulkOk
            );
        });
        execute_with_redwire_context(&ctx, Role::Read, || {
            assert_eq!(
                run_query(&runtime, &prepared, &rollback).kind,
                MessageKind::Result
            );
        });
        assert!(runtime
            .exec("SELECT id FROM redwire_typed_tx")
            .result
            .records
            .is_empty());
    }
    fn create_graph_collection(runtime: &RedDBRuntime, name: &str) {
        let db = runtime.db();
        db.store().create_collection(name).unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        db.save_collection_contract(crate::physical::CollectionContract {
            name: name.to_string(),
            declared_model: crate::catalog::CollectionModel::GRAPH,
            schema_mode: crate::catalog::SchemaMode::Dynamic,
            origin: crate::physical::ContractOrigin::Explicit,
            version: 1,
            created_at_unix_ms: now,
            updated_at_unix_ms: now,
            vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
            ..Default::default()
        })
        .unwrap();
    }
    #[test]
    fn magic_byte_is_0xfe() {
        assert_eq!(REDWIRE_MAGIC, 0xFE);
    }
    #[test]
    fn bulk_graph_redwire_and_stdio_return_the_same_mixed_ids() {
        let wire = RedDBRuntime::mem();
        let stdio = Arc::new(RedDBRuntime::mem());
        for runtime in [&wire, stdio.as_ref()] {
            create_graph_collection(runtime, "network");
        }
        let params = r#"{"collection":"network","payloads":[{"label":"Host","name":"app"},{"label":"Host","fields":{"name":"db"}},{"label":"connects","from":1,"to":2,"weight":0.5,"role":"primary"}]}"#;
        let body = bulk_json(&wire, 7, params.as_bytes(), MessageKind::BulkOk);
        let mut session = crate::rpc_stdio::EmbeddedRpcSession::new(stdio);
        let (reply, _) = session.handle(&format!(
            r#"{{"jsonrpc":"2.0","id":7,"method":"bulk_insert","params":{params}}}"#
        ));
        let envelope: JsonValue = serde_json::from_str(&reply).expect("stdio reply");
        assert_eq!(body, envelope["result"]);
        assert_eq!(body["affected"].as_u64(), Some(3));
        let ids = body["ids"].as_array().expect("graph IDs");
        assert_eq!(ids.len(), 3);
        let fields = [("name", "app"), ("name", "db"), ("role", "primary")];
        for (id, (field, expected)) in ids.iter().zip(fields) {
            let id = crate::storage::EntityId::new(id.as_u64().expect("numeric graph ID"));
            let entity = wire
                .db()
                .store()
                .get("network", id)
                .expect("stored graph item");
            let item = crate::presentation::entity_json::compact_entity_json(&entity);
            assert_eq!(item["properties"][field].as_str(), Some(expected));
        }
    }
    #[test]
    fn redwire_bulk_insert_graph_rows_returns_ids() {
        let rt = RedDBRuntime::mem();
        create_graph_collection(&rt, "network");
        let node_body = bulk_json(
            &rt,
            7,
            br#"{"collection":"network","payloads":[{"label":"Host","name":"app"},{"label":"Host","name":"db"}]}"#,
            MessageKind::BulkOk,
        );
        assert_eq!(node_body["affected"].as_u64(), Some(2));
        let ids = node_body["ids"].as_array().unwrap();
        assert_eq!(ids.len(), 2);
        let (from, to) = (ids[0].as_u64().unwrap(), ids[1].as_u64().unwrap());
        let edge_json = format!(
            r#"{{"collection":"network","payloads":[{{"label":"connects","from":{from},"to":{to},"role":"primary"}}]}}"#
        );
        let edge_body = bulk_json(&rt, 8, edge_json.as_bytes(), MessageKind::BulkOk);
        assert_eq!(edge_body["affected"].as_u64(), Some(1));
        assert_eq!(edge_body["ids"].as_array().map(|a| a.len()), Some(1));
    }
    #[test]
    fn a_list_is_stored_whole_or_not_at_all() {
        let runtime = RedDBRuntime::mem();
        create_graph_collection(&runtime, "network");
        for sql in [
            "CREATE TABLE people (id INT PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE notes (a INT)",
            "CREATE UNIQUE INDEX notes_a ON notes (a) USING HASH",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        for (name, good, bad) in [
            (
                "people",
                r#"{"id":1,"name":"a"},{"id":2,"name":"b"}"#,
                r#"{"id":3,"name":null}"#,
            ),
            ("notes", r#"{"a":1},{"a":2}"#, r#"{"a":1}"#),
            (
                "network",
                r#"{"label":"Host","name":"app"},{"label":"Host","name":"db"}"#,
                r#"{"label":"x","from":1}"#,
            ),
        ] {
            let insert = |items: String| {
                let body = format!(r#"{{"collection":"{name}","payloads":[{items}]}}"#);
                run_insert_dispatch(&runtime, &bulk_insert_frame(5, body.into_bytes()))
            };
            let count = || {
                runtime
                    .execute_query(&format!("SELECT * FROM {name}"))
                    .expect(name)
                    .result
                    .records
                    .len()
            };
            assert_eq!(insert(format!("{good},{bad}")).kind, MessageKind::Error);
            assert_eq!(count(), 0);
            let stored = insert(good.to_string());
            assert_eq!(
                stored.kind,
                MessageKind::BulkOk,
                "{name}: {}",
                String::from_utf8_lossy(&stored.payload)
            );
            assert_eq!(count(), 2);
        }
    }
    #[test]
    fn bulk_insert_dispatch_surfaces_row_ids() {
        let rt = RedDBRuntime::mem();
        let body = bulk_json(
            &rt,
            9,
            br#"{"collection":"rows_rid","payload":{"name":"eve"}}"#,
            MessageKind::BulkOk,
        );
        assert_eq!(body["affected"].as_u64(), Some(1));
        assert!(body["id"].as_u64().is_some());
        let body = bulk_json(
            &rt,
            10,
            br#"{"collection":"rows_rid","payloads":[{"name":"a"},{"name":"b"}]}"#,
            MessageKind::BulkOk,
        );
        assert_eq!(body["affected"].as_u64(), Some(2));
        let ids: Vec<u64> = body["ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i.as_u64().unwrap())
            .collect();
        assert_eq!(ids.len(), 2);
        assert_ne!(ids[0], ids[1]);
    }
    #[test]
    fn get_and_delete_dispatch_address_rows_by_rid() {
        let rt = RedDBRuntime::mem();
        let body = bulk_json(
            &rt,
            11,
            br#"{"collection":"rows_rid_del","payload":{"name":"k"}}"#,
            MessageKind::BulkOk,
        );
        let rid = body["id"].as_u64().unwrap().to_string();
        let get_found = |cid, id: &str| {
            let reply = run_get(
                &rt,
                &build_get_frame(cid, encode_key_payload("rows_rid_del", id)).unwrap(),
            );
            assert_eq!(reply.kind, MessageKind::Result);
            decode_get_result_payload(&reply.payload)
                .unwrap()
                .get("found")
                .and_then(|v| v.as_bool())
        };
        assert_eq!(get_found(12, &rid), Some(true));
        for id in ["1 OR 1=1", "'1'", "rid_that_does_not_exist"] {
            assert_eq!(get_found(13, id), Some(false));
            let r = run_delete(
                &rt,
                &build_delete_frame(13, encode_key_payload("rows_rid_del", id)).unwrap(),
            );
            assert_eq!(r.kind, MessageKind::DeleteOk);
            assert_eq!(decode_delete_ok_affected(&r.payload).unwrap(), 0);
        }
        let bad =
            build_delete_frame(13, encode_key_payload("rows_rid_del WHERE 1=1 --", &rid)).unwrap();
        assert_eq!(run_delete(&rt, &bad).kind, MessageKind::Error);
        let del = build_delete_frame(14, encode_key_payload("rows_rid_del", &rid)).unwrap();
        for expected in [1, 0] {
            let r = run_delete(&rt, &del);
            assert_eq!(r.kind, MessageKind::DeleteOk);
            assert_eq!(decode_delete_ok_affected(&r.payload).unwrap(), expected);
        }
    }
    #[test]
    fn redwire_query_with_params_preserves_json_columns() {
        let rt = RedDBRuntime::mem();
        rt.exec("KV PUT proj.a.b.c.d = 12");
        rt.exec("KV PUT proj.a.b.e = 'x'");
        let reply = run_query_with_params(
            &rt,
            &PreparedRegistry::new(),
            &qwp_frame(99, "LIST KV proj AS JSON", &[], None),
        );
        assert_eq!(reply.kind, MessageKind::Result);
        let body = json_body(&reply);
        let value = &body["result"]["records"].as_array().unwrap()[0]["values"]["value"];
        assert_eq!(value["a"]["b"]["c"]["d"].as_f64(), Some(12.0));
        assert_eq!(value["a"]["b"]["e"].as_str(), Some("x"));
    }
    #[test]
    fn redwire_query_replies_summary_and_query_with_params_replies_full_envelope() {
        let rt = RedDBRuntime::mem();
        let prep = PreparedRegistry::new();
        let qr = run_query(
            &rt,
            &prep,
            &build_query_frame(98, "SELECT 7 AS value").unwrap(),
        );
        assert_eq!(qr.kind, MessageKind::Result);
        let summary = decode_query_result_payload(&qr.payload).unwrap();
        assert_eq!(
            summary.get("statement").and_then(|v| v.as_str()),
            Some("select")
        );
        assert_eq!(summary.get("affected").and_then(|v| v.as_u64()), Some(0));
        assert!(summary.get("result").is_none());
        let pr = run_query_with_params(
            &rt,
            &prep,
            &qwp_frame(99, "SELECT $1 AS value", &[RedWireParamValue::Int(7)], None),
        );
        assert_eq!(pr.kind, MessageKind::Result);
        assert_eq!(
            json_body(&pr)["result"]["records"].as_array().unwrap()[0]["values"]["value"].as_f64(),
            Some(7.0)
        );
    }
    #[test]
    fn cancelled_redwire_query_releases_shared_query_capacity() {
        if crate::ran_with_test_env(&[("RED_MAX_CONCURRENT_QUERIES", "1")]) {
            return;
        }
        let runtime = RedDBRuntime::mem();
        let prepared = PreparedRegistry::new();
        let query = build_query_frame(100, "SELECT 1 AS healthy").unwrap();
        let cancellation = RequestCancellation::new();
        let scope = cancellation.install();
        cancellation.cancel();
        let cancelled = run_query(&runtime, &prepared, &query);
        assert_eq!(cancelled.kind, MessageKind::Error);
        assert!(String::from_utf8_lossy(&cancelled.payload).contains("duration:query_cancelled"));
        drop(scope);
        assert_eq!(
            run_query(&runtime, &prepared, &query).kind,
            MessageKind::Result
        );
    }
    #[test]
    fn redwire_prepared_requests_use_connection_registry_guards() {
        let runtime = RedDBRuntime::mem();
        runtime.exec("CREATE TABLE redwire_prepared (id INTEGER)");
        runtime.exec("INSERT INTO redwire_prepared (id) VALUES (7)");
        let mut first = listener::PreparedStatements::default();
        let second = listener::PreparedStatements::default();
        let prepare_payload = reddb_wire::redwire::encode_prepare_payload(
            41,
            "SELECT * FROM redwire_prepared WHERE id = 7",
        )
        .unwrap();
        let prepared = rewrap_length_prefixed_handler_response(
            &listener::handle_prepare(&runtime, &prepare_payload, &mut first),
            100,
        );
        assert_eq!(prepared.kind, MessageKind::PreparedOk);
        assert_eq!(
            u16::from_le_bytes([prepared.payload[4], prepared.payload[5]]),
            1
        );
        let execute_payload = reddb_wire::redwire::encode_execute_prepared_payload(
            41,
            &[reddb_wire::legacy::WireValue::I64(7)],
        )
        .unwrap();
        let exec_on = |stmts: &listener::PreparedStatements, cid| {
            rewrap_length_prefixed_handler_response(
                &listener::handle_execute_prepared(&runtime, &execute_payload, stmts),
                cid,
            )
        };
        assert_eq!(exec_on(&first, 101).kind, MessageKind::Result);
        let wrong = exec_on(&second, 102);
        assert_eq!(wrong.kind, MessageKind::Error);
        assert!(String::from_utf8_lossy(&wrong.payload).contains("unknown prepared stmt_id"));
        runtime.exec("CREATE TABLE redwire_prepared_epoch (id INTEGER)");
        assert_eq!(exec_on(&first, 103).kind, MessageKind::Result);
        first.registry().disable();
        let disabled = exec_on(&first, 104);
        assert_eq!(disabled.kind, MessageKind::Error);
        assert_eq!(
            String::from_utf8_lossy(&disabled.payload),
            "prepared statements disabled"
        );
    }
    #[test]
    fn redwire_query_with_params_request_policy_strengthens_to_ack_n() {
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "local"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
            ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
        ]) {
            return;
        }
        let data_path = temp_data_path("request-ack-n");
        let rt = RedDBRuntime::with_options(
            crate::api::RedDBOptions::persistent(&data_path)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .unwrap();
        let reply = qwp_policy_reply(
            &rt,
            100,
            "INSERT INTO redwire_request_ack (id, name) VALUES (1, 'alpha')",
            "ack_n=1",
        );
        assert_eq!(reply.kind, MessageKind::Error);
        let body = body_str(&reply);
        assert!(body.contains("commit_uncertain: ") && body.contains("is stored on this server"));
        let _ = std::fs::remove_file(data_path);
    }
    #[test]
    fn redwire_query_with_params_rejects_request_policy_below_floor() {
        if crate::ran_with_test_env(&[("RED_PRIMARY_COMMIT_POLICY", "quorum")]) {
            return;
        }
        let rt = primary_quorum_runtime();
        rt.exec("CREATE TABLE redwire_request_floor (id INTEGER, name TEXT)");
        let reply = qwp_policy_reply(
            &rt,
            101,
            "INSERT INTO redwire_request_floor (id, name) VALUES (1, 'alpha')",
            "local",
        );
        assert_eq!(reply.kind, MessageKind::Error);
        assert!(body_str(&reply).contains("COMMIT_POLICY_BELOW_FLOOR"));
        assert!(rt
            .exec("SELECT id FROM redwire_request_floor")
            .result
            .records
            .is_empty());
    }
    #[test]
    fn redwire_query_with_params_read_ignores_request_policy_below_floor() {
        if crate::ran_with_test_env(&[("RED_PRIMARY_COMMIT_POLICY", "quorum")]) {
            return;
        }
        let rt = primary_quorum_runtime();
        rt.exec("CREATE TABLE redwire_request_read (id INTEGER)");
        rt.exec("INSERT INTO redwire_request_read (id) VALUES (1)");
        assert_eq!(
            qwp_policy_reply(&rt, 102, "SELECT id FROM redwire_request_read", "local").kind,
            MessageKind::Result
        );
    }
    #[test]
    fn redwire_query_with_params_rqp2_returns_zero_json_binary_result() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE rqp2_items (id BIGINT PRIMARY KEY, amount BIGINT)");
        rt.exec("INSERT INTO rqp2_items (id, amount) VALUES (7, 999)");
        let opts = QueryWithParamsOptions::default().with_binary_result(true);
        let reply = run_query_with_params(
            &rt,
            &PreparedRegistry::new(),
            &qwp_frame(
                200,
                "SELECT id, amount FROM rqp2_items WHERE id = $1",
                &[RedWireParamValue::Int(7)],
                Some(&opts),
            ),
        );
        assert_eq!(reply.kind, MessageKind::Result);
        assert_ne!(reply.payload.first().copied(), Some(b'{'));
        assert_eq!(u16::from_le_bytes([reply.payload[0], reply.payload[1]]), 2);
    }
    #[test]
    fn redwire_batch_insert_happy_path_returns_bulkok_with_count() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE events_587_ok (id INTEGER, name TEXT)");
        let body = bulk_json(
            &rt,
            100,
            br#"{"collection":"events_587_ok","idempotency_key":"k-ok","payloads":[{"fields":{"id":1,"name":"a"}},{"fields":{"id":2,"name":"b"}},{"fields":{"id":3,"name":"c"}}]}"#,
            MessageKind::BulkOk,
        );
        assert_eq!(
            (body["ok"].as_bool(), body["count"].as_u64()),
            (Some(true), Some(3))
        );
        let names: Vec<String> = rt
            .exec("SELECT name FROM events_587_ok ORDER BY id ASC")
            .result
            .records
            .iter()
            .filter_map(|r| match r.get("name") {
                Some(Value::Text(s)) => Some(s.to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(names, vec!["a", "b", "c"]);
    }
    #[test]
    fn redwire_batch_insert_row_failure_rolls_back_with_row_index() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE events_587_rollback (id INTEGER, name TEXT)");
        let body = bulk_json(
            &rt,
            101,
            br#"{"collection":"events_587_rollback","idempotency_key":"k-rollback","payloads":[{"fields":{"id":1,"name":"a"}},{"not_fields":{"id":2}},{"fields":{"id":3,"name":"c"}}]}"#,
            MessageKind::Error,
        );
        assert_eq!(body["ok"].as_bool(), Some(false));
        assert_eq!(body["code"].as_str(), Some("RowParseFailure"));
        assert_eq!(body["row_index"].as_u64(), Some(1));
        assert!(rt
            .exec("SELECT name FROM events_587_rollback")
            .result
            .records
            .is_empty());
    }
    #[test]
    fn redwire_batch_insert_idempotency_key_replays_committed_result() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE events_587_dedup (id INTEGER, name TEXT)");
        let key = format!(
            "redwire-587-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let send = |cid, id, name| {
            let body = format!(
                r#"{{"collection":"events_587_dedup","idempotency_key":"{key}","payloads":[{{"fields":{{"id":{id},"name":"{name}"}}}}]}}"#
            );
            run_insert_dispatch(&rt, &bulk_insert_frame(cid, body.into_bytes()))
        };
        let (r1, r2) = (send(200, 1, "first"), send(201, 2, "second"));
        assert_eq!(
            (r1.kind, r2.kind),
            (MessageKind::BulkOk, MessageKind::BulkOk)
        );
        assert_eq!(r2.payload, r1.payload);
        assert_eq!(
            rt.exec("SELECT name FROM events_587_dedup")
                .result
                .records
                .len(),
            1
        );
    }
    #[test]
    fn redwire_batch_insert_schema_validation_rejects_unknown_field() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE events_587_schema (event_name TEXT, payload TEXT)");
        crate::runtime::analytics_schema_registry::register(
            rt.db().store().as_ref(),
            "click_587",
            r#"{"type":"object","properties":{"url":{"type":"string"}},"required":["url"]}"#,
        )
        .unwrap();
        let body = bulk_json(
            &rt,
            400,
            br#"{"collection":"events_587_schema","idempotency_key":"k-schema","payloads":[{"fields":{"event_name":"click_587","payload":"{\"url\":\"/a\"}"}},{"fields":{"event_name":"click_587","payload":"{\"url\":\"/b\",\"extra\":1}"}}]}"#,
            MessageKind::Error,
        );
        assert_eq!(body["code"].as_str(), Some("RowSchemaRejected"));
        assert_eq!(body["row_index"].as_u64(), Some(1));
        assert!(rt
            .exec("SELECT event_name FROM events_587_schema")
            .result
            .records
            .is_empty());
    }
    #[test]
    fn redwire_batch_insert_oversize_returns_error_before_storage() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE events_587_oversize (id INTEGER, name TEXT)");
        let payloads: Vec<String> = (0..=10_000)
            .map(|i| format!(r#"{{"fields":{{"id":{i},"name":"x"}}}}"#))
            .collect();
        let body = format!(
            r#"{{"collection":"events_587_oversize","idempotency_key":"k-oversize-587","payloads":[{}]}}"#,
            payloads.join(",")
        );
        let resp = bulk_json(&rt, 500, body.as_bytes(), MessageKind::Error);
        assert_eq!(resp["code"].as_str(), Some("BatchTooLarge"));
        assert!(rt
            .exec("SELECT name FROM events_587_oversize")
            .result
            .records
            .is_empty());
    }
    async fn redwire_scram_login(
        runtime: Arc<RedDBRuntime>,
        store: Arc<AuthStore>,
        peer: std::net::IpAddr,
        username: &str,
        password: &str,
    ) -> Result<bool, String> {
        use reddb_wire::redwire::scram::{ScramClientHandshake, ScramClientOutput};
        let mut c = TestClient::spawn(runtime, Some(store), None, Some(peer), 64 * 1024);
        c.io.write_all(&[1u8]).await.unwrap();
        c.send(&build_client_hello_frame(1, ["scram-sha-256"], 0, None).unwrap())
            .await;
        assert_eq!(c.recv().await.kind, MessageKind::HelloAck);
        let mut scram = ScramClientHandshake::new(username, password, "clientnonce").unwrap();
        let ScramClientOutput::Response(first) = scram.start().unwrap() else {
            panic!();
        };
        c.send(&build_auth_response_frame(2, first).unwrap()).await;
        let challenge = c.recv().await;
        if challenge.kind == MessageKind::AuthFail {
            c.finish().await;
            return Err(String::from_utf8_lossy(&challenge.payload).into_owned());
        }
        assert_eq!(challenge.kind, MessageKind::AuthRequest);
        let ScramClientOutput::Response(last) =
            scram.step(challenge.kind, &challenge.payload).unwrap()
        else {
            panic!();
        };
        c.send(&build_auth_response_frame(3, last).unwrap()).await;
        let outcome = c.recv().await;
        c.finish().await;
        Ok(outcome.kind == MessageKind::AuthOk)
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b172_redwire_policies_use_the_connection_address() {
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE b172 (id INT, note TEXT)");
        rt.exec("INSERT INTO b172 (id, note) VALUES (1, 'canary')");
        auth.create_user("alice", "secret", Role::Write).unwrap();
        auth.put_policy(
            Policy::from_json_str(
                r#"{"id":"net","version":1,"statements":[
                {"effect":"allow","actions":["*"],"resources":["*"]},
                {"effect":"deny","actions":["select"],"resources":["table:b172"],
                 "condition":{"source_ip":["127.0.0.2"]}}]}"#,
            )
            .unwrap(),
        )
        .unwrap();
        auth.attach_policy(PrincipalRef::User(UserId::platform("alice")), "net")
            .unwrap();
        rt.set_auth_store(Arc::clone(&auth));
        let token = auth.authenticate("alice", "secret").unwrap().token;
        let rt = Arc::new(rt);
        for (peer, allowed) in [
            (Some("127.0.0.1"), true),
            (Some("127.0.0.2"), false),
            (None, false),
            (Some("127.0.0.1"), true),
        ] {
            let mut c = TestClient::connect_bearer(
                Arc::clone(&rt),
                Arc::clone(&auth),
                peer.map(|ip| ip.parse().unwrap()),
                &token,
            )
            .await;
            let sql = b"SELECT note FROM b172".to_vec();
            for (cid, kind, payload) in [
                (3, MessageKind::Query, sql.clone()),
                (4, MessageKind::QueryBinary, sql.clone()),
                (
                    5,
                    MessageKind::Get,
                    br#"{"collection":"b172","id":"1"}"#.to_vec(),
                ),
                (6, MessageKind::Query, sql),
            ] {
                let reply = c.rpc(cid, kind, payload).await;
                let body = body_str(&reply);
                if kind == MessageKind::Get {
                    assert!(allowed || !body.contains("canary"));
                } else {
                    assert_eq!(reply.kind != MessageKind::Error, allowed);
                    if kind == MessageKind::QueryBinary {
                        assert_eq!(body.contains("canary"), allowed);
                    }
                }
            }
            c.finish().await;
        }
    }
    async fn login_and_query(
        runtime: &Arc<RedDBRuntime>,
        auth: Option<&Arc<AuthStore>>,
        oauth: Option<&Arc<crate::auth::oauth::OAuthValidator>>,
        method: &str,
        response: Vec<u8>,
        sql: &str,
    ) -> Vec<Frame> {
        let mut c = TestClient::spawn(
            Arc::clone(runtime),
            auth.cloned(),
            oauth.cloned(),
            None,
            64 * 1024,
        );
        let (_, login) = c.handshake(method, 0, None, false, response).await;
        if login.kind != MessageKind::AuthOk {
            c.finish().await;
            return vec![login];
        }
        let mut replies = Vec::new();
        for (cid, kind, payload) in [
            (3, MessageKind::QueryBinary, sql.as_bytes().to_vec()),
            (
                4,
                MessageKind::Get,
                br#"{"collection":"open","id":"1"}"#.to_vec(),
            ),
            (5, MessageKind::QueryBinary, sql.as_bytes().to_vec()),
        ] {
            let reply = c.rpc(cid, kind, payload).await;
            if kind == MessageKind::QueryBinary {
                replies.push(reply);
            }
        }
        c.finish().await;
        replies
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_logged_in_user_named_anonymous_runs_as_that_user() {
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        auth.put_policy(
            Policy::from_json_str(
                r#"{"id":"open","version":1,"statements":[
                {"effect":"allow","actions":["select"],"resources":["database:*","table:open"]}]}"#,
            )
            .unwrap(),
        )
        .unwrap();
        auth.attach_policy(PrincipalRef::User(UserId::platform("anonymous")), "open")
            .unwrap();
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        let runtime = RedDBRuntime::mem();
        for sql in [
            "CREATE TABLE open (id INT, note TEXT)",
            "INSERT INTO open (id, note) VALUES (1, 'free')",
            "CREATE TABLE closed (id INT, note TEXT)",
            "INSERT INTO closed (id, note) VALUES (1, 'canary')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        runtime.set_auth_store(Arc::clone(&auth));
        let runtime = Arc::new(runtime);
        let oauth = crate::auth::oauth::OAuthValidator::with_verifier(
            crate::auth::oauth::OAuthConfig {
                enabled: true,
                issuer: "https://id.example.com".into(),
                audience: "reddb".into(),
                ..Default::default()
            },
            Box::new(|_, _, _| Ok(())),
        );
        oauth.set_jwks(vec![crate::auth::oauth::Jwk {
            kid: "k1".into(),
            alg: "RS256".into(),
            key_bytes: Vec::new(),
        }]);
        let oauth = Arc::new(oauth);
        let login = |name: &str| {
            let part = |text: String| {
                reddb_types::encoding::base64::Base64::Standard
                    .encode(text)
                    .replace('+', "-")
                    .replace('/', "_")
                    .replace('=', "")
            };
            let token = format!(
                "{}.{}.{}",
                part(r#"{"alg":"RS256","kid":"k1"}"#.into()),
                part(format!(
                    r#"{{"iss":"https://id.example.com","aud":"reddb","sub":"{name}","exp":{}}}"#,
                    crate::auth::now_ms() / 1000 + 600
                )),
                part("signature".into()),
            );
            reddb_wire::redwire::handshake::build_auth_response_oauth_jwt_payload(&token)
        };
        for (sql, allowed) in [
            ("SELECT note FROM open", true),
            ("SELECT note FROM closed", false),
            ("CREATE TABLE made_by_it (id INT)", false),
            ("WITHIN TENANT 'acme' SELECT note FROM open", false),
        ] {
            let replies = login_and_query(
                &runtime,
                Some(&auth),
                Some(&oauth),
                "oauth-jwt",
                login("anonymous"),
                sql,
            )
            .await;
            assert_eq!(replies.len(), 2);
            for reply in replies {
                let body = String::from_utf8_lossy(&reply.payload);
                assert_eq!(reply.kind != MessageKind::Error, allowed);
                assert_eq!(body.contains("free"), allowed);
            }
        }
        let refused = login_and_query(
            &runtime,
            Some(&auth),
            Some(&oauth),
            "oauth-jwt",
            login(""),
            "SELECT note FROM closed",
        )
        .await;
        assert_eq!(refused[0].kind, MessageKind::AuthFail);
        let open_rt = RedDBRuntime::mem();
        for sql in [
            "CREATE TABLE open (id INT, note TEXT)",
            "INSERT INTO open (id, note) VALUES (1, 'free')",
        ] {
            open_rt.execute_query(sql).expect(sql);
        }
        let replies = login_and_query(
            &Arc::new(open_rt),
            None,
            None,
            "anonymous",
            b"{}".to_vec(),
            "SELECT note FROM open",
        )
        .await;
        assert_eq!(replies.len(), 2);
        for reply in replies {
            assert!(String::from_utf8_lossy(&reply.payload).contains("free"));
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn redwire_closes_the_connections_of_a_changed_user() {
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        let runtime = Arc::new(RedDBRuntime::mem());
        runtime.set_auth_store(Arc::clone(&auth));
        runtime.exec("CREATE TABLE kept (id INT)");
        fn revoke_keys(store: &AuthStore) {
            for user in store.list_users() {
                for key in user.api_keys {
                    store.revoke_api_key(&key.key).unwrap();
                }
            }
        }
        let endings = crate::auth::store::LOGIN_ENDINGS
            .into_iter()
            .chain([("key revoked", revoke_keys as fn(&AuthStore))]);
        for ((ending, end_login), split) in endings.flat_map(|e| [(e, false), (e, true)]) {
            let _ = auth.delete_user("alice");
            auth.create_user("alice", "secret", Role::Write).unwrap();
            let token = auth
                .create_api_key("alice", "app", Role::Write)
                .unwrap()
                .key;
            let mut c =
                TestClient::connect_bearer(Arc::clone(&runtime), Arc::clone(&auth), None, &token)
                    .await;
            if split {
                c.rpc(
                    3,
                    MessageKind::Get,
                    br#"{"collection":"missing","id":"1"}"#.to_vec(),
                )
                .await;
            }
            for sql in ["BEGIN", "INSERT INTO kept (id) VALUES (1)"] {
                assert_eq!(c.query(4, sql).await.kind, MessageKind::Result);
            }
            end_login(&auth);
            let refused =
                tokio::time::timeout(Duration::from_secs(30), read_frame_async(&mut c.io))
                    .await
                    .unwrap_or_else(|_| panic!("{ending}"))
                    .unwrap();
            assert_eq!(refused.kind, MessageKind::Error);
            assert!(String::from_utf8_lossy(&refused.payload).contains(ACCOUNT_ENDED));
            assert!(read_frame_async(&mut c.io).await.is_err());
            c.finish().await;
            assert!(runtime
                .exec("SELECT id FROM kept")
                .result
                .records
                .is_empty());
        }
    }
    #[tokio::test]
    async fn redwire_scram_failures_ban_the_source_and_delay_the_account() {
        use crate::auth::login_guard::{
            AccountGuardConfig, LoginGuard, LoginGuardConfig, LoginGuardCounter as C,
            SourceBanConfig,
        };
        let runtime = Arc::new(RedDBRuntime::mem());
        let store = Arc::new(AuthStore::new(AuthConfig::strict()));
        store.create_user("alice", "secret", Role::Read).unwrap();
        store.create_user("bob", "secret", Role::Read).unwrap();
        store.set_login_guard(LoginGuard::new(LoginGuardConfig {
            source: SourceBanConfig {
                enabled: true,
                max_retry: 3,
                ..Default::default()
            },
            account: AccountGuardConfig {
                delay_threshold: 2,
                min_delay: Duration::from_secs(60),
                max_delay: Duration::from_secs(60),
                ..Default::default()
            },
            ..Default::default()
        }));
        let attacker: std::net::IpAddr = "203.0.113.9".parse().unwrap();
        let other: std::net::IpAddr = "203.0.113.10".parse().unwrap();
        let login = |peer, user: &'static str, password: &'static str| {
            redwire_scram_login(runtime.clone(), store.clone(), peer, user, password)
        };
        for _ in 0..5 {
            assert_eq!(login(attacker, "bob", "secret").await, Ok(true));
        }
        assert_eq!(login(attacker, "alice", "guess-1").await, Ok(false));
        assert_eq!(login(attacker, "alice", "guess-2").await, Ok(false));
        assert!(login(attacker, "alice", "secret")
            .await
            .unwrap_err()
            .contains("too many login attempts"));
        assert_eq!(login(other, "alice", "secret").await, Ok(true));
        assert_eq!(login(attacker, "nobody", "guess-3").await, Ok(false));
        assert!(login(attacker, "bob", "secret")
            .await
            .unwrap_err()
            .contains("too many login attempts"));
        assert_eq!(login(other, "bob", "secret").await, Ok(true));
        let guard = store.login_guard();
        assert_eq!(guard.counter(C::Failures), 3);
        assert_eq!(guard.counter(C::SourceBans), 1);
    }
    #[test]
    fn b29_redwire_inline_guard_allows_standalone_and_replica_but_blocks_primary() {
        assert!(can_run_redwire_inline_for_runtime(&RedDBRuntime::mem()));
        let dir = tempfile::tempdir().unwrap();
        let primary = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(dir.path().join("primary.rdb"))
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .unwrap();
        assert!(!can_run_redwire_inline_for_runtime(&primary));
        let replica = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(dir.path().join("replica.rdb"))
                .with_replication(crate::replication::ReplicationConfig::replica(
                    "http://127.0.0.1:5000",
                ))
                .with_replica_loop_enabled(false),
        )
        .unwrap();
        assert!(can_run_redwire_inline_for_runtime(&replica));
    }
    #[test]
    fn admission_keywords_and_calls_match_only_at_identifier_boundaries() {
        for padding in [0, 1, 15, 16, 31, 32, 63, 64, 255, 511] {
            let pad = " ".repeat(padding);
            for (suffix, matches) in [
                ("frOm", true),
                ("FROM_", false),
                ("1from", false),
                ("_from FROM", true),
                ("from2", false),
                ("fro", false),
            ] {
                assert_eq!(
                    contains_keyword_ci(format!("{pad}{suffix}").as_bytes(), b"FROM"),
                    matches
                );
            }
            for (suffix, matches) in [
                ("cOunT(", true),
                ("COUNT \t(", true),
                ("my_count(", false),
                ("c_count( Count(", true),
                ("count", false),
                ("count2(", false),
            ] {
                assert_eq!(
                    contains_fn_call_ci(format!("{pad}{suffix}").as_bytes(), b"COUNT"),
                    matches
                );
            }
        }
    }
    #[test]
    fn wave5e_redwire_authorized_mask_and_fast_point_select_classification() {
        let ctx = OperationContextFactory::build(OperationContextInput {
            request_id: Some("redwire-7-0".into()),
            connection_id: Some(1),
            ..Default::default()
        });
        let mask = RedWireAuthorizedMask::precompute(&ctx, &RedWireAuthenticatedSessionPolicy);
        for kind in [
            MessageKind::Ping,
            MessageKind::Bye,
            MessageKind::Query,
            MessageKind::QueryWithParams,
            MessageKind::Prepare,
            MessageKind::ExecutePrepared,
            MessageKind::Get,
            MessageKind::Delete,
            MessageKind::OpenStream,
        ] {
            assert!(mask.allows(kind));
        }
        let fast_q = build_request_frame(
            1,
            MessageKind::Query,
            b"SELECT id, title FROM items WHERE id = 42".to_vec(),
        )
        .unwrap();
        assert!(redwire_is_fast_point_select(&fast_q));
        let fast_qwp = build_request_frame(
            2,
            MessageKind::QueryWithParams,
            qwp_raw("SELECT id, score FROM items WHERE id = $1"),
        )
        .unwrap();
        assert!(redwire_is_fast_point_select(&fast_qwp));
        for (cid, sql) in [
            (3, "SELECT * FROM a JOIN b ON a.id = b.id WHERE a.id = 1"),
            (
                4,
                "SELECT org_id, COUNT(*) FROM items WHERE active = true GROUP BY org_id",
            ),
            (5, "INSERT INTO items (id) VALUES (1)"),
        ] {
            let f = build_request_frame(cid, MessageKind::Query, sql.as_bytes().to_vec()).unwrap();
            assert!(!redwire_is_fast_point_select(&f));
        }
    }
    async fn wait_until_free(active: impl Fn() -> usize) {
        let start = std::time::Instant::now();
        while active() != 0 {
            assert!(start.elapsed() < Duration::from_secs(5));
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn redwire_wires_pre_auth_and_transaction_admission_gate_with_rollback() {
        let rt = Arc::new(RedDBRuntime::mem());
        rt.set_execution_admission_gate_disabled(false);
        rt.configure_transaction_admission(1, 0, 2);
        rt.configure_pre_auth_admission(1, 0);
        let pre_auth = || rt.execution_admission().pre_auth().snapshot();
        let txns = || rt.execution_admission().transaction_gate().snapshot();
        let held_pre = rt.execution_admission().pre_auth().acquire().await.unwrap();
        {
            let mut storm = TestClient::spawn(Arc::clone(&rt), None, None, None, 16 * 1024);
            storm.io.write_all(&[1u8]).await.unwrap();
            storm
                .send(&build_client_hello_frame(99, ["anonymous"], 0, Some("storm")).unwrap())
                .await;
            let reply = storm.recv().await;
            assert_eq!(
                (reply.kind, reply.correlation_id),
                (MessageKind::AuthFail, 99)
            );
            assert!(body_str(&reply).contains("pre_auth_storm_shed"));
            storm.finish().await;
        }
        assert_eq!(pre_auth().shed_total, 1);
        drop(held_pre);
        let (mut c, _, _) = TestClient::connect_anon(Arc::clone(&rt), 0, "client", false).await;
        assert_eq!(pre_auth().admitted_total, 2);
        wait_until_free(|| pre_auth().active).await;
        c.ok_query(10, "SELECT 1 AS ok").await;
        assert_eq!(txns().admitted_total, 1);
        wait_until_free(|| txns().active).await;
        c.ok_query(11, "BEGIN").await;
        assert_eq!(txns().active, 1);
        c.ok_query(12, "SELECT 2 AS in_tx").await;
        c.ok_query(13, "COMMIT").await;
        wait_until_free(|| txns().active).await;
        assert_eq!(txns().admitted_total, 2);
        let held_txn = rt
            .execution_admission()
            .transaction_gate()
            .acquire()
            .await
            .unwrap();
        let sat = c.query(14, "SELECT 3 AS sat").await;
        assert_eq!(sat.kind, MessageKind::Error);
        assert!(body_str(&sat).contains("transaction_queue_full"));
        assert_eq!(txns().rejected_total, 1);
        rt.set_execution_admission_gate_disabled(true);
        c.ok_query(15, "SELECT 4 AS bypassed").await;
        drop(held_txn);
        c.close(16).await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b84_redwire_classifies_oltp_writes_point_reads_and_protects_reserve_from_analytics() {
        for sql in [
            "INSERT INTO orders (id, region, amount) VALUES (1, 'us', 10)",
            "UPDATE orders SET amount = 20 WHERE id = 1",
            "DELETE FROM orders WHERE id = 1",
            "SELECT id, amount FROM orders WHERE id = 1",
            "SELECT id, amount FROM orders WHERE id = $1",
            "SELECT 1",
            "BEGIN",
            "COMMIT",
            "KV GET my_kv 'k1'",
            "QUEUE PUSH jobs 'payload'",
        ] {
            assert!(redwire_sql_is_latency_sensitive(sql.as_bytes()));
        }
        for sql in [
            "SELECT region, COUNT(*), SUM(amount) FROM orders GROUP BY region",
            "SELECT COUNT(*) FROM orders WHERE id = 1",
            "SELECT SUM(amount) FROM orders WHERE region = 'us'",
            "SELECT * FROM orders",
            "SELECT a.id FROM orders a JOIN items b ON a.id = b.order_id WHERE a.id = 1",
            "SELECT id FROM orders WHERE region = 'us' ORDER BY id DESC LIMIT 10",
            "VACUUM orders",
        ] {
            assert!(!redwire_sql_is_latency_sensitive(sql.as_bytes()));
        }
        let rt = Arc::new(RedDBRuntime::mem());
        rt.set_execution_admission_gate_disabled(false);
        rt.configure_execution_admission(3, 8, 5_000);
        rt.exec("CREATE TABLE rw_b84 (id INT PRIMARY KEY, region TEXT, amount INT)");
        rt.exec("SET CONFIG runtime.execution_admission.analytics_max_concurrency = 2");
        rt.exec("SET CONFIG runtime.execution_admission.oltp_reserved_slots = 1");
        let (mut c, _, _) = TestClient::connect_anon(Arc::clone(&rt), 0, "b84", false).await;
        let adm = rt.execution_admission();
        let (h1, h2) = (
            adm.try_acquire_classified(false).unwrap(),
            adm.try_acquire_classified(false).unwrap(),
        );
        assert!(adm.try_acquire_classified(false).is_none());
        let before = adm.metrics_snapshot();
        for (cid, kind, payload) in [
            (
                10,
                MessageKind::QueryWithParams,
                qwp_raw("INSERT INTO rw_b84 (id, region, amount) VALUES (1, 'us', 100)"),
            ),
            (
                11,
                MessageKind::Query,
                b"INSERT INTO rw_b84 (id, region, amount) VALUES (2, 'eu', 200)".to_vec(),
            ),
            (
                12,
                MessageKind::QueryWithParams,
                qwp_raw("SELECT id, amount FROM rw_b84 WHERE id = 1"),
            ),
            (
                13,
                MessageKind::Query,
                b"SELECT id, amount FROM rw_b84 WHERE id = 2".to_vec(),
            ),
        ] {
            c.send(&build_request_frame(cid, kind, payload).unwrap())
                .await;
            let r = tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut c.io))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(r.kind, MessageKind::Result);
        }
        let after = adm.metrics_snapshot();
        assert_eq!(after.oltp.admitted_total - before.oltp.admitted_total, 4);
        assert_eq!(
            after.analytics.admitted_total,
            before.analytics.admitted_total
        );
        drop((h1, h2));
        let before = adm.metrics_snapshot();
        for (cid, kind, payload) in [
            (
                20,
                MessageKind::QueryWithParams,
                qwp_raw(
                    "SELECT region, COUNT(*) AS n, SUM(amount) AS s FROM rw_b84 GROUP BY region",
                ),
            ),
            (
                21,
                MessageKind::Query,
                b"SELECT COUNT(*) AS n FROM rw_b84 WHERE id = 1".to_vec(),
            ),
        ] {
            assert_eq!(c.rpc(cid, kind, payload).await.kind, MessageKind::Result);
        }
        let after = adm.metrics_snapshot();
        assert_eq!(
            after.analytics.admitted_total - before.analytics.admitted_total,
            2
        );
        assert_eq!(after.oltp.admitted_total, before.oltp.admitted_total);
        c.close(99).await;
    }
    #[tokio::test]
    async fn b118a_redwire_read_only_session_enforces_fail_closed_and_isolates_rw_sibling() {
        let rt = Arc::new(RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap());
        rt.exec("CREATE TABLE rw_b118a (id INTEGER PRIMARY KEY, note TEXT)");
        rt.exec("INSERT INTO rw_b118a (id, note) VALUES (1, 'seed')");
        rt.exec("CREATE QUEUE rw_b118a_q");
        let (mut ro, ack, ok) =
            TestClient::connect_anon(Arc::clone(&rt), FEATURE_PARAMS, "b118a-ro", true).await;
        assert_ne!(
            HelloAck::from_payload(&ack.payload).unwrap().features & FEATURE_READ_ONLY,
            0
        );
        assert_ne!(
            AuthOk::from_payload(&ok.payload).unwrap().features & FEATURE_READ_ONLY,
            0
        );
        assert_eq!(
            ro.rpc(10, MessageKind::Ping, Vec::new()).await.kind,
            MessageKind::Pong
        );
        ro.ok_query(11, "SELECT id, note FROM rw_b118a WHERE id = 1")
            .await;
        assert_eq!(
            ro.rpc(
                12,
                MessageKind::QueryWithParams,
                qwp_raw("SELECT id, note FROM rw_b118a WHERE id = 1")
            )
            .await
            .kind,
            MessageKind::Result
        );
        let typed = encode_typed_insert(&TypedInsertRequest {
            collection: "rw_b118a".into(),
            fields: vec![
                TypedInsertField {
                    name: "id".into(),
                    value: RedWireParamValue::Int(2),
                },
                TypedInsertField {
                    name: "note".into(),
                    value: RedWireParamValue::Text("blocked".into()),
                },
            ],
        })
        .unwrap();
        let qpush = encode_queue_push(&QueuePushRequest {
            queue: "rw_b118a_q".into(),
            side: BinaryQueueSide::Right,
            payloads: vec![BinaryQueuePayload::Text("blocked".into())],
        })
        .unwrap();
        let qack = encode_queue_ack(&QueueAckRequest {
            queue: "rw_b118a_q".into(),
            group: "g".into(),
            message_ids: vec![1],
            auto_refill_credits: false,
        })
        .unwrap();
        for (cid, kind, payload) in [
            (
                20,
                MessageKind::Query,
                b"INSERT INTO rw_b118a (id, note) VALUES (2, 'blocked')".to_vec(),
            ),
            (
                21,
                MessageKind::QueryWithParams,
                qwp_raw("UPDATE rw_b118a SET note = 'mut' WHERE id = 1"),
            ),
            (
                22,
                MessageKind::Query,
                b"CREATE TABLE rw_b118a_blocked (id INTEGER PRIMARY KEY)".to_vec(),
            ),
            (23, MessageKind::Query, b"BEGIN READ WRITE".to_vec()),
            (24, MessageKind::TypedInsert, typed),
            (
                25,
                MessageKind::BulkInsert,
                br#"{"collection":"rw_b118a","payload":{"id":3,"note":"blocked"}}"#.to_vec(),
            ),
            (
                26,
                MessageKind::Delete,
                br#"{"collection":"rw_b118a","id":"1"}"#.to_vec(),
            ),
            (27, MessageKind::QueuePush, qpush),
            (28, MessageKind::QueueAck, qack),
            (
                29,
                MessageKind::OpenStream,
                br#"{"direction":"in","target":"rw_b118a"}"#.to_vec(),
            ),
        ] {
            let reply = ro.rpc(cid, kind, payload).await;
            assert_eq!(reply.kind, MessageKind::Error);
            assert!(body_str(&reply).to_ascii_lowercase().contains("read-only"));
        }
        let (mut rw, _, _) =
            TestClient::connect_anon(Arc::clone(&rt), FEATURE_PARAMS, "b118a-rw", false).await;
        rw.ok_query(
            3,
            "INSERT INTO rw_b118a (id, note) VALUES (2, 'from-rw-sibling')",
        )
        .await;
        ro.ok_query(30, "SELECT COUNT(*) AS n FROM rw_b118a").await;
        assert_eq!(
            rt.exec("SELECT COUNT(*) AS n FROM rw_b118a").result.records[0].get("n"),
            Some(&Value::Integer(2))
        );
        ro.close(99).await;
        rw.close(99).await;
    }
    async fn b121_assert_read_only_queue_claim_rejected(kind: MessageKind, queue: &str) {
        let rt = Arc::new(RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap());
        rt.exec(&format!("CREATE QUEUE {queue}"));
        rt.exec(&format!("QUEUE GROUP CREATE {queue} workers"));
        rt.exec(&format!("QUEUE PUSH {queue} 'seed'"));
        let (mut c, _, _) =
            TestClient::connect_anon(Arc::clone(&rt), FEATURE_PARAMS, "b121-read-only", true).await;
        let payload = match kind {
            MessageKind::QueueWaitOpen => {
                format!(r#"{{"queue":"{queue}","group":"workers","consumer":"ro","count":1,"wait_ms":1000}}"#).into_bytes()
            }
            MessageKind::QueueSubscribe => encode_queue_subscribe(&QueueSubscribeRequest {
                queue: queue.into(),
                group: "workers".into(),
                consumer: "ro".into(),
                prefetch_credits: 1,
                max_batch: 1,
            })
            .unwrap(),
            _ => panic!(),
        };
        c.send(&build_stream_frame(3, 7, kind, payload).unwrap())
            .await;
        let reply = tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut c.io))
            .await
            .unwrap()
            .unwrap();
        let observed = if reply.kind == MessageKind::OpenAck {
            tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut c.io))
                .await
                .unwrap()
                .unwrap()
                .kind
        } else {
            reply.kind
        };
        let pending = rt
            .rows(&format!("QUEUE PENDING {queue} GROUP workers"))
            .len();
        assert_eq!(
            reply.kind,
            MessageKind::Error,
            "{kind:?} {observed:?} {pending}"
        );
        assert!(body_str(&reply).to_ascii_lowercase().contains("read-only"));
        assert_eq!(pending, 0);
        assert_eq!(
            rt.exec(&format!(
                "QUEUE READ {queue} GROUP workers CONSUMER rw COUNT 1"
            ))
            .result
            .records
            .len(),
            1
        );
        c.close(4).await;
    }
    #[tokio::test]
    async fn b121_read_only_queue_wait_cannot_claim_durable_lease() {
        b121_assert_read_only_queue_claim_rejected(MessageKind::QueueWaitOpen, "b121_wait").await;
    }
    #[tokio::test]
    async fn b121_read_only_queue_subscribe_cannot_claim_durable_lease() {
        b121_assert_read_only_queue_claim_rejected(MessageKind::QueueSubscribe, "b121_sub").await;
    }
}

#[cfg(test)]
mod pgwire_parity;
#[cfg(test)]
mod session_bulk_stream_tests;
