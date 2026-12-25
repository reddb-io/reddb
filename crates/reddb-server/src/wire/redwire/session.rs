//! Per-connection RedWire session: handshake → frame loop → bye.
//!
//! Dispatches the full RedWire frame set:
//!   - Hello / AuthResponse (handshake only — once)
//!   - Query / BulkInsert / TypedInsert / Get / Delete (data plane)
//!   - QueryBinary / BulkInsertBinary / BulkInsertPrevalidated
//!     (binary fast paths)
//!   - BulkStreamStart/Rows/Commit (streaming bulk)
//!   - Prepare / ExecutePrepared (prepared statements)
//!   - Ping / Pong / Bye (lifecycle)

use std::io;
use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::application::{OperationContext, OperationContextFactory, OperationContextInput};
use crate::auth::browser_token::{BrowserTokenError, TokenType, VerifiedBrowserCredential};
use crate::auth::store::AuthStore;
use crate::auth::Role;
use crate::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use crate::runtime::RedDBRuntime;
use crate::serde_json::{self, Value as JsonValue};
use crate::utils::contains_ascii_ci;
use reddb_wire::query_with_params::{
    decode_query_with_params_request, ParamValue as RedWireParamValue, FEATURE_BINARY_RESULTS,
    FEATURE_PARAMS,
};
use reddb_wire::redwire::operations::{
    decode_delete_payload, decode_get_payload, decode_insert_dispatch_payload,
    encode_bulk_ok_payload_from_json_id_literals, encode_delete_ok_payload,
    encode_get_result_payload,
};
use reddb_wire::redwire::scram::{ScramServerHandshake, ScramServerInput, ScramServerOutput};
use reddb_wire::redwire::{
    decode_typed_insert, FEATURE_QUEUE_STREAM, FEATURE_READ_ONLY, FEATURE_TYPED_MUTATIONS,
};

use super::auth::{build_auth_ok, pick_auth_method, validate_auth_response, AuthOutcome};
use super::validate_minor_version;
use reddb_wire::redwire::handshake::{
    build_auth_fail_payload, build_auth_ok_frame_from_payload, build_hello_ack_frame,
    expect_auth_response_payload, parse_auth_response_bearer_token, parse_auth_response_oauth_jwt,
    Hello,
};
use reddb_wire::redwire::{
    build_dispatch_reply_frame, build_error_frame_lossy, build_reply_frame,
    choose_hello_minor_version, decode_frame, encode_frame, read_frame_async,
    rewrap_length_prefixed_handler_response, Frame, MessageDirection, MessageKind, REDWIRE_MAGIC,
};

enum QueryResponse {
    Frame(Frame),
    Legacy(crate::wire::listener::LegacyQueryResponse, u64),
}

struct AuthedSession {
    username: String,
    /// `false` only for the `anonymous` login method. The name cannot tell,
    /// because a user can be called `anonymous` too.
    authenticated: bool,
    role: Role,
    tenant: Option<String>,
    session_id: String,
    browser_login: Option<Arc<VerifiedBrowserCredential>>,
    read_only: bool,
    lease: Option<crate::auth::store::ConnectionLease>,
}

impl AuthedSession {
    /// Who a wait on a queue runs as, with what is needed to see when that ends.
    fn queue_caller(&self) -> crate::runtime::QueueCaller {
        let logged_in = self.authenticated;
        crate::runtime::QueueCaller {
            auth_identity: logged_in.then(|| (self.username.clone(), self.role)),
            auth_principal: logged_in
                .then(|| crate::auth::UserId::from_parts(self.tenant.as_deref(), &self.username)),
            tenant: self.tenant.clone(),
            account: self.lease.as_ref().map(|lease| lease.account()),
            browser_login: self.browser_login.clone(),
        }
    }
}

/// Fail-closed pre-dispatch gate for binary RedWire write opcodes on a
/// read-only session (`B-118a`). Runs before storage or cluster routing.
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
        | MessageKind::StreamChunk => true,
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
    if username.is_empty() {
        return Err("authentication refused".to_string());
    }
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

async fn send_auth_refusal<S>(stream: &mut S, correlation_id: u64, reason: &str) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let frame = encode_frame(&reply_frame_or_io_error(
        correlation_id,
        MessageKind::AuthFail,
        build_auth_fail_payload(reason),
    )?);
    stream.write_all(&frame).await
}

struct RedWireAuthenticatedSessionPolicy;

impl crate::server::route_catalog::CommandPolicyEngine for RedWireAuthenticatedSessionPolicy {
    fn allows(
        &self,
        _ctx: &OperationContext,
        _command: &crate::server::route_catalog::CommandSpec,
    ) -> bool {
        // Reaching the frame loop means the RedWire handshake accepted this
        // session (including explicitly configured anonymous sessions). The
        // catalog authorizer still owns command lookup and the mandatory
        // authorization consult, while this adapter preserves the handshake's
        // existing credential decision.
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
        ..OperationContextInput::default()
    })
}

fn authorize_redwire_frame<P: crate::server::route_catalog::CommandPolicyEngine + ?Sized>(
    ctx: &OperationContext,
    kind: MessageKind,
    policy: &P,
) -> Result<(), crate::server::route_catalog::CommandAuthorizationError> {
    let Some(command_id) = redwire_command_id(kind) else {
        return Ok(());
    };
    crate::server::route_catalog::CommandAuthorizer::new(
        crate::server::discovered_route_catalog(),
        policy,
    )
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
    const fn command_bit(command_id: &str) -> Option<u16> {
        let bytes = command_id.as_bytes();
        let mut idx = 0usize;
        while idx < REDWIRE_AUTH_COMMANDS.len() {
            let candidate = REDWIRE_AUTH_COMMANDS[idx].as_bytes();
            if bytes.len() == candidate.len() {
                let mut i = 0usize;
                let mut eq = true;
                while i < bytes.len() {
                    if bytes[i] != candidate[i] {
                        eq = false;
                        break;
                    }
                    i += 1;
                }
                if eq {
                    return Some(1u16 << idx);
                }
            }
            idx += 1;
        }
        None
    }

    fn precompute<P: crate::server::route_catalog::CommandPolicyEngine + ?Sized>(
        ctx: &OperationContext,
        policy: &P,
    ) -> Self {
        let authorizer = crate::server::route_catalog::CommandAuthorizer::new(
            crate::server::discovered_route_catalog(),
            policy,
        );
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
        let Some(bit) = Self::command_bit(command_id) else {
            return false;
        };
        (self.0 & bit) != 0
    }
}

/// Canonical command id for every RedWire frame kind this server dispatches.
/// `Hello` and `AuthResponse` are handled by the handshake; the other bound
/// kinds have real arms in `handle_session`. `None` means the wire vocabulary
/// declares the kind but this server does not dispatch it.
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
}

impl RedWireExecutionContextGuard {
    fn install(ctx: &OperationContext, role: Role, read_only: bool) -> Self {
        let previous_connection_id = crate::runtime::execution_context::current_connection_id();
        if let Some(connection_id) = ctx.connection_id {
            crate::runtime::execution_context::set_current_connection_id(connection_id);
        }
        let previous_tenant = crate::runtime::execution_context::current_tenant();
        let previous_identity = crate::runtime::execution_context::current_auth_identity();
        let previous_principal = crate::runtime::execution_context::current_auth_principal();
        let previous_read_only =
            crate::runtime::execution_context::set_session_read_only(read_only);
        match &ctx.tenant {
            Some(tenant) => crate::runtime::execution_context::set_current_tenant(tenant.clone()),
            None => crate::runtime::execution_context::clear_current_tenant(),
        }
        // Anonymous sessions exist only when server auth is disabled (the
        // handshake refuses anonymous otherwise) and historically ran with
        // NO installed identity — enforcement off. Installing the handshake's
        // `Read` role here would reject every anonymous write (issue #2149
        // review). The tenant install above still applies for RLS.
        if ctx.authenticated {
            crate::runtime::execution_context::set_current_auth_principal(
                crate::auth::UserId::from_parts(ctx.tenant.as_deref(), &ctx.audit_principal),
                role,
            );
        } else {
            crate::runtime::execution_context::clear_current_auth_identity();
        }
        Self {
            previous_connection_id,
            previous_tenant,
            previous_identity,
            previous_principal,
            previous_read_only,
        }
    }
}

impl Drop for RedWireExecutionContextGuard {
    fn drop(&mut self) {
        crate::runtime::execution_context::set_session_read_only(self.previous_read_only);
        crate::runtime::execution_context::set_current_connection_id(self.previous_connection_id);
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
                "execution_queue_full: engine execution queue is full; retryable=true".to_string()
            }
            Self::QueueTimeout => {
                "execution_queue_timeout: deadline expired while waiting to execute; retryable=true"
                    .to_string()
            }
            Self::TransactionQueueFull => {
                "transaction_queue_full: transaction admission queue is full; retryable=true"
                    .to_string()
            }
            Self::Closed => {
                "execution_admission_closed: engine execution admission is unavailable".to_string()
            }
            Self::Task(error) => format!("engine execution task failed: {error}"),
        }
    }
}

/// Keep RedWire's thread-local identity and transaction context on the
/// connection thread while allowing Tokio to replace this worker for other
/// async tasks during synchronous engine work.
fn run_redwire_blocking<T>(execute: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};

    match Handle::try_current().map(|handle| handle.runtime_flavor()) {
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

/// Shared-execution dispatch with a watchdog ticket (staging incident
/// 2026-11-17): a wire execution that outlives `execution_queue_timeout`
/// counts for `/health/ready` exactly like an HTTP handler that overruns
/// `handler_timeout`. Without this, a wedged wire worker holds its
/// admission permit invisibly while probes keep answering ready.
async fn redwire_spawn_blocking_with_ticket<F, R>(
    runtime: &RedDBRuntime,
    permit: crate::transport::execution_admission::ExecutionPermit,
    cancellation: Option<crate::runtime::query_budget::RequestCancellation>,
    execute: F,
) -> Result<R, RedWireExecutionError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let ticket = runtime.execution_watchdog().start();
    // Deadline marker runs on its own task: it reports the execution the moment
    // a *running* span overruns the deadline. Spans the worker spends
    // intentionally parked (QUEUE READ … WAIT on an empty queue) suspend the
    // deadline, which restarts when work resumes — a long-poll is idle by
    // design, not wedged (staging incident 2026-11-19).
    let marker = tokio::spawn(crate::runtime::execution_watchdog::enforce_deadline(
        std::sync::Arc::clone(&ticket),
        runtime.execution_queue_timeout(),
    ));
    let result = redwire_spawn_blocking_with_permit_cancellation(
        permit,
        cancellation,
        Some(ticket),
        execute,
    )
    .await;
    // The worker settled its ticket; don't leave one sleeping timer per
    // execution behind until the deadline elapses.
    marker.abort();
    result
}

async fn redwire_pre_auth_permit(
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

async fn redwire_transaction_permit(
    runtime: &RedDBRuntime,
) -> Result<Option<crate::transport::execution_admission::TransactionPermit>, RedWireExecutionError>
{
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
            Err(RedWireExecutionError::TransactionQueueFull)
        }
        Ok(Err(ExecutionAdmissionError::Closed)) => Err(RedWireExecutionError::Closed),
        Err(_) => {
            gate.record_timeout_rejection();
            Err(RedWireExecutionError::TransactionQueueFull)
        }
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
    active_txn_permit: &mut Option<crate::transport::execution_admission::TransactionPermit>,
    stmt_txn_permit: Option<crate::transport::execution_admission::TransactionPermit>,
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
) -> Result<crate::transport::execution_admission::ExecutionPermit, RedWireExecutionError> {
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
        Ok(Err(ExecutionAdmissionError::QueueFull)) => Err(RedWireExecutionError::QueueFull),
        Ok(Err(ExecutionAdmissionError::Closed)) => Err(RedWireExecutionError::Closed),
        Err(_) => Err(RedWireExecutionError::QueueTimeout),
    }
}

#[inline]
fn is_sql_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn contains_keyword_ci(haystack: &[u8], keyword_upper: &[u8]) -> bool {
    if keyword_upper.is_empty() || haystack.len() < keyword_upper.len() {
        return false;
    }
    let klen = keyword_upper.len();
    for i in 0..=haystack.len() - klen {
        if i > 0 && is_sql_ident_byte(haystack[i - 1]) {
            continue;
        }
        if i + klen < haystack.len() && is_sql_ident_byte(haystack[i + klen]) {
            continue;
        }
        if haystack[i..i + klen]
            .iter()
            .zip(keyword_upper)
            .all(|(a, b)| a.to_ascii_uppercase() == *b)
        {
            return true;
        }
    }
    false
}

fn contains_fn_call_ci(haystack: &[u8], fn_name_upper: &[u8]) -> bool {
    if fn_name_upper.is_empty() || haystack.len() <= fn_name_upper.len() {
        return false;
    }
    let flen = fn_name_upper.len();
    for i in 0..haystack.len() - flen {
        if i > 0 && is_sql_ident_byte(haystack[i - 1]) {
            continue;
        }
        if !haystack[i..i + flen]
            .iter()
            .zip(fn_name_upper)
            .all(|(a, b)| a.to_ascii_uppercase() == *b)
        {
            continue;
        }
        let mut j = i + flen;
        while j < haystack.len() && haystack[j].is_ascii_whitespace() {
            j += 1;
        }
        if haystack.get(j) == Some(&b'(') {
            return true;
        }
    }
    false
}

fn starts_with_keyword_ci(bytes: &[u8], keyword_upper: &[u8]) -> bool {
    if bytes.len() < keyword_upper.len() {
        return false;
    }
    if !bytes[..keyword_upper.len()].eq_ignore_ascii_case(keyword_upper) {
        return false;
    }
    match bytes.get(keyword_upper.len()) {
        None => true,
        Some(next) => !is_sql_ident_byte(*next),
    }
}

/// Classify a RedWire SQL statement for execution-admission workload routing (`B-84b`):
/// - `true` (`oltp` / latency-sensitive): `INSERT`, `UPDATE`, `DELETE`, `UPSERT`, `MERGE`,
///   `PUT`, `SET`, transaction control (`BEGIN`/`COMMIT`/`ROLLBACK`/`SAVEPOINT`/`RELEASE`),
///   `KV`, `QUEUE`, `GET`, `PING`, trivial scalar `SELECT` without `FROM`, and bounded
///   non-aggregate single-table point `SELECT ... WHERE ... = / IN (...)`.
/// - `false` (`analytics` / bulk): aggregate `SELECT`, `GROUP BY`, `HAVING`, `JOIN`,
///   `ORDER BY`, `UNION`, `DISTINCT`, window functions, subqueries, multi-row scans,
///   DDL, `VACUUM`, `BACKUP`, `RESTORE`, `EXPLAIN`, `SEARCH`, `MATCH`, `ASK`.
fn redwire_sql_is_latency_sensitive(raw: &[u8]) -> bool {
    let mut start = 0usize;
    while start < raw.len() && raw[start].is_ascii_whitespace() {
        start += 1;
    }
    let bytes = &raw[start..];
    if bytes.is_empty() {
        return false;
    }
    if starts_with_keyword_ci(bytes, b"INSERT")
        || starts_with_keyword_ci(bytes, b"UPDATE")
        || starts_with_keyword_ci(bytes, b"DELETE")
        || starts_with_keyword_ci(bytes, b"UPSERT")
        || starts_with_keyword_ci(bytes, b"MERGE")
        || starts_with_keyword_ci(bytes, b"PUT")
        || starts_with_keyword_ci(bytes, b"SET")
        || starts_with_keyword_ci(bytes, b"BEGIN")
        || starts_with_keyword_ci(bytes, b"COMMIT")
        || starts_with_keyword_ci(bytes, b"ROLLBACK")
        || starts_with_keyword_ci(bytes, b"SAVEPOINT")
        || starts_with_keyword_ci(bytes, b"RELEASE")
        || starts_with_keyword_ci(bytes, b"KV")
        || starts_with_keyword_ci(bytes, b"QUEUE")
        || starts_with_keyword_ci(bytes, b"GET")
        || starts_with_keyword_ci(bytes, b"PING")
    {
        return true;
    }
    if !starts_with_keyword_ci(bytes, b"SELECT") {
        return false;
    }
    if !contains_keyword_ci(bytes, b"FROM") {
        return true;
    }
    if bytes.len() > 512 || !contains_keyword_ci(bytes, b"WHERE") {
        return false;
    }
    if !(bytes.contains(&b'=') || contains_keyword_ci(bytes, b"IN")) {
        return false;
    }
    !(contains_keyword_ci(bytes, b"JOIN")
        || contains_keyword_ci(bytes, b"GROUP")
        || contains_keyword_ci(bytes, b"ORDER")
        || contains_keyword_ci(bytes, b"HAVING")
        || contains_keyword_ci(bytes, b"UNION")
        || contains_keyword_ci(bytes, b"DISTINCT")
        || contains_keyword_ci(bytes, b"OVER")
        || contains_keyword_ci(bytes, b"FOR")
        || contains_fn_call_ci(bytes, b"COUNT")
        || contains_fn_call_ci(bytes, b"SUM")
        || contains_fn_call_ci(bytes, b"AVG")
        || contains_fn_call_ci(bytes, b"MIN")
        || contains_fn_call_ci(bytes, b"MAX")
        || contains_fn_call_ci(bytes, b"STDDEV")
        || contains_fn_call_ci(bytes, b"PERCENTILE_CONT")
        || contains_fn_call_ci(bytes, b"PERCENTILE_DISC")
        || contains_fn_call_ci(bytes, b"ARRAY_AGG")
        || contains_fn_call_ci(bytes, b"STRING_AGG")
        || contains_fn_call_ci(bytes, b"GROUP_CONCAT")
        || contains_ascii_ci(bytes, b"(SELECT"))
}

fn redwire_frame_is_latency_sensitive(
    frame: &Frame,
    prepared_latency: &std::collections::HashMap<u32, bool>,
) -> bool {
    match frame.kind {
        MessageKind::Query | MessageKind::QueryBinary => {
            redwire_sql_is_latency_sensitive(frame.payload.as_slice())
        }
        MessageKind::QueryWithParams => {
            if frame.payload.len() < 4 {
                return false;
            }
            let sql_len = u32::from_le_bytes([
                frame.payload[0],
                frame.payload[1],
                frame.payload[2],
                frame.payload[3],
            ]) as usize;
            frame
                .payload
                .get(4..4usize.saturating_add(sql_len))
                .is_some_and(redwire_sql_is_latency_sensitive)
        }
        MessageKind::ExecutePrepared => {
            if frame.payload.len() < 4 {
                return false;
            }
            let stmt_id = u32::from_le_bytes([
                frame.payload[0],
                frame.payload[1],
                frame.payload[2],
                frame.payload[3],
            ]);
            prepared_latency.get(&stmt_id).copied().unwrap_or(false)
        }
        MessageKind::TypedInsert
        | MessageKind::QueuePush
        | MessageKind::QueueAck
        | MessageKind::Get
        | MessageKind::Delete => true,
        _ => false,
    }
}

fn record_prepared_latency_from_reply(
    prepare_sql: &[u8],
    reply: &Frame,
    prepared_latency: &mut std::collections::HashMap<u32, bool>,
) {
    if reply.kind == MessageKind::PreparedOk && reply.payload.len() >= 4 {
        let stmt_id = u32::from_le_bytes([
            reply.payload[0],
            reply.payload[1],
            reply.payload[2],
            reply.payload[3],
        ]);
        prepared_latency.insert(stmt_id, redwire_sql_is_latency_sensitive(prepare_sql));
    }
}

/// Returns true for commands that may intentionally park or run for long spans
/// (e.g. `QUEUE READ ... WAIT`, `VACUUM`, `BACKUP`, `RESTORE`, `ASK`), which
/// should stay on `spawn_blocking` with a dedicated `ExecutionTicket`.
fn redwire_query_may_park(frame: &Frame) -> bool {
    let bytes = match frame.kind {
        MessageKind::Query => frame.payload.as_slice(),
        MessageKind::QueryWithParams => {
            if frame.payload.len() < 4 {
                return false;
            }
            let sql_len = u32::from_le_bytes([
                frame.payload[0],
                frame.payload[1],
                frame.payload[2],
                frame.payload[3],
            ]) as usize;
            frame
                .payload
                .get(4..4usize.saturating_add(sql_len))
                .unwrap_or(&frame.payload)
        }
        _ => return false,
    };
    contains_ascii_ci(bytes, b"WAIT")
        || contains_ascii_ci(bytes, b"VACUUM")
        || contains_ascii_ci(bytes, b"BACKUP")
        || contains_ascii_ci(bytes, b"RESTORE")
        || contains_ascii_ci(bytes, b"ASK ")
        || contains_ascii_ci(bytes, b"ASK\t")
}

/// Returns `true` when `frame` is a short single-table indexed point `SELECT`
/// (`SELECT ... WHERE ... = ...` or `IN (...)` without joins, groupings,
/// sorting, or subqueries) that executes in microseconds in RAM.
///
/// Running these queries directly on the Tokio worker avoids `block_in_place`
/// worker-replacement scheduler overhead (~80–150 µs on 2-vCPU containers),
/// while writes (`fdatasync`) and scans/joins remain inside `block_in_place`.
fn redwire_is_fast_point_select(frame: &Frame) -> bool {
    let raw = match frame.kind {
        MessageKind::Query => frame.payload.as_slice(),
        MessageKind::QueryWithParams => {
            if frame.payload.len() < 4 {
                return false;
            }
            let sql_len = u32::from_le_bytes([
                frame.payload[0],
                frame.payload[1],
                frame.payload[2],
                frame.payload[3],
            ]) as usize;
            match frame.payload.get(4..4usize.saturating_add(sql_len)) {
                Some(slice) => slice,
                None => return false,
            }
        }
        _ => return false,
    };
    let mut start = 0usize;
    while start < raw.len() && raw[start].is_ascii_whitespace() {
        start += 1;
    }
    let bytes = &raw[start..];
    if bytes.len() < 16
        || bytes.len() > 512
        || !bytes[..6].eq_ignore_ascii_case(b"SELECT")
        || !bytes[6].is_ascii_whitespace()
    {
        return false;
    }
    if !contains_ascii_ci(bytes, b"WHERE") {
        return false;
    }
    if !(bytes.contains(&b'=')
        || contains_ascii_ci(bytes, b" IN ")
        || contains_ascii_ci(bytes, b" IN("))
    {
        return false;
    }
    !(contains_ascii_ci(bytes, b"JOIN")
        || contains_ascii_ci(bytes, b"GROUP")
        || contains_ascii_ci(bytes, b"ORDER")
        || contains_ascii_ci(bytes, b"HAVING")
        || contains_ascii_ci(bytes, b"UNION")
        || contains_ascii_ci(bytes, b"FOR ")
        || contains_ascii_ci(bytes, b"(SELECT"))
}

async fn write_frame_direct<W>(
    writer: &mut W,
    send_buf: &mut crate::wire::adaptive_buf::AdaptiveWireSendBuf,
    runtime: &RedDBRuntime,
    mut frame: Frame,
) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    use crate::wire::adaptive_buf::ZERO_COPY_BYPASS_THRESHOLD;
    use reddb_wire::redwire::Flags;
    frame.flags = Flags::from_bits(frame.flags.bits() & !Flags::COMPRESSED.bits());
    let capacity = frame.encoded_len_within_limit().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "redwire: response exceeds frame limit",
        )
    })?;
    if capacity <= ZERO_COPY_BYPASS_THRESHOLD {
        // Fast path: encode directly into the reused per-session adaptive send
        // buffer (zero per-frame heap allocation; trims back to FRAME_KEEP=16 KiB
        // after any oversized spike).
        let buf = send_buf.as_mut_vec();
        buf.clear();
        buf.reserve(capacity);
        reddb_wire::redwire::codec::encode_uncompressed_frame_into(&frame, buf);
        drop(frame);
        return send_buf.flush_and_trim(writer).await;
    }
    // Oversized frame (>64 KiB): zero-copy bypass via budget-admitted buffer.
    let bytes = runtime
        .serialize_query_buffer(capacity, frame.payload.capacity(), move |buffer| {
            reddb_wire::redwire::codec::encode_uncompressed_frame_into(&frame, buffer);
            drop(frame);
        })
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "redwire: response exceeds shared memory budget",
            )
        })?;
    send_buf.write_or_bypass(writer, &bytes).await?;
    send_buf.flush_and_trim(writer).await
}

async fn write_legacy_response_direct<W>(
    writer: &mut W,
    send_buf: &mut crate::wire::adaptive_buf::AdaptiveWireSendBuf,
    runtime: &RedDBRuntime,
    response: crate::wire::listener::LegacyQueryResponse,
    correlation_id: u64,
) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    use crate::wire::adaptive_buf::ZERO_COPY_BYPASS_THRESHOLD;
    use reddb_wire::redwire::builder::BorrowedLegacyReply;
    let capacity = BorrowedLegacyReply::new(&response, correlation_id)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?
        .encoded_len();
    if capacity <= ZERO_COPY_BYPASS_THRESHOLD {
        let buf = send_buf.as_mut_vec();
        buf.clear();
        buf.reserve(capacity);
        BorrowedLegacyReply::new(&response, correlation_id)
            .expect("validated immutable legacy response")
            .encode_into(buf);
        drop(response);
        return send_buf.flush_and_trim(writer).await;
    }
    let bytes = runtime
        .serialize_query_buffer(capacity, response.unadmitted_capacity(), move |buffer| {
            BorrowedLegacyReply::new(&response, correlation_id)
                .expect("validated immutable legacy response")
                .encode_into(buffer);
            drop(response);
        })
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "redwire: response exceeds shared memory budget",
            )
        })?;
    send_buf.write_or_bypass(writer, &bytes).await?;
    send_buf.flush_and_trim(writer).await
}

/// Returns `true` when this runtime can safely execute RedWire frames inline
/// via `tokio::task::block_in_place` without starving Tokio's network I/O
/// reactor.
///
/// Standalone nodes and read-replicas serve queries locally in microseconds,
/// where avoiding the `spawn_blocking` thread hop is a major win. Cluster nodes
/// (`cluster_coordinator`) and Primary replication nodes (`primary_replication`)
/// may block for milliseconds waiting on peer Raft gRPC quorum RPCs or replica
/// ACKs that run on the same Tokio reactor; offloading them to `spawn_blocking`
/// keeps Tokio's I/O worker threads 100% free (B-29).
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

/// Whether this is a primary whose point reads need no other thread. Its other
/// statements do: they may wait for the acknowledgement of a replica, which
/// arrives on the same I/O workers. Cluster nodes are left out, a read there
/// may ask another member.
fn primary_answers_point_reads_inline(runtime: &RedDBRuntime) -> bool {
    runtime.primary_replication().is_some() && runtime.cluster_coordinator().is_none()
}

/// Waits for a statement on its own thread. A statement of a primary may wait
/// long for a replica, so there the connection is watched meanwhile: when the
/// client goes away, the statement is cancelled. What the client sends stays in
/// the buffer for the next turn.
async fn direct_statement_done<S, T>(
    mut statement: tokio::task::JoinHandle<T>,
    watched: Option<(
        &mut tokio::io::BufReader<S>,
        &crate::runtime::query_budget::RequestCancellation,
    )>,
) -> Result<T, tokio::task::JoinError>
where
    S: AsyncRead + Unpin,
{
    use tokio::io::AsyncBufReadExt;
    let Some((stream, cancellation)) = watched else {
        return statement.await;
    };
    tokio::select! {
        biased;
        done = &mut statement => return done,
        read = stream.fill_buf() => {
            if !read.is_ok_and(|bytes| !bytes.is_empty()) {
                cancellation.cancel();
            }
        }
    }
    statement.await
}

pub(super) async fn redwire_spawn_blocking_with_permit<F, R>(
    runtime: &RedDBRuntime,
    permit: crate::transport::execution_admission::ExecutionPermit,
    execute: F,
) -> Result<R, RedWireExecutionError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    redwire_spawn_blocking_with_ticket(runtime, permit, None, execute).await
}

async fn redwire_spawn_blocking_with_permit_cancellation<F, R>(
    permit: crate::transport::execution_admission::ExecutionPermit,
    cancellation: Option<crate::runtime::query_budget::RequestCancellation>,
    ticket: Option<std::sync::Arc<crate::runtime::execution_watchdog::ExecutionTicket>>,
    execute: F,
) -> Result<R, RedWireExecutionError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    // Worker-owned completion: created before the spawn so a closure that is
    // dropped unrun still settles the ticket, and recorded only when the
    // engine work itself ends — not when the session future goes away.
    let completion = ticket.as_ref().map(|ticket| ticket.completion());
    let peer = crate::runtime::execution_context::current_peer_ip();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _peer = crate::runtime::execution_context::RequestPeerGuard::install(peer);
        let _completion = completion;
        let _ticket_scope = ticket.as_ref().map(|ticket| ticket.install());
        let _cancellation_scope = cancellation.map(|cancellation| cancellation.install());
        execute()
    })
    .await
    .map_err(RedWireExecutionError::Task)
}

async fn send_execution_error(
    out_tx: &super::output_stream::FrameTx,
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

/// Completes when the connection's user is removed, disabled or changed.
async fn account_ended(account: &mut Option<crate::auth::store::AccountWatch>) {
    match account {
        Some(account) => account.until_ended().await,
        None => std::future::pending().await,
    }
}

pub async fn handle_session<S>(
    mut stream: S,
    runtime: Arc<RedDBRuntime>,
    auth_store: Option<Arc<AuthStore>>,
    oauth: Option<Arc<crate::auth::oauth::OAuthValidator>>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // Discriminator byte was already consumed by the service-router
    // detector when it dispatched here. If callers wire this from
    // a non-router path they must consume it themselves first.
    let session = perform_handshake(
        &mut stream,
        runtime.as_ref(),
        auth_store.as_ref(),
        oauth.as_deref(),
    )
    .await?;
    if session.is_none() {
        return Ok(());
    }
    let session = session.unwrap();
    // Own the runtime lease through EOF/Bye/error so teardown rolls back
    // this connection's transaction before its ID can be reused.
    let connection = Arc::new(
        runtime
            .acquire_wire_connection()
            .map_err(|error| io::Error::other(error.to_string()))?,
    );

    // Per-connection state for prepared statements + streaming
    // bulk inserts. Owned by the session; dropped on disconnect. The
    // prepared registry inside `prepared_stmts` is also the Request
    // module's execution scope for this connection's queries.
    let mut stream_session: Option<crate::wire::listener::BulkStreamSession> = None;
    let mut prepared_stmts = crate::wire::listener::PreparedStatements::default();
    let mut prepared_latency: std::collections::HashMap<u32, bool> =
        std::collections::HashMap::new();
    let fast_watchdog = runtime.execution_watchdog().register_fast_slot("RedWire");
    let base_op_ctx = redwire_operation_context(&session, connection.id(), 0);
    let authorized_mask =
        RedWireAuthorizedMask::precompute(&base_op_ctx, &RedWireAuthenticatedSessionPolicy);
    let session_cancellation = crate::runtime::query_budget::RequestCancellation::new();
    let mut account = session.lease.as_ref().map(|lease| lease.account());

    // Single-task direct socket fast path (zero extra reader/writer Tokio tasks,
    // zero mpsc channel hops, zero per-frame OperationContext/catalog overhead)
    // for ordinary request/response sessions on standalone & read-replica nodes,
    // and on a primary, where every statement but a point read leaves the I/O
    // workers as before.
    // On the very first streaming/multiplexed/parking frame, seamlessly promotes
    // to the full 3-task multiplexed session loop preserving all buffered bytes.
    let mut pending_first_frame: Option<Frame> = None;
    let mut leftover_read_bytes: Vec<u8> = Vec::new();
    // Held only while an explicit `BEGIN ... COMMIT/ROLLBACK` block is open;
    // autocommit statements release their transaction permit immediately on
    // completion so idle sessions never hold admission slots across socket waits.
    let mut active_txn_permit: Option<crate::transport::execution_admission::TransactionPermit> =
        None;
    let direct_primary = primary_answers_point_reads_inline(runtime.as_ref());
    let inline_capable = session.browser_login.is_none()
        && (direct_primary || can_run_redwire_inline(runtime.as_ref()));
    if inline_capable {
        let mut direct_stream = tokio::io::BufReader::with_capacity(8192, stream);
        let mut direct_send_buf = crate::wire::adaptive_buf::AdaptiveWireSendBuf::new();
        loop {
            // An open transaction holds locks, so it must not outlive its user.
            let read = tokio::select! {
                biased;
                read = read_frame_async(&mut direct_stream) => read,
                () = account_ended(&mut account) => {
                    return write_frame_direct(
                        direct_stream.get_mut(),
                        &mut direct_send_buf,
                        runtime.as_ref(),
                        build_error_frame_lossy(0, ACCOUNT_ENDED),
                    )
                    .await;
                }
            };
            let frame = match read {
                Ok(frame) => frame,
                Err(reddb_wire::redwire::RedWireIoError::Io(err))
                    if err.kind() == io::ErrorKind::UnexpectedEof =>
                {
                    return Ok(());
                }
                Err(err) => return Err(redwire_io_err(err)),
            };
            if account.as_mut().is_some_and(|account| account.ended()) {
                return write_frame_direct(
                    direct_stream.get_mut(),
                    &mut direct_send_buf,
                    runtime.as_ref(),
                    build_error_frame_lossy(frame.correlation_id, ACCOUNT_ENDED),
                )
                .await;
            }
            if !authorized_mask.allows(frame.kind) {
                let err_ctx =
                    redwire_operation_context(&session, connection.id(), frame.correlation_id);
                if let Err(error) = authorize_redwire_frame(
                    &err_ctx,
                    frame.kind,
                    &RedWireAuthenticatedSessionPolicy,
                ) {
                    let err_frame =
                        build_error_frame_lossy(frame.correlation_id, &error.to_string());
                    write_frame_direct(
                        direct_stream.get_mut(),
                        &mut direct_send_buf,
                        runtime.as_ref(),
                        err_frame,
                    )
                    .await?;
                    continue;
                }
            }
            if frame.kind.direction() == MessageDirection::ServerToClient {
                let err_frame = build_error_frame_lossy(
                    frame.correlation_id,
                    &format!("redwire: {:?} is server-only", frame.kind),
                );
                write_frame_direct(
                    direct_stream.get_mut(),
                    &mut direct_send_buf,
                    runtime.as_ref(),
                    err_frame,
                )
                .await?;
                continue;
            }
            if session.read_only {
                if let Some(reason) = redwire_frame_rejected_in_read_only(&frame) {
                    let err_frame = build_error_frame_lossy(frame.correlation_id, reason);
                    write_frame_direct(
                        direct_stream.get_mut(),
                        &mut direct_send_buf,
                        runtime.as_ref(),
                        err_frame,
                    )
                    .await?;
                    continue;
                }
            }
            match frame.kind {
                MessageKind::Bye => return Ok(()),
                MessageKind::Ping => {
                    let pong = build_dispatch_reply_frame(
                        frame.correlation_id,
                        MessageKind::Pong,
                        Vec::new(),
                    );
                    write_frame_direct(
                        direct_stream.get_mut(),
                        &mut direct_send_buf,
                        runtime.as_ref(),
                        pong,
                    )
                    .await?;
                }
                MessageKind::Prepare => {
                    let raw = execute_with_redwire_session_context(
                        &base_op_ctx,
                        session.role,
                        session.read_only,
                        || {
                            crate::wire::listener::handle_prepare(
                                &runtime,
                                &frame.payload,
                                &mut prepared_stmts,
                            )
                        },
                    );
                    let reply = rewrap_length_prefixed_handler_response(&raw, frame.correlation_id);
                    record_prepared_latency_from_reply(
                        &frame.payload,
                        &reply,
                        &mut prepared_latency,
                    );
                    write_frame_direct(
                        direct_stream.get_mut(),
                        &mut direct_send_buf,
                        runtime.as_ref(),
                        reply,
                    )
                    .await?;
                }
                MessageKind::Query
                | MessageKind::QueryWithParams
                | MessageKind::QueryBinary
                | MessageKind::ExecutePrepared
                    if !redwire_query_may_park(&frame) =>
                {
                    let stmt_txn_permit = if direct_primary && active_txn_permit.is_none() {
                        match redwire_transaction_permit(runtime.as_ref()).await {
                            Ok(permit) => permit,
                            Err(error) => {
                                write_frame_direct(
                                    direct_stream.get_mut(),
                                    &mut direct_send_buf,
                                    runtime.as_ref(),
                                    build_error_frame_lossy(
                                        frame.correlation_id,
                                        &error.client_message(),
                                    ),
                                )
                                .await?;
                                continue;
                            }
                        }
                    } else {
                        None
                    };
                    let latency_sensitive =
                        redwire_frame_is_latency_sensitive(&frame, &prepared_latency);
                    let permit =
                        match redwire_execution_permit(runtime.as_ref(), latency_sensitive).await {
                            Ok(permit) => permit,
                            Err(error) => {
                                let err_frame = build_error_frame_lossy(
                                    frame.correlation_id,
                                    &error.client_message(),
                                );
                                write_frame_direct(
                                    direct_stream.get_mut(),
                                    &mut direct_send_buf,
                                    runtime.as_ref(),
                                    err_frame,
                                )
                                .await?;
                                continue;
                            }
                        };
                    let role = session.role;
                    let read_only = session.read_only;
                    let cancellation = matches!(
                        frame.kind,
                        MessageKind::Query | MessageKind::QueryWithParams
                    )
                    .then(|| session_cancellation.clone());
                    let response = match frame.kind {
                        MessageKind::Query | MessageKind::QueryWithParams => {
                            // Attempt non-blocking microsecond fast point SELECT
                            // inline on the Tokio worker. Any fast-path miss,
                            // write (`UPDATE`/`INSERT`), or scan offloads cleanly
                            // to `spawn_blocking` instead of `block_in_place` so
                            // Tokio's I/O reactor workers are never evicted or
                            // stalled under Mixed OLTP on 2-vCPU containers.
                            let inline_hit = if redwire_is_fast_point_select(&frame) {
                                let _watchdog =
                                    fast_watchdog.arm(runtime.execution_queue_timeout());
                                let _cancellation_scope =
                                    cancellation.as_ref().map(|c| c.clone().install());
                                execute_with_redwire_session_context(
                                    &base_op_ctx,
                                    role,
                                    read_only,
                                    || try_run_fast_point_select_inline(runtime.as_ref(), &frame),
                                )
                            } else {
                                None
                            };
                            if let Some(hit) = inline_hit {
                                drop(permit);
                                hit
                            } else {
                                let corr = frame.correlation_id;
                                let runtime_c = Arc::clone(&runtime);
                                let moved_stmts = std::mem::take(&mut prepared_stmts);
                                let watchdog_c = Arc::clone(&fast_watchdog);
                                let op_ctx_c = base_op_ctx.clone();
                                let peer = crate::runtime::execution_context::current_peer_ip();
                                let task_connection = Arc::clone(&connection);
                                let statement = tokio::task::spawn_blocking(move || {
                                    let _connection = task_connection;
                                    let _permit = permit;
                                    let _peer = crate::runtime::execution_context::RequestPeerGuard::install(peer);
                                    let _watchdog =
                                        watchdog_c.arm(runtime_c.execution_queue_timeout());
                                    let _cancellation_scope = cancellation.map(|c| c.install());
                                    #[cfg(test)]
                                    redwire_test_blocking_gate(corr);
                                    let resp = execute_with_redwire_session_context(
                                        &op_ctx_c,
                                        role,
                                        read_only,
                                        || match frame.kind {
                                            MessageKind::Query => QueryResponse::Frame(run_query(
                                                runtime_c.as_ref(),
                                                moved_stmts.registry(),
                                                &frame,
                                            )),
                                            MessageKind::QueryWithParams => {
                                                run_query_with_params_response(
                                                    runtime_c.as_ref(),
                                                    moved_stmts.registry(),
                                                    &frame,
                                                )
                                            }
                                            _ => unreachable!(),
                                        },
                                    );
                                    (moved_stmts, resp)
                                });
                                let watched = direct_primary
                                    .then_some((&mut direct_stream, &session_cancellation));
                                match direct_statement_done(statement, watched).await {
                                    Ok((returned_stmts, resp)) => {
                                        prepared_stmts = returned_stmts;
                                        resp
                                    }
                                    Err(join_err) => QueryResponse::Frame(build_error_frame_lossy(
                                        corr,
                                        &RedWireExecutionError::Task(join_err).client_message(),
                                    )),
                                }
                            }
                        }
                        MessageKind::QueryBinary | MessageKind::ExecutePrepared => {
                            let corr = frame.correlation_id;
                            let runtime_c = Arc::clone(&runtime);
                            let moved_stmts = std::mem::take(&mut prepared_stmts);
                            let watchdog_c = Arc::clone(&fast_watchdog);
                            let op_ctx_c = base_op_ctx.clone();
                            let peer = crate::runtime::execution_context::current_peer_ip();
                            let task_connection = Arc::clone(&connection);
                            let statement = tokio::task::spawn_blocking(move || {
                                let _connection = task_connection;
                                let _permit = permit;
                                let _peer =
                                    crate::runtime::execution_context::RequestPeerGuard::install(
                                        peer,
                                    );
                                let _watchdog = watchdog_c.arm(runtime_c.execution_queue_timeout());
                                let resp = execute_with_redwire_session_context(
                                    &op_ctx_c,
                                    role,
                                    read_only,
                                    || {
                                        match frame.kind {
                                        MessageKind::QueryBinary => {
                                            match crate::wire::listener::handle_query_binary_or_moved(
                                                runtime_c.as_ref(),
                                                &frame.payload,
                                            ) {
                                                Ok(legacy) => QueryResponse::Legacy(
                                                    legacy,
                                                    frame.correlation_id,
                                                ),
                                                Err(moved) => QueryResponse::Frame(
                                                    reddb_wire::build_moved_redirect_frame(
                                                        frame.correlation_id,
                                                        &moved,
                                                    ),
                                                ),
                                            }
                                        }
                                        MessageKind::ExecutePrepared => {
                                            match crate::wire::listener::handle_execute_prepared_or_moved(
                                                runtime_c.as_ref(),
                                                &frame.payload,
                                                &moved_stmts,
                                            ) {
                                                Ok(legacy) => QueryResponse::Legacy(
                                                    legacy,
                                                    frame.correlation_id,
                                                ),
                                                Err(moved) => QueryResponse::Frame(
                                                    reddb_wire::build_moved_redirect_frame(
                                                        frame.correlation_id,
                                                        &moved,
                                                    ),
                                                ),
                                            }
                                        }
                                        _ => unreachable!(),
                                    }
                                    },
                                );
                                (moved_stmts, resp)
                            });
                            let watched = direct_primary
                                .then_some((&mut direct_stream, &session_cancellation));
                            match direct_statement_done(statement, watched).await {
                                Ok((returned_stmts, resp)) => {
                                    prepared_stmts = returned_stmts;
                                    resp
                                }
                                Err(join_err) => QueryResponse::Frame(build_error_frame_lossy(
                                    corr,
                                    &RedWireExecutionError::Task(join_err).client_message(),
                                )),
                            }
                        }
                        _ => unreachable!("only query frames enter the direct dispatcher"),
                    };
                    match response {
                        QueryResponse::Frame(reply) => {
                            write_frame_direct(
                                direct_stream.get_mut(),
                                &mut direct_send_buf,
                                runtime.as_ref(),
                                reply,
                            )
                            .await?;
                        }
                        QueryResponse::Legacy(legacy, corr) => {
                            write_legacy_response_direct(
                                direct_stream.get_mut(),
                                &mut direct_send_buf,
                                runtime.as_ref(),
                                legacy,
                                corr,
                            )
                            .await?;
                        }
                    }
                    if direct_primary {
                        sync_redwire_txn_permit(
                            runtime.as_ref(),
                            connection.id(),
                            &mut active_txn_permit,
                            stmt_txn_permit,
                        );
                    }
                }
                _ => {
                    leftover_read_bytes = direct_stream.buffer().to_vec();
                    stream = direct_stream.into_inner();
                    pending_first_frame = Some(frame);
                    break;
                }
            }
        }
    }

    // After handshake (or upon lazy upgrade from the direct single-task loop),
    // split the socket so reads and writes are independent: this is what makes
    // RedWire multiplex (PRD #759 S3) — two concurrent output-stream workers
    // can interleave their chunks back to the client without contending on the
    // reader side. All outbound bytes are routed through a bounded,
    // byte-admitted mpsc; one drain task writes complete frames.
    let (reader, writer) = tokio::io::split(stream);
    let mut reader = tokio::io::BufReader::with_capacity(
        8192,
        std::io::Cursor::new(leftover_read_bytes).chain(reader),
    );
    let (out_tx, out_rx) = mpsc::channel::<bytes::Bytes>(OUTBOUND_QUEUE_FRAMES);
    let out_tx = super::output_stream::FrameTx::new(out_tx, Arc::clone(&runtime));
    let _writer_task = out_tx.spawn_writer(out_rx, writer);

    // Keep reading independently of synchronous engine execution. Otherwise
    // EOF cannot be observed while this task awaits `spawn_blocking`, so a
    // disconnected client can strand the worker and its execution permit.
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

    // Per-connection output-stream registry (issue #762). Tracks
    // active stream workers so a `StreamCancel` for one stream_id
    // does not disturb the rest of the connection.
    let stream_registry = Arc::new(super::output_stream::StreamRegistry::new());
    let mut output_stream_tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();

    // Per-connection input-stream registry (issue #764 / S5). Input
    // streams are driven inline from this reader loop — each
    // `StreamChunk` commits synchronously — so the registry is a plain
    // owned map rather than the `Arc<Mutex<…>>` the spawned output
    // workers share. Output and input streams are keyed by `stream_id`
    // in separate registries, so the two multiplex on one connection
    // without colliding (AC #2).
    let mut input_registry = super::input_stream::InputStreamRegistry::new();

    // In-flight live queue-wait tasks (issue #920). Unlike the
    // output-stream workers — which notice a closed connection the
    // instant they try to push and self-terminate — a queue-wait task
    // parks on the registry's async wake head and would otherwise linger
    // until its `wait_ms` deadline after the client disconnects, holding
    // a registry slot reference and a tokio worker the whole time. Owning
    // the tasks in a `JoinSet` scoped to this connection fixes that: when
    // the frame loop returns (Bye / EOF / I/O error), the set is dropped
    // and every still-parked wait is aborted, dropping its waiter and so
    // releasing the slot reference promptly (AC #1, AC #3). The
    // registry's own `cancel_all` still drives the server-shutdown path
    // (AC #2/#4) independently of this connection-scoped abort.
    let mut queue_wait_tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
    let queue_subs = Arc::new(super::queue_stream::QueueSubscriptionRegistry::new());

    loop {
        while output_stream_tasks.try_join_next().is_some() {}
        // Reap finished wait tasks so the set does not accumulate joined
        // handles over a long-lived connection. Non-blocking — only
        // already-complete tasks are drained.
        while queue_wait_tasks.try_join_next().is_some() {}

        let frame = if let Some(first) = pending_first_frame.take() {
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
                Err(reddb_wire::redwire::RedWireIoError::Io(err))
                    if err.kind() == io::ErrorKind::UnexpectedEof =>
                {
                    return Ok(())
                }
                Err(err) => return Err(redwire_io_err(err)),
            }
        };
        if account.as_mut().is_some_and(|account| account.ended()) {
            let refused = build_error_frame_lossy(frame.correlation_id, ACCOUNT_ENDED);
            return queue_send(&out_tx, refused).await;
        }

        if !authorized_mask.allows(frame.kind) {
            let err_ctx =
                redwire_operation_context(&session, connection.id(), frame.correlation_id);
            if let Err(error) =
                authorize_redwire_frame(&err_ctx, frame.kind, &RedWireAuthenticatedSessionPolicy)
            {
                let err_frame = build_error_frame_lossy(frame.correlation_id, &error.to_string());
                queue_send(&out_tx, err_frame).await?;
                continue;
            }
        }

        // Catalog-driven direction gate: server-only kinds (PreparedOk,
        // AuthOk/Fail, BulkOk, …) must never arrive *from* a client.
        // The catalog (`MessageKind::direction`) is the single source
        // of truth — see `frame.rs::catalog_tests::direction_matrix_is_pinned`.
        if frame.kind.direction() == MessageDirection::ServerToClient {
            let err_frame = build_error_frame_lossy(
                frame.correlation_id,
                &format!("redwire: {:?} is server-only", frame.kind),
            );
            queue_send(&out_tx, err_frame).await?;
            continue;
        }
        if session.read_only {
            if let Some(reason) = redwire_frame_rejected_in_read_only(&frame) {
                let err_frame = build_error_frame_lossy(frame.correlation_id, reason);
                queue_send(&out_tx, err_frame).await?;
                continue;
            }
        }

        // Acquire transaction-grain admission *before* taking an execution
        // slot. Sessions already inside an explicit transaction reuse
        // `active_txn_permit` so active transactions can always finish/COMMIT.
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
            let latency_sensitive = redwire_frame_is_latency_sensitive(&frame, &prepared_latency);
            let permit = match redwire_execution_permit(runtime.as_ref(), latency_sensitive).await {
                Ok(permit) => permit,
                Err(error) => {
                    send_execution_error(&out_tx, frame.correlation_id, error).await?;
                    continue;
                }
            };
            let role = session.role;
            let read_only = session.read_only;
            let correlation_id = frame.correlation_id;
            let cancellation = matches!(
                frame.kind,
                MessageKind::Query | MessageKind::QueryWithParams
            )
            .then(|| session_cancellation.clone());

            // A point read waits for no replica, so a primary answers it here,
            // as a single server does. One that needs the disk or large rows,
            // and every other statement, leaves the I/O workers below.
            if session.browser_login.is_none()
                && redwire_is_fast_point_select(&frame)
                && primary_answers_point_reads_inline(runtime.as_ref())
            {
                let hit = {
                    let _watchdog = fast_watchdog.arm(runtime.execution_queue_timeout());
                    let _cancellation_scope = cancellation
                        .clone()
                        .map(|cancellation| cancellation.install());
                    execute_with_redwire_session_context(&base_op_ctx, role, read_only, || {
                        try_run_fast_point_select_inline(runtime.as_ref(), &frame)
                    })
                };
                if let Some(hit) = hit {
                    drop(permit);
                    match hit {
                        QueryResponse::Frame(reply) => queue_send(&out_tx, reply).await?,
                        QueryResponse::Legacy(legacy, corr) => {
                            out_tx.send_legacy_response(legacy, corr).await?;
                        }
                    }
                    sync_redwire_txn_permit(
                        runtime.as_ref(),
                        connection.id(),
                        &mut active_txn_permit,
                        stmt_txn_permit,
                    );
                    continue;
                }
            }

            // Fast inline path on multi-threaded Tokio runtimes: avoids the
            // per-query `spawn_blocking` thread hop, `tokio::spawn(enforce_deadline)`
            // timer registration, and `Arc`/`PreparedStatements` moves while keeping
            // admission permits, cancellation, and `/health/ready` watchdog safety.
            if session.browser_login.is_none()
                && !redwire_query_may_park(&frame)
                && can_run_redwire_inline(runtime.as_ref())
            {
                let exec = || {
                    let _permit = permit;
                    let _watchdog = fast_watchdog.arm(runtime.execution_queue_timeout());
                    let _cancellation_scope =
                        cancellation.map(|cancellation| cancellation.install());
                    execute_with_redwire_session_context(&base_op_ctx, role, read_only, || {
                        match frame.kind {
                            MessageKind::Query => QueryResponse::Frame(run_query(
                                runtime.as_ref(),
                                prepared_stmts.registry(),
                                &frame,
                            )),
                            MessageKind::QueryWithParams => run_query_with_params_response(
                                runtime.as_ref(),
                                prepared_stmts.registry(),
                                &frame,
                            ),
                            MessageKind::QueryBinary => {
                                match crate::wire::listener::handle_query_binary_or_moved(
                                    runtime.as_ref(),
                                    &frame.payload,
                                ) {
                                    Ok(legacy) => {
                                        QueryResponse::Legacy(legacy, frame.correlation_id)
                                    }
                                    Err(moved) => QueryResponse::Frame(
                                        reddb_wire::build_moved_redirect_frame(
                                            frame.correlation_id,
                                            &moved,
                                        ),
                                    ),
                                }
                            }
                            MessageKind::ExecutePrepared => {
                                match crate::wire::listener::handle_execute_prepared_or_moved(
                                    runtime.as_ref(),
                                    &frame.payload,
                                    &prepared_stmts,
                                ) {
                                    Ok(legacy) => {
                                        QueryResponse::Legacy(legacy, frame.correlation_id)
                                    }
                                    Err(moved) => QueryResponse::Frame(
                                        reddb_wire::build_moved_redirect_frame(
                                            frame.correlation_id,
                                            &moved,
                                        ),
                                    ),
                                }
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
                match response {
                    QueryResponse::Frame(reply) => queue_send(&out_tx, reply).await?,
                    QueryResponse::Legacy(legacy, corr) => {
                        out_tx.send_legacy_response(legacy, corr).await?;
                    }
                }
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

            // The synchronous engine can park on QUEUE READ WAIT. Keep
            // it off Tokio's I/O workers, and install its thread-local
            // security/transaction context on the blocking worker itself.
            let task_runtime = Arc::clone(&runtime);
            let task_connection = Arc::clone(&connection);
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
                    // A started blocking task cannot be aborted. Retain the
                    // lease until execution ends, even if the session is dropped.
                    let _connection = task_connection;
                    let response = execute_with_redwire_session_context(
                        &operation_context,
                        role,
                        read_only,
                        || match frame.kind {
                            MessageKind::Query => QueryResponse::Frame(run_query(
                                &task_runtime,
                                statements.registry(),
                                &frame,
                            )),
                            MessageKind::QueryWithParams => run_query_with_params_response(
                                &task_runtime,
                                statements.registry(),
                                &frame,
                            ),
                            MessageKind::QueryBinary => {
                                match crate::wire::listener::handle_query_binary_or_moved(
                                    &task_runtime,
                                    &frame.payload,
                                ) {
                                    Ok(legacy) => {
                                        QueryResponse::Legacy(legacy, frame.correlation_id)
                                    }
                                    Err(moved) => QueryResponse::Frame(
                                        reddb_wire::build_moved_redirect_frame(
                                            frame.correlation_id,
                                            &moved,
                                        ),
                                    ),
                                }
                            }
                            MessageKind::ExecutePrepared => {
                                match crate::wire::listener::handle_execute_prepared_or_moved(
                                    &task_runtime,
                                    &frame.payload,
                                    &statements,
                                ) {
                                    Ok(legacy) => {
                                        QueryResponse::Legacy(legacy, frame.correlation_id)
                                    }
                                    Err(moved) => QueryResponse::Frame(
                                        reddb_wire::build_moved_redirect_frame(
                                            frame.correlation_id,
                                            &moved,
                                        ),
                                    ),
                                }
                            }
                            _ => {
                                unreachable!("only query frames enter the blocking dispatcher")
                            }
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
                    prepared_stmts = crate::wire::listener::PreparedStatements::default();
                    continue;
                }
            };
            prepared_stmts = statements;
            match response {
                QueryResponse::Frame(frame) => queue_send(&out_tx, frame).await?,
                QueryResponse::Legacy(response, correlation_id) => {
                    out_tx
                        .send_legacy_response(response, correlation_id)
                        .await?
                }
            }
            sync_redwire_txn_permit(
                runtime.as_ref(),
                connection.id(),
                &mut active_txn_permit,
                stmt_txn_permit,
            );
            continue;
        }

        // Other data commands, including input stream writes, still validate
        // on a blocking worker before their individual handlers run.
        // Non-query frames below may move `operation_context` into blocking or
        // streaming tasks; materialize per-frame context here only.
        let operation_context =
            redwire_operation_context(&session, connection.id(), frame.correlation_id);
        if let Some(login) = session.browser_login.as_ref().filter(|_| {
            !matches!(
                frame.kind,
                MessageKind::Bye
                    | MessageKind::Ping
                    | MessageKind::StreamCancel
                    | MessageKind::Cancel
            )
        }) {
            let task_runtime = Arc::clone(&runtime);
            let login = Arc::clone(login);
            match redwire_spawn_blocking_classified(&runtime, true, move || {
                require_live_browser_login(&task_runtime, &login)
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
                let response = reply_frame_or_io_error(
                    frame.correlation_id,
                    MessageKind::Result,
                    reddb_wire::encode_topology(&topology),
                )?;
                queue_send(&out_tx, response).await?;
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
            // BulkInsert handles both single-row and bulk shapes off
            // the same frame kind: payload `payload` = single,
            // payload `payloads` = array.
            MessageKind::BulkInsert => {
                let task_runtime = Arc::clone(&runtime);
                let role = session.role;
                let correlation_id = frame.correlation_id;
                let result = redwire_spawn_blocking_classified(runtime.as_ref(), true, move || {
                    execute_with_redwire_context(&operation_context, role, || {
                        run_insert_dispatch(&task_runtime, &frame)
                    })
                })
                .await;
                match result {
                    Ok(response) => queue_send(&out_tx, response).await?,
                    Err(error) => send_execution_error(&out_tx, correlation_id, error).await?,
                }
            }
            MessageKind::TypedInsert => {
                let role = session.role;
                let correlation_id = frame.correlation_id;
                if can_run_redwire_inline(runtime.as_ref()) {
                    let permit = match redwire_execution_permit(runtime.as_ref(), true).await {
                        Ok(permit) => permit,
                        Err(error) => {
                            send_execution_error(&out_tx, correlation_id, error).await?;
                            continue;
                        }
                    };
                    let response = tokio::task::block_in_place(|| {
                        let _permit = permit;
                        let _watchdog = fast_watchdog.arm(runtime.execution_queue_timeout());
                        execute_with_redwire_context(&operation_context, role, || {
                            run_typed_insert(runtime.as_ref(), &frame)
                        })
                    });
                    queue_send(&out_tx, response).await?;
                } else {
                    let task_runtime = Arc::clone(&runtime);
                    let result =
                        redwire_spawn_blocking_classified(runtime.as_ref(), true, move || {
                            execute_with_redwire_context(&operation_context, role, || {
                                run_typed_insert(&task_runtime, &frame)
                            })
                        })
                        .await;
                    match result {
                        Ok(response) => queue_send(&out_tx, response).await?,
                        Err(error) => send_execution_error(&out_tx, correlation_id, error).await?,
                    }
                }
            }
            MessageKind::QueuePush => {
                let role = session.role;
                let correlation_id = frame.correlation_id;
                if can_run_redwire_inline(runtime.as_ref()) {
                    let permit = match redwire_execution_permit(runtime.as_ref(), true).await {
                        Ok(permit) => permit,
                        Err(error) => {
                            send_execution_error(&out_tx, correlation_id, error).await?;
                            continue;
                        }
                    };
                    let response = tokio::task::block_in_place(|| {
                        let _permit = permit;
                        let _watchdog = fast_watchdog.arm(runtime.execution_queue_timeout());
                        execute_with_redwire_context(&operation_context, role, || {
                            super::queue_stream::run_queue_push(runtime.as_ref(), &frame)
                        })
                    });
                    queue_send(&out_tx, response).await?;
                } else {
                    let task_runtime = Arc::clone(&runtime);
                    let result =
                        redwire_spawn_blocking_classified(runtime.as_ref(), true, move || {
                            execute_with_redwire_context(&operation_context, role, || {
                                super::queue_stream::run_queue_push(&task_runtime, &frame)
                            })
                        })
                        .await;
                    match result {
                        Ok(response) => queue_send(&out_tx, response).await?,
                        Err(error) => send_execution_error(&out_tx, correlation_id, error).await?,
                    }
                }
            }
            MessageKind::QueueAck => {
                let role = session.role;
                let correlation_id = frame.correlation_id;
                let subs = Arc::clone(&queue_subs);
                if can_run_redwire_inline(runtime.as_ref()) {
                    let permit = match redwire_execution_permit(runtime.as_ref(), true).await {
                        Ok(permit) => permit,
                        Err(error) => {
                            send_execution_error(&out_tx, correlation_id, error).await?;
                            continue;
                        }
                    };
                    let response = tokio::task::block_in_place(|| {
                        let _permit = permit;
                        let _watchdog = fast_watchdog.arm(runtime.execution_queue_timeout());
                        execute_with_redwire_context(&operation_context, role, || {
                            super::queue_stream::run_queue_ack(runtime.as_ref(), &frame, &subs)
                        })
                    });
                    queue_send(&out_tx, response).await?;
                } else {
                    let task_runtime = Arc::clone(&runtime);
                    let result =
                        redwire_spawn_blocking_classified(runtime.as_ref(), true, move || {
                            execute_with_redwire_context(&operation_context, role, || {
                                super::queue_stream::run_queue_ack(&task_runtime, &frame, &subs)
                            })
                        })
                        .await;
                    match result {
                        Ok(response) => queue_send(&out_tx, response).await?,
                        Err(error) => send_execution_error(&out_tx, correlation_id, error).await?,
                    }
                }
            }
            MessageKind::BulkInsertBinary => {
                let task_runtime = Arc::clone(&runtime);
                let role = session.role;
                let correlation_id = frame.correlation_id;
                let result = redwire_spawn_blocking(runtime.as_ref(), move || {
                    execute_with_redwire_context(&operation_context, role, || {
                        crate::wire::listener::handle_bulk_insert_binary(
                            &task_runtime,
                            &frame.payload,
                        )
                    })
                })
                .await;
                match result {
                    Ok(raw) => {
                        queue_send(
                            &out_tx,
                            rewrap_length_prefixed_handler_response(&raw, correlation_id),
                        )
                        .await?
                    }
                    Err(error) => send_execution_error(&out_tx, correlation_id, error).await?,
                }
            }
            MessageKind::BulkInsertPrevalidated => {
                let task_runtime = Arc::clone(&runtime);
                let role = session.role;
                let correlation_id = frame.correlation_id;
                let result = redwire_spawn_blocking(runtime.as_ref(), move || {
                    execute_with_redwire_context(&operation_context, role, || {
                        crate::wire::listener::handle_bulk_insert_binary_prevalidated(
                            &task_runtime,
                            &frame.payload,
                        )
                    })
                })
                .await;
                match result {
                    Ok(raw) => {
                        queue_send(
                            &out_tx,
                            rewrap_length_prefixed_handler_response(&raw, correlation_id),
                        )
                        .await?
                    }
                    Err(error) => send_execution_error(&out_tx, correlation_id, error).await?,
                }
            }
            // Streaming bulk insert (PG COPY equivalent).
            MessageKind::BulkStreamStart => {
                let raw =
                    crate::wire::listener::handle_stream_start(&frame.payload, &mut stream_session);
                queue_send(
                    &out_tx,
                    rewrap_length_prefixed_handler_response(&raw, frame.correlation_id),
                )
                .await?;
            }
            MessageKind::BulkStreamRows => {
                let permit = match redwire_execution_permit(runtime.as_ref(), false).await {
                    Ok(permit) => permit,
                    Err(error) => {
                        send_execution_error(&out_tx, frame.correlation_id, error).await?;
                        continue;
                    }
                };
                let task_runtime = Arc::clone(&runtime);
                let role = session.role;
                let correlation_id = frame.correlation_id;
                let task_session = stream_session.take();
                let result =
                    redwire_spawn_blocking_with_permit(runtime.as_ref(), permit, move || {
                        let mut task_session = task_session;
                        let raw = execute_with_redwire_context(&operation_context, role, || {
                            crate::wire::listener::handle_stream_rows(
                                &task_runtime,
                                &frame.payload,
                                &mut task_session,
                            )
                        });
                        (raw, task_session)
                    })
                    .await;
                match result {
                    Ok((raw, returned_session)) => {
                        stream_session = returned_session;
                        if !raw.is_empty() {
                            queue_send(
                                &out_tx,
                                rewrap_length_prefixed_handler_response(&raw, correlation_id),
                            )
                            .await?;
                        }
                    }
                    Err(error) => send_execution_error(&out_tx, correlation_id, error).await?,
                }
            }
            MessageKind::BulkStreamCommit => {
                let permit = match redwire_execution_permit(runtime.as_ref(), false).await {
                    Ok(permit) => permit,
                    Err(error) => {
                        send_execution_error(&out_tx, frame.correlation_id, error).await?;
                        continue;
                    }
                };
                let task_runtime = Arc::clone(&runtime);
                let role = session.role;
                let correlation_id = frame.correlation_id;
                let task_session = stream_session.take();
                let result =
                    redwire_spawn_blocking_with_permit(runtime.as_ref(), permit, move || {
                        let mut task_session = task_session;
                        let raw = execute_with_redwire_context(&operation_context, role, || {
                            crate::wire::listener::handle_stream_commit(
                                &task_runtime,
                                &mut task_session,
                            )
                        });
                        (raw, task_session)
                    })
                    .await;
                match result {
                    Ok((raw, returned_session)) => {
                        stream_session = returned_session;
                        queue_send(
                            &out_tx,
                            rewrap_length_prefixed_handler_response(&raw, correlation_id),
                        )
                        .await?;
                    }
                    Err(error) => send_execution_error(&out_tx, correlation_id, error).await?,
                }
            }
            MessageKind::Prepare => {
                let raw = execute_with_redwire_context(&operation_context, session.role, || {
                    crate::wire::listener::handle_prepare(
                        &runtime,
                        &frame.payload,
                        &mut prepared_stmts,
                    )
                });
                let reply = rewrap_length_prefixed_handler_response(&raw, frame.correlation_id);
                record_prepared_latency_from_reply(&frame.payload, &reply, &mut prepared_latency);
                queue_send(&out_tx, reply).await?;
            }
            MessageKind::Get => {
                let task_runtime = Arc::clone(&runtime);
                let role = session.role;
                let correlation_id = frame.correlation_id;
                let result = redwire_spawn_blocking_classified(runtime.as_ref(), true, move || {
                    execute_with_redwire_context(&operation_context, role, || {
                        run_get(&task_runtime, &frame)
                    })
                })
                .await;
                match result {
                    Ok(response) => queue_send(&out_tx, response).await?,
                    Err(error) => send_execution_error(&out_tx, correlation_id, error).await?,
                }
            }
            MessageKind::Delete => {
                let task_runtime = Arc::clone(&runtime);
                let role = session.role;
                let correlation_id = frame.correlation_id;
                let result = redwire_spawn_blocking_classified(runtime.as_ref(), true, move || {
                    execute_with_redwire_context(&operation_context, role, || {
                        run_delete(&task_runtime, &frame)
                    })
                })
                .await;
                match result {
                    Ok(response) => queue_send(&out_tx, response).await?,
                    Err(error) => send_execution_error(&out_tx, correlation_id, error).await?,
                }
            }
            // Output-stream lifecycle (issue #762 / PRD #759 S3).
            //
            // OpenStream: parse payload, register the stream_id with
            // the per-connection registry, and spawn a worker that
            // emits OpenAck → StreamChunk* → StreamEnd through the
            // shared outbound channel. The dispatch loop returns to
            // reading immediately so concurrent streams interleave
            // on the wire (AC #2).
            MessageKind::OpenStream => {
                use super::output_stream as os;
                let frame_id = frame.correlation_id;
                let sid = frame.stream_id;

                // Input-stream open (issue #764 / S5). Distinguished by
                // `direction: "in"` in the payload; the output path
                // below (the default) keeps owning `sql`-bearing opens.
                // Input streams commit chunks inline in this loop, so
                // they are registered in the owned `input_registry`
                // rather than spawning a worker.
                if super::input_stream::open_stream_is_input(&frame.payload) {
                    use super::input_stream as is;
                    let req = match is::parse_open_input(&frame.payload) {
                        Ok(r) => r,
                        Err(e) => {
                            let err = is::build_input_stream_error_frame(
                                frame_id,
                                sid,
                                e.code(),
                                e.message(),
                                0,
                                0,
                            )?;
                            queue_send(&out_tx, err).await?;
                            continue;
                        }
                    };
                    let in_tx = runtime.connection_in_transaction(connection.id());
                    let config = match crate::server::output_stream::StreamConfig::load(&runtime) {
                        Ok(config) => config,
                        Err(error) => {
                            let err = is::build_input_stream_error_frame(
                                frame_id,
                                sid,
                                "stream_config_unavailable",
                                &error.to_string(),
                                0,
                                runtime.cdc_current_lsn(),
                            )?;
                            queue_send(&out_tx, err).await?;
                            continue;
                        }
                    };
                    let snapshot_lsn = runtime.cdc_current_lsn();
                    let clock = crate::server::output_stream::SystemClock;
                    let lease = match is::open_input_lease(config, snapshot_lsn, in_tx, &clock) {
                        Ok(l) => l,
                        Err(e) => {
                            let err = is::build_input_stream_error_frame(
                                frame_id,
                                sid,
                                e.code(),
                                e.message(),
                                0,
                                snapshot_lsn,
                            )?;
                            queue_send(&out_tx, err).await?;
                            continue;
                        }
                    };
                    let lease_id = lease.id;
                    let lease_snapshot = lease.snapshot_lsn;
                    let state = is::InputStreamState::new(lease, req.target, req.columns);
                    if let Err(e) = input_registry.register(sid, state) {
                        let err = is::build_input_stream_error_frame(
                            frame_id,
                            sid,
                            e.code(),
                            e.message(),
                            0,
                            snapshot_lsn,
                        )?;
                        queue_send(&out_tx, err).await?;
                        continue;
                    }
                    let ack =
                        os::build_open_ack_frame(frame_id, sid, lease_id, lease_snapshot, false)
                            .map_err(|e| io::Error::other(format!("build OpenAck: {e}")))?;
                    queue_send(&out_tx, ack).await?;
                    continue;
                }

                let req = match os::parse_open_stream(&frame.payload) {
                    Ok(r) => r,
                    Err(e) => {
                        let err =
                            os::build_stream_error_frame(frame_id, sid, e.code(), e.message())?;
                        queue_send(&out_tx, err).await?;
                        continue;
                    }
                };
                if session.read_only {
                    let _ro =
                        crate::runtime::execution_context::SessionReadOnlyGuard::install(true);
                    if let Err(err) =
                        crate::runtime::query_request::check_session_read_only_sql(&req.sql, None)
                    {
                        let err = os::build_stream_error_frame(
                            frame_id,
                            sid,
                            "read_only",
                            &err.to_string(),
                        )?;
                        queue_send(&out_tx, err).await?;
                        continue;
                    }
                }
                let cancel_rx = match stream_registry.register(sid).await {
                    Ok(rx) => rx,
                    Err(e) => {
                        let err =
                            os::build_stream_error_frame(frame_id, sid, e.code(), e.message())?;
                        queue_send(&out_tx, err).await?;
                        continue;
                    }
                };
                let runtime_ref = Arc::clone(&runtime);
                let registry_ref = Arc::clone(&stream_registry);
                let send = out_tx.clone();
                let mut stream_context = operation_context.clone();
                let stream_role = session.role;
                let in_tx = runtime.connection_in_transaction(connection.id());
                // Streams execute in autocommit independently of a later BEGIN
                // on the session. The worker owns its ID until safe teardown;
                // the JoinSet aborts workers when the frame loop disconnects.
                let stream_connection = runtime
                    .acquire_wire_connection()
                    .map_err(|error| io::Error::other(error.to_string()))?;
                stream_context.connection_id = Some(stream_connection.id());
                output_stream_tasks.spawn(async move {
                    let _connection = stream_connection;
                    os::run_output_stream(
                        runtime_ref,
                        frame_id,
                        sid,
                        req,
                        in_tx,
                        cancel_rx,
                        send,
                        stream_context,
                        stream_role,
                    )
                    .await;
                    registry_ref.unregister(sid).await;
                });
            }
            // Live queue wait (issue #917 / PRD #915). Parse the open
            // request, then spawn a task that awaits the runtime's async
            // wait edge (parks on the registry's async wake head — no
            // blocking OS thread) and pushes a `QueueEventPush` the
            // instant a message becomes deliverable. The dispatch loop
            // returns to reading immediately so the wait multiplexes
            // with other frames on the connection.
            MessageKind::QueueWaitOpen => {
                use super::queue_wait as qw;
                let frame_id = frame.correlation_id;
                let sid = frame.stream_id;
                let req = match qw::parse_queue_wait_open(&frame.payload) {
                    Ok(r) => r,
                    Err(e) => {
                        let err =
                            qw::build_queue_wait_error_frame(frame_id, sid, e.code(), e.message())
                                .map_err(|e| {
                                    io::Error::other(format!("build queue-wait error: {e}"))
                                })?;
                        queue_send(&out_tx, err).await?;
                        continue;
                    }
                };
                // Server max-wait cap (issue #919, AC #3). Reject an
                // over-cap budget with an explicit error *before*
                // spawning the wait task — no waiter is registered and
                // the budget is never silently shortened.
                if let Err(msg) = runtime.redwire_queue_wait_cap_check(req.wait_ms) {
                    let err = qw::build_queue_wait_error_frame(
                        frame_id,
                        sid,
                        qw::WAIT_EXCEEDS_CAP_CODE,
                        &msg,
                    )
                    .map_err(|e| io::Error::other(format!("build queue-wait cap error: {e}")))?;
                    queue_send(&out_tx, err).await?;
                    continue;
                }
                let runtime_ref = Arc::clone(&runtime);
                let out = out_tx.clone();
                let queue_name = req.queue.clone();
                let wait_ms = req.wait_ms;
                let caller = session.queue_caller();
                // Owned by the connection-scoped `JoinSet` so a client
                // disconnect (frame loop return) aborts a still-parked
                // wait and releases its registry slot promptly (#920).
                queue_wait_tasks.spawn(async move {
                    use crate::runtime::RedwireWaitOutcome;
                    match runtime_ref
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
                        // Happy path: push each delivered message.
                        Ok(RedwireWaitOutcome::Delivered(messages)) => {
                            for message in messages {
                                match qw::build_event_push_frame(frame_id, sid, &message) {
                                    Ok(push) => {
                                        if queue_send(&out, push).await.is_err() {
                                            return;
                                        }
                                    }
                                    Err(_) => return,
                                }
                            }
                        }
                        // Deadline elapsed with nothing deliverable: a
                        // distinct timeout frame, not an empty push and
                        // not an error (AC #1 / AC #2).
                        Ok(RedwireWaitOutcome::TimedOut) => {
                            if let Ok(t) = qw::build_queue_wait_timeout_frame(
                                frame_id,
                                sid,
                                &queue_name,
                                wait_ms,
                            ) {
                                let _ = queue_send(&out, t).await;
                            }
                        }
                        // Server-side cancellation: a StreamError with
                        // the distinct cancellation code so the client
                        // never confuses it with a timeout (AC #2).
                        Ok(RedwireWaitOutcome::Cancelled) => {
                            if let Ok(ef) = qw::build_queue_wait_error_frame(
                                frame_id,
                                sid,
                                qw::WAIT_CANCELLED_CODE,
                                "queue wait cancelled by server",
                            ) {
                                let _ = queue_send(&out, ef).await;
                            }
                        }
                        // A genuine runtime failure. Server-shutdown
                        // cancellation is surfaced as the distinct
                        // `RedwireWaitOutcome::Cancelled` arm above, so an
                        // `Err` here is never a cancellation (#920 AC #2).
                        Err(err) => {
                            if let Ok(ef) = qw::build_queue_wait_error_frame(
                                frame_id,
                                sid,
                                qw::WAIT_FAILED_CODE,
                                &err.to_string(),
                            ) {
                                let _ = queue_send(&out, ef).await;
                            }
                        }
                    }
                });
            }
            MessageKind::QueueSubscribe => {
                let runtime_ref = Arc::clone(&runtime);
                let out = out_tx.clone();
                let subs = Arc::clone(&queue_subs);
                let caller = session.queue_caller();
                queue_wait_tasks.spawn(super::queue_stream::run_queue_subscribe_task(
                    runtime_ref,
                    out,
                    subs,
                    frame,
                    caller,
                ));
            }
            // Input-stream chunk (issue #764 / S5). A `StreamChunk`
            // from the client carries a chunk of rows for an open
            // input stream. Each chunk commits synchronously and
            // atomically; success is silent (await the next chunk), a
            // `terminal: true` chunk closes the stream with a
            // `StreamEnd`, and a commit failure emits one `StreamError`
            // (carrying `recoverable_rid`) after which no further
            // frames are produced for this `stream_id` (AC #3).
            MessageKind::StreamChunk => {
                use super::input_stream as is;
                use crate::server::output_stream::{Clock, SystemClock};
                let frame_id = frame.correlation_id;
                let sid = frame.stream_id;
                if !input_registry.contains(sid) {
                    // No input stream for this id — protocol violation,
                    // surfaced as StreamError rather than a drop.
                    let err = is::build_input_stream_error_frame(
                        frame_id,
                        sid,
                        "unknown_stream",
                        "no active input stream for this stream_id",
                        0,
                        0,
                    )?;
                    queue_send(&out_tx, err).await?;
                    continue;
                }
                // BEGIN may arrive after OpenStream. Never report a chunk as
                // committed if it would instead join the session transaction.
                if runtime.connection_in_transaction(connection.id()) {
                    let state = input_registry.remove(sid).expect("stream presence checked");
                    let error = crate::server::output_stream::OpenStreamError::TransactionActive;
                    let frame = is::build_input_stream_error_frame(
                        frame_id,
                        sid,
                        error.code(),
                        error.message(),
                        state.chunk_count,
                        state.committed_rid,
                    )?;
                    queue_send(&out_tx, frame).await?;
                    continue;
                }
                let chunk = match is::parse_input_chunk(&frame.payload) {
                    Ok(c) => c,
                    Err(e) => {
                        let state = input_registry
                            .remove(sid)
                            .expect("stream presence checked above");
                        let err = is::build_input_stream_error_frame(
                            frame_id,
                            sid,
                            e.code(),
                            e.message(),
                            state.chunk_count,
                            state.committed_rid,
                        )?;
                        queue_send(&out_tx, err).await?;
                        continue;
                    }
                };
                let execution_permit = match redwire_execution_permit(runtime.as_ref(), false).await
                {
                    Ok(permit) => permit,
                    Err(error) => {
                        // StreamError is terminal for an input stream. Earlier
                        // chunks remain durable and recoverable_rid identifies
                        // the last successful commit.
                        let state = input_registry
                            .remove(sid)
                            .expect("stream presence checked above");
                        let err = is::build_input_stream_error_frame(
                            frame_id,
                            sid,
                            error.code(),
                            &error.client_message(),
                            state.chunk_count,
                            state.committed_rid,
                        )?;
                        queue_send(&out_tx, err).await?;
                        continue;
                    }
                };
                let commit_result = {
                    let _execution_permit = execution_permit;
                    let state = input_registry
                        .get_mut(sid)
                        .expect("stream presence checked above");
                    if state.lease.snapshot_expired(SystemClock.now_ms()) {
                        Err((
                            "snapshot_expired".to_string(),
                            "stream snapshot pin TTL elapsed".to_string(),
                        ))
                    } else {
                        run_redwire_blocking(|| {
                            execute_with_redwire_context(&operation_context, session.role, || {
                                state.commit_chunk(&runtime, &chunk.rows)
                            })
                        })
                    }
                };
                match commit_result {
                    Err((code, message)) => {
                        let state = input_registry
                            .remove(sid)
                            .expect("stream presence checked above");
                        let err = is::build_input_stream_error_frame(
                            frame_id,
                            sid,
                            &code,
                            &message,
                            state.chunk_count,
                            state.committed_rid,
                        )?;
                        queue_send(&out_tx, err).await?;
                    }
                    Ok(()) => {
                        if chunk.terminal {
                            let state = input_registry
                                .remove(sid)
                                .expect("stream presence checked above");
                            let end = is::build_input_stream_end_frame(
                                frame_id,
                                sid,
                                state.row_count,
                                state.chunk_count,
                                state.committed_rid,
                                state.snapshot_lsn,
                                false,
                            )?;
                            queue_send(&out_tx, end).await?;
                        }
                    }
                }
            }
            MessageKind::StreamCancel => {
                use super::input_stream as is;
                use super::output_stream as os;
                let sid = frame.stream_id;
                if stream_registry.cancel(sid).await {
                    // Output stream cancelled — its worker emits the
                    // terminal StreamEnd(cancelled=true) itself.
                } else if queue_subs.cancel(sid) {
                    // Credit-based QueueSubscribe stream cancelled — its
                    // worker emits the terminal StreamEnd(cancelled=true).
                } else if let Some(state) = input_registry.remove(sid) {
                    // AC #4 — input-stream cancel: the in-flight (not
                    // yet committed) chunk is discarded by dropping the
                    // state; prior per-chunk commits stay durable. Emit
                    // a terminal StreamEnd with cancelled=true so the
                    // client can drop its bookkeeping.
                    let end = is::build_input_stream_end_frame(
                        frame.correlation_id,
                        sid,
                        state.row_count,
                        state.chunk_count,
                        state.committed_rid,
                        state.snapshot_lsn,
                        true,
                    )?;
                    queue_send(&out_tx, end).await?;
                } else {
                    // AC #6: protocol violation surfaces as a
                    // StreamError envelope, not a connection drop.
                    let err = os::build_stream_error_frame(
                        frame.correlation_id,
                        sid,
                        "unknown_stream",
                        "no active stream for this stream_id",
                    )?;
                    queue_send(&out_tx, err).await?;
                }
            }
            other => {
                let err_frame = build_error_frame_lossy(
                    frame.correlation_id,
                    &format!("redwire: cannot dispatch {other:?} yet"),
                );
                queue_send(&out_tx, err_frame).await?;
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

/// Frames a connection may have queued for its socket writer before the
/// producers block. Bounded so a peer that stops reading cannot make the
/// server buffer an output stream without limit; the writer task drains it
/// as fast as the socket accepts bytes.
const OUTBOUND_QUEUE_FRAMES: usize = 256;
/// Frames decoded ahead of synchronous execution. This bounded reader pump is
/// what lets EOF cancel a running request without granting peers unbounded
/// buffering for pipelined frames.
const INBOUND_QUEUE_FRAMES: usize = 16;

async fn queue_send(out_tx: &super::output_stream::FrameTx, frame: Frame) -> io::Result<()> {
    out_tx.send_frame(frame).await
}

/// Run the handshake. Returns `Ok(None)` when the client disconnected
/// or the auth was refused (the failure frame is already on the wire).
async fn perform_handshake<S>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth_store: Option<&Arc<AuthStore>>,
    oauth: Option<&crate::auth::oauth::OAuthValidator>,
) -> io::Result<Option<AuthedSession>>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    // Step 1: read minor version byte.
    let mut minor_buf = [0u8; 1];
    stream.read_exact(&mut minor_buf).await?;
    let minor = minor_buf[0];
    if validate_minor_version(minor).is_err() {
        // Future client speaking a version we don't know — refuse
        // immediately. We do not send a frame because the client
        // hasn't agreed on the framing version yet.
        return Ok(None);
    }

    // Step 2: read the Hello frame.
    let hello = read_frame(stream).await?;
    if hello.kind != MessageKind::Hello {
        let fail = encode_frame(&reply_frame_or_io_error(
            hello.correlation_id,
            MessageKind::AuthFail,
            build_auth_fail_payload("first frame after magic must be Hello"),
        )?);
        let _ = stream.write_all(&fail).await;
        return Ok(None);
    }
    let hello_msg = match Hello::from_payload(&hello.payload) {
        Ok(h) => h,
        Err(e) => {
            let fail = encode_frame(&reply_frame_or_io_error(
                hello.correlation_id,
                MessageKind::AuthFail,
                build_auth_fail_payload(&e),
            )?);
            let _ = stream.write_all(&fail).await;
            return Ok(None);
        }
    };

    // Acquire a bounded pre-auth handshake slot before running SCRAM/PBKDF2,
    // Bearer/Argon2, or OAuth validation so reconnect storms shed cleanly
    // before starving live authenticated sessions. Released on return.
    let _pre_auth_permit = match redwire_pre_auth_permit(runtime).await {
        Ok(permit) => permit,
        Err(message) => {
            let fail = encode_frame(&reply_frame_or_io_error(
                hello.correlation_id,
                MessageKind::AuthFail,
                build_auth_fail_payload(message),
            )?);
            let _ = stream.write_all(&fail).await;
            return Ok(None);
        }
    };

    let Some(chosen_version) = choose_hello_minor_version(&hello_msg.versions) else {
        let fail = encode_frame(&reply_frame_or_io_error(
            hello.correlation_id,
            MessageKind::AuthFail,
            build_auth_fail_payload("no overlapping protocol version"),
        )?);
        let _ = stream.write_all(&fail).await;
        return Ok(None);
    };

    let server_anon_ok = auth_store.map(|s| !s.is_enabled()).unwrap_or(true);
    let chosen = match pick_auth_method(&hello_msg.auth_methods, server_anon_ok) {
        Some(m) => m,
        None => {
            let fail = encode_frame(&reply_frame_or_io_error(
                hello.correlation_id,
                MessageKind::AuthFail,
                build_auth_fail_payload("no overlapping auth method"),
            )?);
            let _ = stream.write_all(&fail).await;
            return Ok(None);
        }
    };

    // Step 3: HelloAck.
    //
    // HelloAck is sent before any AuthResponse arrives, so the
    // caller is unauthenticated at this point. The TopologyAdvertiser
    // collapses anonymous to primary-only per ADR 0008 §3 — that's
    // the correct payload for the bootstrap path. Authenticated
    // principals get the full replica list via the gRPC `Topology`
    // RPC after the connection is established.
    let server_features = FEATURE_PARAMS
        | reddb_wire::routing::FEATURE_TOPOLOGY
        | FEATURE_TYPED_MUTATIONS
        | FEATURE_BINARY_RESULTS
        | FEATURE_QUEUE_STREAM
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
    let ack = encode_frame(&ack_frame);
    stream.write_all(&ack).await?;

    // SCRAM is a 3-RTT challenge/response exchange. Branch off to
    // its own state machine before the 1-RTT bearer/anonymous
    // path runs.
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

    // Step 4: AuthResponse (no challenge for the 1-RTT methods —
    // bearer/anonymous send their proof in the first AuthResponse).
    let resp = read_frame(stream).await?;
    let auth_payload = match expect_auth_response_payload(resp.kind, &resp.payload, "AuthResponse")
    {
        Ok(payload) => payload,
        Err(err) => {
            let fail = encode_frame(&reply_frame_or_io_error(
                resp.correlation_id,
                MessageKind::AuthFail,
                build_auth_fail_payload(&err.to_string()),
            )?);
            let _ = stream.write_all(&fail).await;
            return Ok(None);
        }
    };

    // OAuth-JWT branch. The `jwt` field carries either a browser access
    // JWT (the hybrid-token model, issue #936) or a federated IdP token
    // validated by the configured `OAuthValidator`. The browser access
    // token is tried *first* and independently of `oauth` being wired, so
    // a deployment that runs the browser credential layer without any
    // external OAuth IdP still authenticates. mTLS stays native-only
    // (ADR 0036) — the browser presents this access JWT and nothing else.
    if chosen == "oauth-jwt" {
        let raw = match parse_auth_response_oauth_jwt(auth_payload) {
            Ok(raw) if !raw.is_empty() => raw,
            _ => {
                let fail = encode_frame(&reply_frame_or_io_error(
                    resp.correlation_id,
                    MessageKind::AuthFail,
                    build_auth_fail_payload("oauth-jwt: AuthResponse missing 'jwt' string"),
                )?);
                let _ = stream.write_all(&fail).await;
                return Ok(None);
            }
        };

        // Browser JWTs require a live login at connection admission. Only a token
        // outside this authority can proceed to the federated OAuth validator.
        if let Some(authority) = runtime.browser_token_authority() {
            let browser_token = raw.clone();
            let validation = redwire_spawn_blocking_classified(runtime, true, move || {
                let now = (crate::auth::now_ms() / 1000) as i64;
                authority.validate(&browser_token, TokenType::Access, now)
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
                let identity = &login.identity;
                let lease = match acquire_local_connection_lease(
                    auth_store,
                    identity.tenant.as_deref(),
                    &identity.username,
                ) {
                    Ok(lease) => lease,
                    Err(reason) => {
                        send_auth_refusal(stream, resp.correlation_id, &reason).await?;
                        return Ok(None);
                    }
                };
                let session_id = super::auth::new_session_id_for_scram();
                let ok = encode_frame(&reply_frame_or_io_error(
                    resp.correlation_id,
                    MessageKind::AuthOk,
                    build_auth_ok(
                        &session_id,
                        &identity.username,
                        identity.role,
                        server_features,
                    ),
                )?);
                stream.write_all(&ok).await?;
                return Ok(Some(AuthedSession {
                    username: identity.username.clone(),
                    authenticated: true,
                    role: identity.role,
                    tenant: identity.tenant.clone(),
                    browser_login: Some(Arc::new(login)),
                    session_id,
                    read_only: hello_msg.read_only,
                    lease,
                }));
            }
        }

        // 2. Federated OAuth-JWT (RS256/ES256 against a configured IdP).
        let validator = match oauth {
            Some(v) => v,
            None => {
                let fail = encode_frame(&reply_frame_or_io_error(
                    resp.correlation_id,
                    MessageKind::AuthFail,
                    build_auth_fail_payload(
                        "oauth-jwt: token rejected (no browser-token authority or OAuth validator accepted it)",
                    ),
                )?);
                let _ = stream.write_all(&fail).await;
                return Ok(None);
            }
        };
        match super::auth::validate_oauth_jwt_full(validator, &raw) {
            Ok((tenant, username, role)) => {
                let lease = match acquire_local_connection_lease(
                    auth_store,
                    tenant.as_deref(),
                    &username,
                ) {
                    Ok(lease) => lease,
                    Err(reason) => {
                        send_auth_refusal(stream, resp.correlation_id, &reason).await?;
                        return Ok(None);
                    }
                };
                let session_id = super::auth::new_session_id_for_scram();
                let ok = encode_frame(&reply_frame_or_io_error(
                    resp.correlation_id,
                    MessageKind::AuthOk,
                    build_auth_ok(&session_id, &username, role, server_features),
                )?);
                stream.write_all(&ok).await?;
                return Ok(Some(AuthedSession {
                    username,
                    authenticated: true,
                    role,
                    tenant,
                    browser_login: None,
                    session_id,
                    read_only: hello_msg.read_only,
                    lease,
                }));
            }
            Err(reason) => {
                let fail = encode_frame(&reply_frame_or_io_error(
                    resp.correlation_id,
                    MessageKind::AuthFail,
                    build_auth_fail_payload(&format!("oauth-jwt: {reason}")),
                )?);
                let _ = stream.write_all(&fail).await;
                return Ok(None);
            }
        }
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
                let token = parse_auth_response_bearer_token(auth_payload).unwrap_or_default();
                lease.bind_bearer(&token);
            }
            let ok_frame = build_auth_ok_frame_from_payload(
                resp.correlation_id,
                build_auth_ok(&session_id, &username, role, server_features),
            )
            .map_err(|e| io::Error::other(format!("build AuthOk: {e}")))?;
            let ok = encode_frame(&ok_frame);
            stream.write_all(&ok).await?;
            Ok(Some(AuthedSession {
                username,
                authenticated: chosen != "anonymous",
                role,
                tenant,
                browser_login: None,
                session_id,
                read_only: hello_msg.read_only,
                lease,
            }))
        }
        AuthOutcome::Refused(reason) => {
            let fail = encode_frame(&reply_frame_or_io_error(
                resp.correlation_id,
                MessageKind::AuthFail,
                build_auth_fail_payload(&reason),
            )?);
            let _ = stream.write_all(&fail).await;
            Ok(None)
        }
    }
}

/// 3-RTT SCRAM-SHA-256 server handshake (RFC 5802 + RFC 7677).
///
/// ```text
/// C → S  AuthResponse(client-first-message)         (already received as client-first)
/// S → C  AuthRequest(server-first-message)
/// C → S  AuthResponse(client-final-message)
/// S → C  AuthOk(v=server-signature)
/// ```
async fn perform_scram_handshake<S>(
    stream: &mut S,
    auth_store: Option<&Arc<AuthStore>>,
    initial_correlation: u64,
    server_features: u32,
    read_only: bool,
) -> io::Result<Option<AuthedSession>>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let store = match auth_store {
        Some(s) => s,
        None => {
            let fail = encode_frame(&reply_frame_or_io_error(
                initial_correlation,
                MessageKind::AuthFail,
                build_auth_fail_payload("scram-sha-256 requires an AuthStore"),
            )?);
            let _ = stream.write_all(&fail).await;
            return Ok(None);
        }
    };

    let mut handshake = ScramServerHandshake::new(
        super::auth::new_server_nonce(),
        crate::auth::store::random_bytes(16),
    );

    // The wire handshake doesn't yet learn
    // a tenant before the SCRAM exchange completes, so we resolve
    // against the platform tenant. Tenant-scoped users authenticate
    // through the JWT path (which carries the tenant claim) or a
    // future explicit `tenant` extension to the AuthRequest payload.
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
        } => {
            let fail = encode_frame(&reply_frame_or_io_error(
                correlation_id,
                MessageKind::AuthFail,
                build_auth_fail_payload(&reason),
            )?);
            let _ = stream.write_all(&fail).await;
            return Ok(None);
        }
        _ => unreachable!("client-first step must request a verifier or fail"),
    };
    // The failed-login guard runs before the verifier lookup, so a banned
    // source or a delayed account gets no salt and no proof check.
    // An exchange that errors out or is abandoned drops `attempt`, which
    // releases it.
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
    let (challenge_correlation_id, challenge_payload) =
        match handshake.step(ScramServerInput::Verifier(verifier)) {
            ScramServerOutput::Challenge {
                correlation_id,
                payload,
            } => (correlation_id, payload),
            _ => unreachable!("verifier step must produce a SCRAM challenge"),
        };
    let req = encode_frame(&reply_frame_or_io_error(
        challenge_correlation_id,
        MessageKind::AuthRequest,
        challenge_payload,
    )?);
    stream.write_all(&req).await?;

    let client_final = read_frame(stream).await?;
    let (final_correlation_id, username, server_signature) =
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
                let fail = encode_frame(&reply_frame_or_io_error(
                    correlation_id,
                    MessageKind::AuthFail,
                    build_auth_fail_payload(&reason),
                )?);
                let _ = stream.write_all(&fail).await;
                return Ok(None);
            }
            _ => unreachable!("client-final step must authenticate or fail"),
        };
    // Bind the session to the same platform principal whose verifier was
    // checked above; a tenant-local namesake is a different identity.
    let user = store.get_user(None, &username);
    let role = user
        .as_ref()
        .map(|u| u.role)
        .unwrap_or(crate::auth::Role::Read);
    let lease = match acquire_local_connection_lease(auth_store, None, &username) {
        Ok(Some(lease)) => lease,
        Ok(None) | Err(_) => {
            send_auth_refusal(stream, final_correlation_id, "authentication refused").await?;
            return Ok(None);
        }
    };
    let session_id = super::auth::new_session_id_for_scram();
    let ok_payload = super::auth::build_scram_auth_ok(
        &session_id,
        &username,
        role,
        server_features,
        &server_signature,
    );
    let ok = encode_frame(&reply_frame_or_io_error(
        final_correlation_id,
        MessageKind::AuthOk,
        ok_payload,
    )?);
    stream.write_all(&ok).await?;
    Ok(Some(AuthedSession {
        username,
        authenticated: true,
        role,
        tenant: user.and_then(|u| u.tenant_id),
        browser_login: None,
        session_id,
        read_only,
        lease: Some(lease),
    }))
}

async fn read_frame<S>(stream: &mut S) -> io::Result<Frame>
where
    S: AsyncRead + Unpin + Send,
{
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

/// `Query` (0x01) answers with the pinned summary payload — statement type
/// plus affected rows — not the full result envelope. `QueryWithParams`
/// (0x28) is the frame that carries records back; clients pick the frame by
/// the reply shape they want.
/// Non-blocking inline fast point-lookup path for the direct RedWire loop.
/// Returns `Some(QueryResponse)` only when `try_fast_point_select_inline` hits
/// cleanly in RAM; any miss or option requiring full planning returns `None` so
/// the caller offloads to `spawn_blocking` without stalling a Tokio worker.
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
                crate::presentation::query_result::summary_frame(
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
            let binary_result = request.options.binary_result;
            let result = runtime.try_fast_point_select_inline(&request.sql, &params)?;
            if let Err(crate::api::RedDBError::MovedRedirect(moved)) = &result {
                return Some(QueryResponse::Frame(
                    reddb_wire::build_moved_redirect_frame(frame.correlation_id, moved),
                ));
            }
            if binary_result {
                return Some(match result {
                    Ok(ref qr) => QueryResponse::Legacy(
                        crate::wire::listener::encode_result(runtime, qr),
                        frame.correlation_id,
                    ),
                    Err(ref err) => QueryResponse::Frame(build_error_frame_lossy(
                        frame.correlation_id,
                        &crate::api::client_facing_message(err),
                    )),
                });
            }
            Some(QueryResponse::Frame(
                crate::presentation::query_result::envelope_frame(
                    frame.correlation_id,
                    result.as_ref().map_err(crate::api::client_facing_message),
                ),
            ))
        }
        _ => None,
    }
}

fn run_query(runtime: &RedDBRuntime, prepared: &PreparedRegistry, frame: &Frame) -> Frame {
    let sql = match std::str::from_utf8(&frame.payload) {
        Ok(s) => s,
        Err(_) => {
            return build_error_frame_lossy(
                frame.correlation_id,
                "Query payload must be UTF-8 SQL",
            );
        }
    };
    let result =
        QueryRequestExecutor::new(runtime, prepared).execute(QueryRequest::sql(sql, Vec::new()));
    if let Err(crate::api::RedDBError::MovedRedirect(moved)) = &result {
        return reddb_wire::build_moved_redirect_frame(frame.correlation_id, moved);
    }
    crate::presentation::query_result::summary_frame(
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
    let binary_result = request.options.binary_result;
    let mut query = QueryRequest::sql(request.sql, params);
    if let Some(policy) = commit_policy {
        query = query.with_commit_policy(policy);
    }
    let result = QueryRequestExecutor::new(runtime, prepared).execute(query);
    if let Err(crate::api::RedDBError::MovedRedirect(moved)) = &result {
        return QueryResponse::Frame(reddb_wire::build_moved_redirect_frame(
            frame.correlation_id,
            moved,
        ));
    }
    if binary_result {
        return match result {
            Ok(ref qr) => QueryResponse::Legacy(
                crate::wire::listener::encode_result(runtime, qr),
                frame.correlation_id,
            ),
            Err(ref err) => QueryResponse::Frame(build_error_frame_lossy(
                frame.correlation_id,
                &crate::api::client_facing_message(err),
            )),
        };
    }
    QueryResponse::Frame(crate::presentation::query_result::envelope_frame(
        frame.correlation_id,
        result
            .as_ref()
            .map(|result| &**result)
            .map_err(crate::api::client_facing_message),
    ))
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
        RedWireParamValue::Bool(value) => ParamValue::Bool(value),
        RedWireParamValue::Int(value) => ParamValue::Int64(value),
        RedWireParamValue::Float(value) => ParamValue::Float64(value),
        RedWireParamValue::Text(value) => ParamValue::Text(value),
        RedWireParamValue::Bytes(value) => ParamValue::Bytes(value),
        RedWireParamValue::Vector(value) => ParamValue::Vector(value),
        RedWireParamValue::Json(value) => {
            ParamValue::Json(crate::json::canonicalize_v1_owned(value)?)
        }
        RedWireParamValue::Timestamp(value) => ParamValue::Timestamp(value),
        RedWireParamValue::Uuid(value) => ParamValue::Uuid(value),
    })
}

/// Run a write command and reply when the configured commit policy is met.
pub(super) fn reply_after_commit_policy(
    runtime: &RedDBRuntime,
    frame: &Frame,
    write: impl FnOnce() -> Frame,
) -> Frame {
    let confirmed =
        runtime.write_under_commit_policy(write, |reply| reply.kind != MessageKind::Error);
    confirmed.unwrap_or_else(|error| {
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
        metadata: Vec::new(),
        node_links: Vec::new(),
        vector_links: Vec::new(),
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

    // An explicit transaction is committed by the later COMMIT query. For
    // autocommit inserts, mirror the other wire mutation paths and enforce
    // the configured replication acknowledgement policy before replying.
    if runtime.current_xid().is_none() {
        if let Err(error) = runtime.enforce_commit_policy(post_lsn) {
            return build_error_frame_lossy(frame.correlation_id, &error.to_string());
        }
    }

    let payload = format!("{{\"affected\":1,\"ids\":[\"{}\"]}}", output.id.raw()).into_bytes();
    build_dispatch_reply_frame(frame.correlation_id, MessageKind::BulkOk, payload)
}

/// Insert dispatch — handles single-row, bulk, and the analytics
/// batch shape off the same `BulkInsert` (0x04) frame:
///   - `{ "collection": "...", "payload": {...} }` → single insert
///   - `{ "collection": "...", "payloads": [...] }` → bulk insert
///   - `{ "collection": "...", "payloads": [...], "idempotency_key": "...",
///       "batch": true? }` → analytics `BatchInsertEndpoint`
///     (issue #587) — all-or-nothing commit with
///     `AnalyticsSchemaRegistry` validation up front and replay served
///     from the durable receipt shared with the HTTP (#582) and
///     gRPC (#585) mirrors. Either an `idempotency_key` OR `batch:
///     true` flips the dispatch — the literal idempotency key in the
///     frame is the canonical signal in the brief, the boolean lets a
///     client opt into the validation semantics without committing to
///     a cache window.
///
/// Mirrors the JSON-RPC `insert` / `bulk_insert` method shapes
/// from `rpc_stdio.rs` so both transports agree on the payload.
/// `INSERT … RETURNING rid` for one JSON row. A bare SQL INSERT result
/// carries only `affected_rows`; the engine-assigned id is exposed
/// through RETURNING, which is what `insert_result_to_json` reads to
/// fill the BulkOk `id`/`ids` keys.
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
    let request = match decode_insert_dispatch_payload(&frame.payload) {
        Ok(request) => request,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    let collection = request.collection.as_str();
    if let Err(msg) = crate::rpc_stdio::ensure_sql_collection(collection) {
        return build_error_frame_lossy(frame.correlation_id, &msg);
    }
    let payload = request.payload.map(wire_json_to_server_json);
    let payloads = request.payloads.map(|rows| {
        rows.into_iter()
            .map(wire_json_to_server_json)
            .collect::<Vec<_>>()
    });

    // Analytics batch-insert path (issue #587). Either field flips the
    // dispatch — the brief carries `idempotency_key` as the canonical
    // signal; the optional `batch: true` boolean exists for callers
    // that want the validation contract without committing to a
    // replay window.
    let idempotency_key = request.idempotency_key.as_deref();
    if idempotency_key.is_some() || request.batch {
        let items = match payloads.as_deref() {
            Some(rows) => rows,
            None => {
                return build_error_frame_lossy(
                    frame.correlation_id,
                    "BatchInsert: missing 'payloads' array",
                )
            }
        };
        let outcome = crate::server::handlers_entity::process_batch_insert(
            runtime,
            collection,
            items,
            idempotency_key,
        );
        // Mirror the HTTP transport's status convention: 2xx → BulkOk,
        // everything else → Error frame (the body carries the typed
        // code/row_index envelope so the client can decode it without
        // an out-of-band header).
        let kind = if (200..300).contains(&outcome.status) {
            MessageKind::BulkOk
        } else {
            MessageKind::Error
        };
        return build_dispatch_reply_frame(frame.correlation_id, kind, outcome.body);
    }

    if let Some(rows) = payloads.as_ref() {
        let mut objects = Vec::with_capacity(rows.len());
        for entry in rows {
            objects.push(match entry.as_object() {
                Some(o) => o,
                None => {
                    return build_error_frame_lossy(
                        frame.correlation_id,
                        "Insert: each payload must be a JSON object",
                    )
                }
            });
        }

        if crate::rpc_stdio::should_bulk_insert_graph(runtime, collection, &objects) {
            let inserted = match runtime.check_direct_write() {
                Ok(()) => crate::rpc_stdio::bulk_insert_graph(runtime, collection, &objects),
                Err(error) => Err(error),
            };
            return match inserted {
                Ok(body) => {
                    let payload = body.to_string_compact().into_bytes();
                    build_dispatch_reply_frame(frame.correlation_id, MessageKind::BulkOk, payload)
                }
                Err(err) => build_error_frame_lossy(frame.correlation_id, &err.to_string()),
            };
        }

        let mut affected: u64 = 0;
        let mut ids = Vec::with_capacity(objects.len());
        for row in objects {
            let sql = insert_sql_returning_rid(collection, row.iter());
            match runtime.execute_client_query(&sql) {
                Ok(qr) => {
                    affected += qr.affected_rows;
                    if let Some(id) = crate::rpc_stdio::insert_result_to_json(&qr).get("id") {
                        ids.push(id.clone());
                    }
                }
                Err(err) => {
                    return build_error_frame_lossy(
                        frame.correlation_id,
                        &crate::api::client_facing_message(&err),
                    )
                }
            }
        }
        let payload = encode_bulk_ok_payload_from_json_id_literals(
            affected,
            ids.iter().map(|id| id.to_string()),
        );
        return build_dispatch_reply_frame(frame.correlation_id, MessageKind::BulkOk, payload);
    }

    let row = match payload.as_ref().and_then(|x| x.as_object()) {
        Some(o) => o,
        None => {
            return build_error_frame_lossy(
                frame.correlation_id,
                "Insert: missing 'payload' object or 'payloads' array",
            )
        }
    };
    let sql = insert_sql_returning_rid(collection, row.iter());
    match runtime.execute_client_query(&sql) {
        Ok(qr) => {
            let body = crate::rpc_stdio::insert_result_to_json(&qr);
            let payload = body.to_string_compact().into_bytes();
            build_dispatch_reply_frame(frame.correlation_id, MessageKind::BulkOk, payload)
        }
        Err(err) => build_error_frame_lossy(
            frame.correlation_id,
            &crate::api::client_facing_message(&err),
        ),
    }
}

/// Build the primary-only topology payload embedded in HelloAck
/// (issue #167). Threads an anonymous auth context through
/// `TopologyAdvertiser::advertise` because the principal is not yet
/// known at HelloAck time — ADR 0008 §3 collapses anonymous to a
/// primary-only payload, which is exactly the bootstrap shape we
/// want here.
///
/// Returns `None` for non-primary roles or when the engine is not
/// running with replication enabled. Old clients that don't
/// understand the `topology` JSON key ignore it cleanly (ADR §4),
/// so the absent-vs-present distinction is benign.
fn build_topology_for_hello_ack(runtime: &RedDBRuntime) -> Option<reddb_wire::topology::Topology> {
    use crate::auth::middleware::AuthResult;
    use crate::replication::{LagConfig, TopologyAdvertiser};
    use reddb_wire::topology::Endpoint;

    let db = runtime.db();
    let primary_endpoint = Endpoint {
        addr: runtime.config_string("redwire.advertise_addr", ""),
        region: db.options().replication.region.clone(),
    };
    let primary_repl = runtime.primary_replication();
    let (replicas, current_lsn, epoch) = match primary_repl.as_ref() {
        Some(repl) => (
            repl.replica_snapshots(),
            repl.wal_buffer.current_lsn(),
            repl.topology_epoch(),
        ),
        None => (Vec::new(), 0u64, 0u64),
    };
    let lag = LagConfig::from_now();
    Some(TopologyAdvertiser::advertise(
        &replicas,
        &AuthResult::Anonymous,
        epoch,
        primary_endpoint,
        current_lsn,
        &lag,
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

/// Get payload shape: `{ "collection": "...", "id": "..." }`.
/// Bridges to `SELECT * FROM <coll> WHERE rid = <id> LIMIT 1`.
/// Reply: Result frame with the row, or empty `{}` when not found.
fn run_get(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    let request = match decode_get_payload(&frame.payload) {
        Ok(request) => request,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    let collection = request.collection.as_str();
    if let Err(msg) = crate::rpc_stdio::ensure_sql_collection(collection) {
        return build_error_frame_lossy(frame.correlation_id, &msg);
    }
    let Some(rid) = crate::rpc_stdio::rid_from_str(&request.id) else {
        let payload = encode_get_result_payload(false);
        return build_dispatch_reply_frame(frame.correlation_id, MessageKind::Result, payload);
    };
    let sql = format!("SELECT * FROM {collection} WHERE rid = {rid} LIMIT 1");
    match runtime.execute_query(&sql) {
        Ok(qr) => {
            // Preserve the existing Get envelope: presence only.
            let payload = encode_get_result_payload(!qr.result.records.is_empty());
            build_dispatch_reply_frame(frame.correlation_id, MessageKind::Result, payload)
        }
        Err(err) => build_error_frame_lossy(
            frame.correlation_id,
            &crate::api::client_facing_message(&err),
        ),
    }
}

/// Delete payload shape: `{ "collection": "...", "id": "..." }`.
/// Bridges to `DELETE FROM <coll> WHERE rid = <id>`.
/// Reply: DeleteOk frame with `{ affected }`.
fn run_delete(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    reply_after_commit_policy(runtime, frame, || delete(runtime, frame))
}

fn delete(runtime: &RedDBRuntime, frame: &Frame) -> Frame {
    let request = match decode_delete_payload(&frame.payload) {
        Ok(request) => request,
        Err(err) => return build_error_frame_lossy(frame.correlation_id, &err.to_string()),
    };
    let collection = request.collection.as_str();
    if let Err(msg) = crate::rpc_stdio::ensure_sql_collection(collection) {
        return build_error_frame_lossy(frame.correlation_id, &msg);
    }
    let Some(rid) = crate::rpc_stdio::rid_from_str(&request.id) else {
        let payload = encode_delete_ok_payload(0);
        return build_dispatch_reply_frame(frame.correlation_id, MessageKind::DeleteOk, payload);
    };
    let sql = format!("DELETE FROM {collection} WHERE rid = {rid}");
    match runtime.execute_client_query(&sql) {
        Ok(qr) => {
            let payload = encode_delete_ok_payload(qr.affected_rows);
            build_dispatch_reply_frame(frame.correlation_id, MessageKind::DeleteOk, payload)
        }
        Err(err) => build_error_frame_lossy(
            frame.correlation_id,
            &crate::api::client_facing_message(&err),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::runtime::RedDBRuntime;
    use reddb_wire::redwire::{build_request_frame, build_stream_frame};
    use std::cell::Cell;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn all_message_kinds() -> Vec<MessageKind> {
        (u8::MIN..=u8::MAX)
            .filter_map(MessageKind::from_u8)
            .collect()
    }

    #[tokio::test]
    async fn redwire_execution_refuses_when_shared_runtime_queue_is_full() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime.configure_execution_admission(1, 0, 100);
        let admission = runtime.execution_admission();
        let active = admission.acquire().await.expect("active slot");

        let error = redwire_execution_permit(&runtime, false).await.unwrap_err();
        assert_eq!(error.code(), "execution_queue_full");
        drop(active);
    }

    #[tokio::test]
    async fn redwire_execution_reports_queue_deadline_separately() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime.configure_execution_admission(1, 1, 1);
        let admission = runtime.execution_admission();
        let active = admission.acquire().await.expect("active slot");

        let error = redwire_execution_permit(&runtime, false).await.unwrap_err();
        assert_eq!(error.code(), "execution_queue_timeout");
        drop(active);
    }

    #[test]
    fn every_redwire_frame_kind_resolves_to_a_catalog_command() {
        let catalog = crate::server::discovered_route_catalog();

        for kind in all_message_kinds() {
            let Some(command_id) = redwire_command_id(kind) else {
                continue;
            };
            assert!(
                catalog.command(command_id).is_some(),
                "{kind:?} maps to missing catalog command {command_id}"
            );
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
        // Pin this transport's binding column. The stdio column describes
        // individual local/remote method dispositions, covered by catalog tests.
        for (command, expected) in [
            ("query.execute", "served"),
            ("catalog.snapshot", "undeclared"),
        ] {
            let row = matrix
                .lines()
                .find(|line| line.starts_with(&format!("| {command} |")))
                .expect("catalog command has a coverage row");
            assert_eq!(
                row.rsplit('|').nth(1).map(str::trim),
                Some(expected),
                "RedWire coverage for {command}: {row}"
            );
        }
    }

    struct DenyAndCountPolicy(Cell<usize>);

    impl crate::server::route_catalog::CommandPolicyEngine for DenyAndCountPolicy {
        fn allows(
            &self,
            _ctx: &OperationContext,
            _command: &crate::server::route_catalog::CommandSpec,
        ) -> bool {
            self.0.set(self.0.get() + 1);
            false
        }
    }

    #[test]
    fn redwire_dispatch_consults_catalog_authorization() {
        let policy = DenyAndCountPolicy(Cell::new(0));
        let ctx = OperationContext::read_only("redwire-auth-test").with_principal("reader");

        let error = authorize_redwire_frame(&ctx, MessageKind::Query, &policy)
            .expect_err("denying policy must reject the frame");

        assert_eq!(policy.0.get(), 1);
        assert_eq!(
            error,
            crate::server::route_catalog::CommandAuthorizationError::Denied {
                command_id: "query.execute"
            }
        );
    }

    #[test]
    fn redwire_local_admission_enforces_expiry_and_connection_limit() {
        let store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        store
            .create_user("alice", "secret", Role::Read)
            .expect("user");
        let id = crate::auth::UserId::platform("alice");
        store
            .set_user_attributes(
                &id,
                crate::auth::UserAttributes {
                    valid_until: Some(1),
                    ..crate::auth::UserAttributes::default()
                },
            )
            .expect("expired attributes");
        assert!(acquire_local_connection_lease(Some(&store), None, "alice").is_err());

        store
            .set_user_attributes(
                &id,
                crate::auth::UserAttributes {
                    connection_limit: Some(1),
                    ..crate::auth::UserAttributes::default()
                },
            )
            .expect("limited attributes");
        let first = acquire_local_connection_lease(Some(&store), None, "alice")
            .expect("first admission")
            .expect("local lease");
        assert!(acquire_local_connection_lease(Some(&store), None, "alice").is_err());
        drop(first);
        assert!(acquire_local_connection_lease(Some(&store), None, "alice")
            .expect("slot released")
            .is_some());
    }

    #[test]
    fn redwire_query_uses_operation_context_tenant_for_rls() {
        crate::runtime::execution_context::clear_current_tenant();
        crate::runtime::execution_context::clear_current_auth_identity();
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let prepared = PreparedRegistry::new();
        runtime
            .execute_query("CREATE TABLE docs (id INT, tenant_id TEXT)")
            .expect("create table");
        runtime
            .execute_query(
                "INSERT INTO docs (id, tenant_id) VALUES \
                 (1, 'acme'), (2, 'acme'), (3, 'globex')",
            )
            .expect("seed rows");
        runtime
            .execute_query(
                "CREATE POLICY tenant_read ON docs FOR SELECT \
                 USING (tenant_id = CURRENT_TENANT())",
            )
            .expect("create policy");
        runtime
            .execute_query("ALTER TABLE docs ENABLE ROW LEVEL SECURITY")
            .expect("enable rls");

        let payload =
            reddb_wire::query_with_params::encode_query_with_params("SELECT id FROM docs", &[])
                .expect("encode query");
        let frame = reddb_wire::redwire::build_query_with_params_frame(7, payload)
            .expect("build query frame");

        let visible_rows = |tenant: &str| {
            let ctx = OperationContextFactory::build(OperationContextInput {
                request_id: Some(format!("redwire-rls-{tenant}")),
                principal: Some("reader".to_string()),
                tenant: Some(tenant.to_string()),
                ..OperationContextInput::default()
            });
            let reply = execute_with_redwire_context(&ctx, Role::Read, || {
                run_query_with_params(&runtime, &prepared, &frame)
            });
            assert_eq!(reply.kind, MessageKind::Result);
            let body: JsonValue = serde_json::from_slice(&reply.payload).expect("result envelope");
            body.get("result")
                .and_then(|result| result.get("records"))
                .and_then(JsonValue::as_array)
                .map_or(0, |records| records.len())
        };

        assert_eq!(visible_rows("acme"), 2);
        assert_eq!(visible_rows("globex"), 1);
        assert!(crate::runtime::execution_context::current_tenant().is_none());
        assert!(crate::runtime::execution_context::current_auth_identity().is_none());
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
        reddb_wire::redwire::build_bulk_insert_frame(correlation_id, payload)
            .expect("build bulk insert frame")
    }

    fn typed_insert_frame(
        correlation_id: u64,
        collection: &str,
        fields: Vec<(&str, RedWireParamValue)>,
    ) -> Frame {
        let request = reddb_wire::redwire::TypedInsertRequest {
            collection: collection.to_string(),
            fields: fields
                .into_iter()
                .map(|(name, value)| reddb_wire::redwire::TypedInsertField {
                    name: name.to_string(),
                    value,
                })
                .collect(),
        };
        let payload = reddb_wire::redwire::encode_typed_insert(&request).expect("typed payload");
        reddb_wire::redwire::build_request_frame(correlation_id, MessageKind::TypedInsert, payload)
            .expect("typed insert frame")
    }

    #[test]
    fn redwire_typed_insert_preserves_types_and_contract_defaults() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query(
                "CREATE TABLE redwire_typed_users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, active BOOLEAN DEFAULT = true)",
            )
            .expect("create typed table");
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
        let result = reddb_wire::redwire::decode_bulk_ok_payload(&reply.payload)
            .expect("typed insert result");
        assert_eq!(result.affected, 1);
        assert_eq!(result.rids.len(), 1);

        let selected = runtime
            .execute_query("SELECT id, name, active FROM redwire_typed_users WHERE id = 7")
            .expect("select typed row");
        assert_eq!(selected.result.records.len(), 1);
        assert_eq!(
            selected.result.records[0].get("id"),
            Some(&reddb_types::Value::Integer(7))
        );
        assert_eq!(
            selected.result.records[0].get("name"),
            Some(&reddb_types::Value::text("Ada"))
        );
        assert_eq!(
            selected.result.records[0].get("active"),
            Some(&reddb_types::Value::Boolean(true))
        );
    }

    #[test]
    fn redwire_json_v1_reaches_storage_from_queries_and_typed_inserts() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        runtime
            .execute_query("CREATE TABLE json_v1 (id INTEGER PRIMARY KEY, body JSON)")
            .unwrap();
        let prepared = PreparedRegistry::new();
        let query = |raw: &[u8]| {
            let payload = reddb_wire::query_with_params::encode_query_with_params(
                "INSERT INTO json_v1 (id, body) VALUES (1, $1)",
                &[RedWireParamValue::Json(raw.to_vec())],
            )
            .unwrap();
            let frame = reddb_wire::redwire::build_query_with_params_frame(1, payload).unwrap();
            run_query_with_params(&runtime, &prepared, &frame)
        };
        let bad = query(br#"{"key":1,"\u006bey":2}"#);
        assert_eq!(bad.kind, MessageKind::Error);
        assert!(String::from_utf8_lossy(&bad.payload).contains("duplicate"));
        let good = query(br#"{ "z": [3,2,1], "a": 9007199254740993 }"#);
        assert_eq!(
            good.kind,
            MessageKind::Result,
            "{}",
            String::from_utf8_lossy(&good.payload)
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
        runtime
            .execute_query(
                r#"INSERT INTO json_v1 (id, body) VALUES (3, {"z":[3,2,1],"a":9007199254740993})"#,
            )
            .unwrap();
        let rows = runtime.execute_query("SELECT body FROM json_v1").unwrap();
        assert_eq!(rows.result.records.len(), 3);
        let expected = reddb_types::Value::Json(br#"{"a":9007199254740993,"z":[3,2,1]}"#.to_vec());
        for row in &rows.result.records {
            assert_eq!(row.get("body"), Some(&expected));
        }
    }

    #[test]
    fn redwire_typed_insert_rejects_invalid_json_before_write() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE redwire_typed_json (id INTEGER PRIMARY KEY, body JSON)")
            .expect("create typed table");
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
        assert!(String::from_utf8_lossy(&reply.payload).contains("invalid JSON"));
        let selected = runtime
            .execute_query("SELECT id FROM redwire_typed_json")
            .expect("select after rejected insert");
        assert!(selected.result.records.is_empty());
    }

    #[test]
    fn redwire_typed_insert_participates_in_connection_transaction() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let prepared = PreparedRegistry::new();
        runtime
            .execute_query("CREATE TABLE redwire_typed_tx (id INTEGER PRIMARY KEY)")
            .expect("create typed table");
        let ctx = OperationContextFactory::build(OperationContextInput {
            request_id: Some("redwire-typed-tx".into()),
            connection_id: Some(77),
            ..OperationContextInput::default()
        });

        let begin = reddb_wire::redwire::build_query_frame(42, "BEGIN").expect("begin frame");
        let insert = typed_insert_frame(
            43,
            "redwire_typed_tx",
            vec![("id", RedWireParamValue::Int(9))],
        );
        let rollback =
            reddb_wire::redwire::build_query_frame(44, "ROLLBACK").expect("rollback frame");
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

        let selected = runtime
            .execute_query("SELECT id FROM redwire_typed_tx")
            .expect("select after rollback");
        assert!(selected.result.records.is_empty());
    }

    fn create_graph_collection(runtime: &RedDBRuntime, name: &str) {
        let db = runtime.db();
        db.store()
            .create_collection(name)
            .expect("create collection");
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        db.save_collection_contract(crate::physical::CollectionContract {
            graph_contract: None,
            name: name.to_string(),
            description: None,
            description_generated: false,
            declared_model: crate::catalog::CollectionModel::GRAPH,
            schema_mode: crate::catalog::SchemaMode::Dynamic,
            origin: crate::physical::ContractOrigin::Explicit,
            version: 1,
            created_at_unix_ms: now,
            updated_at_unix_ms: now,
            default_ttl_ms: None,
            vector_dimension: None,
            vector_metric: None,
            vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
            context_index_fields: Vec::new(),
            declared_columns: Vec::new(),
            table_def: None,
            timestamps_enabled: false,
            context_index_enabled: false,
            metrics_raw_retention_ms: None,
            pg_publications: Vec::new(),
            metrics_rollup_policies: Vec::new(),
            metrics_tenant_identity: None,
            metrics_namespace: None,
            append_only: false,
            subscriptions: Vec::new(),
            analytics_config: Vec::new(),
            session_key: None,
            session_gap_ms: None,
            retention_duration_ms: None,
            retention_column: None,
            analytical_storage: None,

            ai_policy: None,
        })
        .expect("save graph contract");
    }

    #[test]
    fn magic_byte_is_0xfe() {
        assert_eq!(REDWIRE_MAGIC, 0xFE);
    }

    #[test]
    fn redwire_bulk_insert_graph_rows_returns_ids() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        create_graph_collection(&runtime, "network");

        let nodes = bulk_insert_frame(
            7,
            br#"{"collection":"network","payloads":[{"label":"Host","name":"app"},{"label":"Host","name":"db"}]}"#.to_vec(),
        );
        let nodes_reply = run_insert_dispatch(&runtime, &nodes);
        assert_eq!(nodes_reply.kind, MessageKind::BulkOk);
        let node_body: JsonValue =
            serde_json::from_slice(&nodes_reply.payload).expect("nodes json");
        assert_eq!(
            node_body.get("affected").and_then(JsonValue::as_u64),
            Some(2)
        );
        let ids = node_body
            .get("ids")
            .and_then(JsonValue::as_array)
            .expect("node ids");
        assert_eq!(ids.len(), 2);

        let from = ids[0].as_u64().expect("from id");
        let to = ids[1].as_u64().expect("to id");
        let edges = bulk_insert_frame(
            8,
            format!(
                r#"{{"collection":"network","payloads":[{{"label":"connects","from":{from},"to":{to},"role":"primary"}}]}}"#
            )
            .into_bytes(),
        );
        let edges_reply = run_insert_dispatch(&runtime, &edges);
        assert_eq!(edges_reply.kind, MessageKind::BulkOk);
        let edge_body: JsonValue =
            serde_json::from_slice(&edges_reply.payload).expect("edges json");
        assert_eq!(
            edge_body.get("affected").and_then(JsonValue::as_u64),
            Some(1)
        );
        assert_eq!(
            edge_body
                .get("ids")
                .and_then(JsonValue::as_array)
                .map(|ids| ids.len()),
            Some(1)
        );
    }

    #[test]
    fn bulk_insert_dispatch_surfaces_row_ids() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");

        let single = bulk_insert_frame(
            9,
            br#"{"collection":"rows_rid","payload":{"name":"eve"}}"#.to_vec(),
        );
        let reply = run_insert_dispatch(&runtime, &single);
        assert_eq!(
            reply.kind,
            MessageKind::BulkOk,
            "body={:?}",
            String::from_utf8_lossy(&reply.payload)
        );
        let body: JsonValue = serde_json::from_slice(&reply.payload).expect("single json");
        assert_eq!(body.get("affected").and_then(JsonValue::as_u64), Some(1));
        assert!(
            body.get("id").and_then(JsonValue::as_u64).is_some(),
            "single insert must carry the assigned id: {body}"
        );

        let batch = bulk_insert_frame(
            10,
            br#"{"collection":"rows_rid","payloads":[{"name":"a"},{"name":"b"}]}"#.to_vec(),
        );
        let reply = run_insert_dispatch(&runtime, &batch);
        assert_eq!(reply.kind, MessageKind::BulkOk);
        let body: JsonValue = serde_json::from_slice(&reply.payload).expect("batch json");
        assert_eq!(body.get("affected").and_then(JsonValue::as_u64), Some(2));
        let ids: Vec<u64> = body
            .get("ids")
            .and_then(JsonValue::as_array)
            .expect("ids array")
            .iter()
            .map(|id| id.as_u64().expect("numeric id"))
            .collect();
        assert_eq!(ids.len(), 2);
        assert_ne!(ids[0], ids[1], "ids must be distinct");
    }

    #[test]
    fn get_and_delete_dispatch_address_rows_by_rid() {
        use reddb_wire::redwire::operations::{
            decode_delete_ok_affected, decode_get_result_payload, encode_key_payload,
        };
        use reddb_wire::redwire::{build_delete_frame, build_get_frame};

        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let insert = bulk_insert_frame(
            11,
            br#"{"collection":"rows_rid_del","payload":{"name":"k"}}"#.to_vec(),
        );
        let reply = run_insert_dispatch(&runtime, &insert);
        assert_eq!(reply.kind, MessageKind::BulkOk);
        let body: JsonValue = serde_json::from_slice(&reply.payload).expect("insert json");
        let rid = body
            .get("id")
            .and_then(JsonValue::as_u64)
            .expect("assigned id");
        let rid = rid.to_string();

        let get = build_get_frame(12, encode_key_payload("rows_rid_del", &rid)).expect("get");
        let reply = run_get(&runtime, &get);
        assert_eq!(reply.kind, MessageKind::Result);
        let found = decode_get_result_payload(&reply.payload).expect("get payload");
        assert_eq!(found.get("found").and_then(|v| v.as_bool()), Some(true));

        // A non-numeric id names no row: not found / 0 affected, and the
        // text is never spliced into SQL.
        for id in ["1 OR 1=1", "'1'", "rid_that_does_not_exist"] {
            let get = build_get_frame(13, encode_key_payload("rows_rid_del", id)).expect("get");
            let reply = run_get(&runtime, &get);
            assert_eq!(reply.kind, MessageKind::Result, "{id:?}");
            let found = decode_get_result_payload(&reply.payload).expect("get payload");
            assert_eq!(found.get("found").and_then(|v| v.as_bool()), Some(false));

            let del = build_delete_frame(13, encode_key_payload("rows_rid_del", id)).expect("del");
            let reply = run_delete(&runtime, &del);
            assert_eq!(reply.kind, MessageKind::DeleteOk, "{id:?}");
            assert_eq!(
                decode_delete_ok_affected(&reply.payload).expect("affected"),
                0
            );
        }
        // A collection that is not a bare identifier is refused outright.
        let del = build_delete_frame(13, encode_key_payload("rows_rid_del WHERE 1=1 --", &rid))
            .expect("del");
        let reply = run_delete(&runtime, &del);
        assert_eq!(reply.kind, MessageKind::Error);

        let del = build_delete_frame(14, encode_key_payload("rows_rid_del", &rid)).expect("del");
        let reply = run_delete(&runtime, &del);
        assert_eq!(reply.kind, MessageKind::DeleteOk);
        assert_eq!(
            decode_delete_ok_affected(&reply.payload).expect("affected"),
            1
        );

        let reply = run_delete(&runtime, &del);
        assert_eq!(reply.kind, MessageKind::DeleteOk);
        assert_eq!(
            decode_delete_ok_affected(&reply.payload).expect("affected"),
            0
        );
    }

    #[test]
    fn redwire_query_with_params_preserves_json_columns() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let prepared = PreparedRegistry::new();
        runtime
            .execute_query("KV PUT proj.a.b.c.d = 12")
            .expect("put nested number");
        runtime
            .execute_query("KV PUT proj.a.b.e = 'x'")
            .expect("put nested string");

        let payload =
            reddb_wire::query_with_params::encode_query_with_params("LIST KV proj AS JSON", &[])
                .expect("encode query with params");
        let frame = reddb_wire::redwire::build_query_with_params_frame(99, payload)
            .expect("query-with-params frame");
        let reply = run_query_with_params(&runtime, &prepared, &frame);

        assert_eq!(
            reply.kind,
            MessageKind::Result,
            "body={}",
            String::from_utf8_lossy(&reply.payload)
        );
        let body: JsonValue = serde_json::from_slice(&reply.payload).expect("result json");
        let value = body
            .get("result")
            .and_then(|result| result.get("records"))
            .and_then(JsonValue::as_array)
            .and_then(|records| records.first())
            .and_then(|record| record.get("values"))
            .and_then(|values| values.get("value"))
            .expect("json value column");

        assert_eq!(
            value
                .get("a")
                .and_then(|a| a.get("b"))
                .and_then(|b| b.get("c"))
                .and_then(|c| c.get("d"))
                .and_then(JsonValue::as_f64),
            Some(12.0)
        );
        assert_eq!(
            value
                .get("a")
                .and_then(|a| a.get("b"))
                .and_then(|b| b.get("e"))
                .and_then(JsonValue::as_str),
            Some("x")
        );
    }

    /// The two query frames answer with deliberately different shapes:
    /// `Query` (0x01) replies with the summary payload the protocol pins,
    /// `QueryWithParams` (0x28) with the full result envelope. Clients pick
    /// the frame by the reply they want, so neither may drift into the other.
    #[test]
    fn redwire_query_replies_summary_and_query_with_params_replies_full_envelope() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let prepared = PreparedRegistry::new();

        let query =
            reddb_wire::redwire::build_query_frame(98, "SELECT 7 AS value").expect("query frame");
        let query_reply = run_query(&runtime, &prepared, &query);
        assert_eq!(query_reply.kind, MessageKind::Result);
        let summary =
            reddb_wire::redwire::operations::decode_query_result_payload(&query_reply.payload)
                .expect("Query replies with the summary payload");
        assert_eq!(
            summary.get("statement").and_then(|value| value.as_str()),
            Some("select")
        );
        assert_eq!(
            summary.get("affected").and_then(|value| value.as_u64()),
            Some(0),
            "affected is pinned even when it is 0, got {summary}"
        );
        assert!(
            summary.get("result").is_none(),
            "Query must not carry the full result envelope, got {summary}"
        );

        let payload = reddb_wire::query_with_params::encode_query_with_params(
            "SELECT $1 AS value",
            &[reddb_wire::query_with_params::ParamValue::Int(7)],
        )
        .expect("encode query with params");
        let query_with_params = reddb_wire::redwire::build_query_with_params_frame(99, payload)
            .expect("query-with-params frame");
        let params_reply = run_query_with_params(&runtime, &prepared, &query_with_params);
        assert_eq!(params_reply.kind, MessageKind::Result);
        let body: JsonValue =
            serde_json::from_slice(&params_reply.payload).expect("full result envelope");
        assert_eq!(
            body.get("result")
                .and_then(|result| result.get("records"))
                .and_then(JsonValue::as_array)
                .and_then(|records| records.first())
                .and_then(|record| record.get("values"))
                .and_then(|values| values.get("value"))
                .and_then(JsonValue::as_f64),
            Some(7.0)
        );
    }

    #[test]
    fn cancelled_redwire_query_releases_shared_query_capacity() {
        if crate::ran_with_test_env(&[("RED_MAX_CONCURRENT_QUERIES", "1")]) {
            return;
        }
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let prepared = PreparedRegistry::new();
        let query = reddb_wire::redwire::build_query_frame(100, "SELECT 1 AS healthy")
            .expect("query frame");

        let cancellation = crate::runtime::query_budget::RequestCancellation::new();
        let request_scope = cancellation.install();
        cancellation.cancel();
        let cancelled = run_query(&runtime, &prepared, &query);
        assert_eq!(cancelled.kind, MessageKind::Error);
        assert!(
            String::from_utf8_lossy(&cancelled.payload).contains("duration:query_cancelled"),
            "unexpected cancellation payload: {}",
            String::from_utf8_lossy(&cancelled.payload)
        );
        drop(request_scope);

        let recovered = run_query(&runtime, &prepared, &query);
        assert_eq!(
            recovered.kind,
            MessageKind::Result,
            "cancelled query must release the only shared admission slot"
        );
    }

    /// Issue #2139 AC1 — the prepared frames run on the connection's shared
    /// registry, so a prepared id is scoped to the connection that minted it,
    /// DDL invalidates the shape, and the kill switch closes both frames.
    /// Driven through the same handler + rewrap the session loop uses, so the
    /// legacy reply encodings are exercised too.
    #[test]
    fn redwire_prepared_requests_use_connection_registry_guards() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE redwire_prepared (id INTEGER)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO redwire_prepared (id) VALUES (7)")
            .expect("seed row");
        let mut first_connection = crate::wire::listener::PreparedStatements::default();
        let second_connection = crate::wire::listener::PreparedStatements::default();

        let prepare_payload = reddb_wire::redwire::encode_prepare_payload(
            41,
            "SELECT * FROM redwire_prepared WHERE id = 7",
        )
        .expect("encode prepare");
        let prepared = rewrap_length_prefixed_handler_response(
            &crate::wire::listener::handle_prepare(
                &runtime,
                &prepare_payload,
                &mut first_connection,
            ),
            100,
        );
        assert_eq!(prepared.kind, MessageKind::PreparedOk);
        let parameter_count = u16::from_le_bytes([prepared.payload[4], prepared.payload[5]]);
        assert_eq!(
            parameter_count, 1,
            "the literal `7` is auto-parameterized into one bind"
        );

        let execute_payload = reddb_wire::redwire::encode_execute_prepared_payload(
            41,
            &[reddb_wire::legacy::WireValue::I64(7)],
        )
        .expect("encode execute prepared");
        let executed = rewrap_length_prefixed_handler_response(
            &crate::wire::listener::handle_execute_prepared(
                &runtime,
                &execute_payload,
                &first_connection,
            ),
            101,
        );
        assert_eq!(executed.kind, MessageKind::Result);

        let wrong_connection = rewrap_length_prefixed_handler_response(
            &crate::wire::listener::handle_execute_prepared(
                &runtime,
                &execute_payload,
                &second_connection,
            ),
            102,
        );
        assert_eq!(wrong_connection.kind, MessageKind::Error);
        assert!(
            String::from_utf8_lossy(&wrong_connection.payload).contains("unknown prepared stmt_id")
        );

        runtime
            .execute_query("CREATE TABLE redwire_prepared_epoch (id INTEGER)")
            .expect("advance DDL epoch");
        let again = rewrap_length_prefixed_handler_response(
            &crate::wire::listener::handle_execute_prepared(
                &runtime,
                &execute_payload,
                &first_connection,
            ),
            103,
        );
        assert_eq!(again.kind, MessageKind::Result);

        first_connection.registry().disable();
        let disabled = rewrap_length_prefixed_handler_response(
            &crate::wire::listener::handle_execute_prepared(
                &runtime,
                &execute_payload,
                &first_connection,
            ),
            104,
        );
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
        let runtime = RedDBRuntime::with_options(
            crate::api::RedDBOptions::persistent(&data_path)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("runtime");
        let prepared = PreparedRegistry::new();

        let payload = reddb_wire::query_with_params::encode_query_with_params_request(
            "INSERT INTO redwire_request_ack (id, name) VALUES (1, 'alpha')",
            &[],
            &reddb_wire::query_with_params::QueryWithParamsOptions {
                commit_policy: Some("ack_n=1".to_string()),
                ..Default::default()
            },
        )
        .expect("encode query with request policy");
        let frame = reddb_wire::redwire::build_query_with_params_frame(100, payload)
            .expect("query-with-params frame");
        let reply = run_query_with_params(&runtime, &prepared, &frame);

        assert_eq!(reply.kind, MessageKind::Error);
        let body = String::from_utf8_lossy(&reply.payload);
        assert!(
            body.contains("commit_uncertain: ") && body.contains("is stored on this server"),
            "request ack_n should wait for replica ack, got {body}"
        );
        let _ = std::fs::remove_file(data_path);
    }

    #[test]
    fn redwire_query_with_params_rejects_request_policy_below_floor() {
        if crate::ran_with_test_env(&[("RED_PRIMARY_COMMIT_POLICY", "quorum")]) {
            return;
        }
        let runtime = RedDBRuntime::with_options(
            crate::api::RedDBOptions::in_memory().with_replication(
                crate::replication::ReplicationConfig::primary()
                    .with_quorum(crate::replication::QuorumConfig::sync(1)),
            ),
        )
        .expect("runtime");
        let prepared = PreparedRegistry::new();
        runtime
            .execute_query("CREATE TABLE redwire_request_floor (id INTEGER, name TEXT)")
            .expect("create table");

        let payload = reddb_wire::query_with_params::encode_query_with_params_request(
            "INSERT INTO redwire_request_floor (id, name) VALUES (1, 'alpha')",
            &[],
            &reddb_wire::query_with_params::QueryWithParamsOptions {
                commit_policy: Some("local".to_string()),
                ..Default::default()
            },
        )
        .expect("encode query with request policy");
        let frame = reddb_wire::redwire::build_query_with_params_frame(101, payload)
            .expect("query-with-params frame");
        let reply = run_query_with_params(&runtime, &prepared, &frame);

        assert_eq!(reply.kind, MessageKind::Error);
        let body = String::from_utf8_lossy(&reply.payload);
        assert!(
            body.contains("COMMIT_POLICY_BELOW_FLOOR"),
            "typed floor violation should be surfaced, got {body}"
        );

        // Ordering is observable, so pin it: the Request seam rejects a
        // below-floor policy *before* the write lands. RedWire used to run
        // the INSERT and then fail the policy check, leaving the row behind.
        let rows = runtime
            .execute_query("SELECT id FROM redwire_request_floor")
            .expect("read back the rejected write");
        assert!(
            rows.result.records.is_empty(),
            "a policy-rejected write must not be visible"
        );
    }

    /// The pre-write policy check is for mutations only. A read carrying a
    /// below-floor policy still returns rows, exactly as it did before the
    /// Request seam existed.
    #[test]
    fn redwire_query_with_params_read_ignores_request_policy_below_floor() {
        if crate::ran_with_test_env(&[("RED_PRIMARY_COMMIT_POLICY", "quorum")]) {
            return;
        }
        let runtime = RedDBRuntime::with_options(
            crate::api::RedDBOptions::in_memory().with_replication(
                crate::replication::ReplicationConfig::primary()
                    .with_quorum(crate::replication::QuorumConfig::sync(1)),
            ),
        )
        .expect("runtime");
        let prepared = PreparedRegistry::new();
        runtime
            .execute_query("CREATE TABLE redwire_request_read (id INTEGER)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO redwire_request_read (id) VALUES (1)")
            .expect("seed row");

        let payload = reddb_wire::query_with_params::encode_query_with_params_request(
            "SELECT id FROM redwire_request_read",
            &[],
            &reddb_wire::query_with_params::QueryWithParamsOptions {
                commit_policy: Some("local".to_string()),
                ..Default::default()
            },
        )
        .expect("encode query with request policy");
        let frame = reddb_wire::redwire::build_query_with_params_frame(102, payload)
            .expect("query-with-params frame");
        let reply = run_query_with_params(&runtime, &prepared, &frame);

        assert_eq!(
            reply.kind,
            MessageKind::Result,
            "body={}",
            String::from_utf8_lossy(&reply.payload)
        );
    }

    #[test]
    fn redwire_query_with_params_rqp2_returns_zero_json_binary_result() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let prepared = PreparedRegistry::new();
        runtime
            .execute_query("CREATE TABLE rqp2_items (id BIGINT PRIMARY KEY, amount BIGINT)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO rqp2_items (id, amount) VALUES (7, 999)")
            .expect("seed row");

        let payload = reddb_wire::query_with_params::encode_query_with_params_request(
            "SELECT id, amount FROM rqp2_items WHERE id = $1",
            &[RedWireParamValue::Int(7)],
            &reddb_wire::query_with_params::QueryWithParamsOptions::default()
                .with_binary_result(true),
        )
        .expect("encode rqp2");
        let frame = reddb_wire::redwire::build_query_with_params_frame(200, payload)
            .expect("query-with-params frame");
        let reply = run_query_with_params(&runtime, &prepared, &frame);
        assert_eq!(reply.kind, MessageKind::Result);
        // Binary result begins with u16 num_cols (2), NOT a JSON '{' envelope.
        assert_ne!(reply.payload.first().copied(), Some(b'{'));
        assert_eq!(
            u16::from_le_bytes([reply.payload[0], reply.payload[1]]),
            2,
            "expected 2 binary result columns"
        );
    }

    // ── Issue #587 — BatchInsertEndpoint RedWire mirror ──────────────
    //
    // The brief carries the rows + idempotency key in the existing
    // `BulkInsert` (0x04) frame: the presence of `idempotency_key` in
    // the JSON payload flips the dispatch onto the analytics batch
    // path (all-or-nothing commit, AnalyticsSchemaRegistry validation,
    // durable receipt shared with HTTP #582 and gRPC #585). Each
    // test below maps to one acceptance bullet.

    /// Bullet 1 — wire form: `BulkInsert` payload with
    /// `idempotency_key` routes to the batch path; success returns a
    /// `BulkOk` frame carrying `{"ok":true,"count":N}`. Bullet 5 —
    /// every row commits in submission order (we read them back and
    /// assert ascending storage order matches insertion order).
    #[test]
    fn redwire_batch_insert_happy_path_returns_bulkok_with_count() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE events_587_ok (id INTEGER, name TEXT)")
            .expect("create table");

        let frame = bulk_insert_frame(
            100,
            br#"{
                "collection":"events_587_ok",
                "idempotency_key":"k-ok",
                "payloads":[
                    {"fields":{"id":1,"name":"a"}},
                    {"fields":{"id":2,"name":"b"}},
                    {"fields":{"id":3,"name":"c"}}
                ]
            }"#
            .to_vec(),
        );
        let reply = run_insert_dispatch(&runtime, &frame);
        assert_eq!(
            reply.kind,
            MessageKind::BulkOk,
            "body={:?}",
            String::from_utf8_lossy(&reply.payload)
        );
        let body: JsonValue = serde_json::from_slice(&reply.payload).expect("ok body json");
        assert_eq!(body.get("ok").and_then(JsonValue::as_bool), Some(true));
        assert_eq!(body.get("count").and_then(JsonValue::as_u64), Some(3));

        // Submission-order commit — every row landed and the scan can
        // see them all. (CDC ordering is a property of
        // `create_rows_batch`, which the shared
        // `process_batch_insert` re-uses; we pin the user-observable
        // surface here.)
        let qr = runtime
            .execute_query("SELECT name FROM events_587_ok ORDER BY id ASC")
            .expect("scan");
        let names: Vec<String> = qr
            .result
            .records
            .iter()
            .filter_map(|record| match record.get("name") {
                Some(reddb_types::Value::Text(s)) => Some(s.to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(names, vec!["a", "b", "c"]);
    }

    /// Bullet 3 — row K's failure rolls back the whole batch; the
    /// reply is an `Error` frame whose JSON body carries the failing
    /// `row_index` so the client can pinpoint the broken row without
    /// re-uploading.
    #[test]
    fn redwire_batch_insert_row_failure_rolls_back_with_row_index() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE events_587_rollback (id INTEGER, name TEXT)")
            .expect("create table");

        // Row index 1 omits the required `fields` envelope — the parse
        // step rejects before any commit fires.
        let frame = bulk_insert_frame(
            101,
            br#"{
                "collection":"events_587_rollback",
                "idempotency_key":"k-rollback",
                "payloads":[
                    {"fields":{"id":1,"name":"a"}},
                    {"not_fields":{"id":2}},
                    {"fields":{"id":3,"name":"c"}}
                ]
            }"#
            .to_vec(),
        );
        let reply = run_insert_dispatch(&runtime, &frame);
        assert_eq!(reply.kind, MessageKind::Error);
        let body: JsonValue = serde_json::from_slice(&reply.payload).expect("err body json");
        assert_eq!(body.get("ok").and_then(JsonValue::as_bool), Some(false));
        assert_eq!(
            body.get("code").and_then(JsonValue::as_str),
            Some("RowParseFailure")
        );
        assert_eq!(body.get("row_index").and_then(JsonValue::as_u64), Some(1));

        // Storage untouched — row 0 was never committed even though
        // it would have parsed cleanly on its own.
        let qr = runtime
            .execute_query("SELECT name FROM events_587_rollback")
            .expect("scan");
        assert!(
            qr.result.records.is_empty(),
            "row 0 leaked despite row 1 rejection: {} rows present",
            qr.result.records.len()
        );
    }

    /// Bullet 2 — `idempotency_key` carried in the frame; the
    /// durable receipt (shared with HTTP slice 4) replays a
    /// previous success byte-for-byte even when the retry's body
    /// differs from the original. The HTTP slice 4 already pins the
    /// cross-call behaviour at its boundary; this test pins the
    /// RedWire boundary plus the cross-transport sharing (a retry on
    /// the same key via HTTP returns the body RedWire just produced).
    #[test]
    fn redwire_batch_insert_idempotency_key_replays_committed_result() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE events_587_dedup (id INTEGER, name TEXT)")
            .expect("create table");

        // Use a process-unique key so this test doesn't trample
        // (or get trampled by) the HTTP-side dedup test that shares
        // the global cache.
        let key = format!(
            "redwire-587-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );

        let frame1 = bulk_insert_frame(
            200,
            format!(
                r#"{{
                    "collection":"events_587_dedup",
                    "idempotency_key":"{key}",
                    "payloads":[{{"fields":{{"id":1,"name":"first"}}}}]
                }}"#
            )
            .into_bytes(),
        );
        let reply1 = run_insert_dispatch(&runtime, &frame1);
        assert_eq!(reply1.kind, MessageKind::BulkOk);
        let body1 = reply1.payload.clone();

        // Replay with the same key + DIFFERENT body — the cache
        // returns the original bytes verbatim and the second row is
        // not committed.
        let frame2 = bulk_insert_frame(
            201,
            format!(
                r#"{{
                    "collection":"events_587_dedup",
                    "idempotency_key":"{key}",
                    "payloads":[{{"fields":{{"id":2,"name":"second"}}}}]
                }}"#
            )
            .into_bytes(),
        );
        let reply2 = run_insert_dispatch(&runtime, &frame2);
        assert_eq!(reply2.kind, MessageKind::BulkOk);
        assert_eq!(
            reply2.payload, body1,
            "replay must return committed body byte-for-byte"
        );

        let qr = runtime
            .execute_query("SELECT name FROM events_587_dedup")
            .expect("scan");
        assert_eq!(
            qr.result.records.len(),
            1,
            "replay re-executed and committed the second row"
        );
    }

    /// Bullet 4 — schema-validation failure mirrors the other
    /// transports: a row that the `AnalyticsSchemaRegistry` rejects
    /// surfaces as `RowSchemaRejected` with the offending `row_index`,
    /// and the batch leaves the collection untouched.
    #[test]
    fn redwire_batch_insert_schema_validation_rejects_unknown_field() {
        use crate::runtime::analytics_schema_registry as reg;

        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE events_587_schema (event_name TEXT, payload TEXT)")
            .expect("create table");

        let schema =
            r#"{"type":"object","properties":{"url":{"type":"string"}},"required":["url"]}"#;
        reg::register(runtime.db().store().as_ref(), "click_587", schema).expect("register schema");

        let frame = bulk_insert_frame(
            400,
            br#"{
                "collection":"events_587_schema",
                "idempotency_key":"k-schema",
                "payloads":[
                    {"fields":{"event_name":"click_587","payload":"{\"url\":\"/a\"}"}},
                    {"fields":{"event_name":"click_587","payload":"{\"url\":\"/b\",\"extra\":1}"}}
                ]
            }"#
            .to_vec(),
        );
        let reply = run_insert_dispatch(&runtime, &frame);
        assert_eq!(reply.kind, MessageKind::Error);
        let body: JsonValue = serde_json::from_slice(&reply.payload).expect("err body json");
        assert_eq!(
            body.get("code").and_then(JsonValue::as_str),
            Some("RowSchemaRejected")
        );
        assert_eq!(body.get("row_index").and_then(JsonValue::as_u64), Some(1));

        let qr = runtime
            .execute_query("SELECT event_name FROM events_587_schema")
            .expect("scan");
        assert!(
            qr.result.records.is_empty(),
            "row 0 leaked despite row 1 schema rejection"
        );
    }

    /// Bullet 4 (cont.) — oversize fails with `BatchTooLarge` and a
    /// 413-equivalent status; the storage is never touched.
    ///
    /// Build one row past the default ceiling rather than mutating
    /// `RED_BATCH_MAX_ROWS`. The env var is process-wide and the
    /// `cargo test` runner schedules tests in parallel; a `set_var`
    /// here leaks into sibling tests in this crate (e.g. the
    /// row-failure case sees its 3-row batch flagged as oversize).
    /// The HTTP slice 4 test takes the same "build past the default"
    /// route for the same reason.
    #[test]
    fn redwire_batch_insert_oversize_returns_error_before_storage() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE events_587_oversize (id INTEGER, name TEXT)")
            .expect("create table");

        // Default `red.batch.max_rows = 10_000`; submit one more.
        let max = 10_000usize;
        let mut payloads = String::with_capacity(max * 32);
        payloads.push('[');
        for i in 0..(max + 1) {
            if i > 0 {
                payloads.push(',');
            }
            payloads.push_str(&format!(r#"{{"fields":{{"id":{i},"name":"x"}}}}"#));
        }
        payloads.push(']');
        let frame_body = format!(
            r#"{{"collection":"events_587_oversize","idempotency_key":"k-oversize-587","payloads":{payloads}}}"#
        );
        let frame = bulk_insert_frame(500, frame_body.into_bytes());
        let reply = run_insert_dispatch(&runtime, &frame);

        assert_eq!(reply.kind, MessageKind::Error);
        let body: JsonValue = serde_json::from_slice(&reply.payload).expect("err body json");
        assert_eq!(
            body.get("code").and_then(JsonValue::as_str),
            Some("BatchTooLarge")
        );
        let qr = runtime
            .execute_query("SELECT name FROM events_587_oversize")
            .expect("scan");
        assert!(
            qr.result.records.is_empty(),
            "oversize batch leaked rows into storage"
        );
    }

    /// Drive one RedWire SCRAM login from `peer`. `Ok(true)` on AuthOk,
    /// `Ok(false)` on a refused proof, `Err(reason)` when the server refused
    /// before sending its challenge (no salt, no proof check).
    async fn redwire_scram_login(
        runtime: Arc<RedDBRuntime>,
        store: Arc<AuthStore>,
        peer: std::net::IpAddr,
        username: &str,
        password: &str,
    ) -> Result<bool, String> {
        use reddb_wire::redwire::scram::{ScramClientHandshake, ScramClientOutput};
        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(crate::wire::admission::with_connection_peer(
            Some(peer),
            async move {
                let _ = handle_session(server_io, runtime, Some(store), None).await;
            },
        ));
        client.write_all(&[1u8]).await.unwrap();
        let hello =
            reddb_wire::redwire::build_client_hello_frame(1, ["scram-sha-256"], 0, None).unwrap();
        client.write_all(&encode_frame(&hello)).await.unwrap();
        let ack = read_frame_async(&mut client).await.unwrap();
        assert_eq!(ack.kind, MessageKind::HelloAck);
        let mut scram = ScramClientHandshake::new(username, password, "clientnonce").unwrap();
        let ScramClientOutput::Response(first) = scram.start().unwrap() else {
            panic!("client-first");
        };
        let frame = reddb_wire::redwire::build_auth_response_frame(2, first).unwrap();
        client.write_all(&encode_frame(&frame)).await.unwrap();
        let challenge = read_frame_async(&mut client).await.unwrap();
        if challenge.kind == MessageKind::AuthFail {
            server.await.unwrap();
            return Err(String::from_utf8_lossy(&challenge.payload).into_owned());
        }
        assert_eq!(challenge.kind, MessageKind::AuthRequest);
        let ScramClientOutput::Response(last) =
            scram.step(challenge.kind, &challenge.payload).unwrap()
        else {
            panic!("client-final");
        };
        let frame = reddb_wire::redwire::build_auth_response_frame(3, last).unwrap();
        client.write_all(&encode_frame(&frame)).await.unwrap();
        let outcome = read_frame_async(&mut client).await.unwrap();
        drop(client);
        server.await.unwrap();
        Ok(outcome.kind == MessageKind::AuthOk)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b172_redwire_policies_use_the_connection_address() {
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
        let token = auth.authenticate("alice", "secret").expect("login").token;
        let runtime = Arc::new(runtime);
        for (peer, allowed) in [
            (Some("127.0.0.1"), true),
            (Some("127.0.0.2"), false),
            (None, false),
            (Some("127.0.0.1"), true),
        ] {
            let peer = peer.map(|ip| ip.parse().expect("ip"));
            let (server_io, mut client) = tokio::io::duplex(64 * 1024);
            let (rt, store) = (Arc::clone(&runtime), Arc::clone(&auth));
            let server = tokio::spawn(crate::wire::admission::with_connection_peer(
                peer,
                async move {
                    let _ = handle_session(server_io, rt, Some(store), None).await;
                },
            ));
            client.write_all(&[1u8]).await.unwrap();
            let hello =
                reddb_wire::redwire::build_client_hello_frame(1, ["bearer"], 0, None).unwrap();
            client.write_all(&encode_frame(&hello)).await.unwrap();
            assert_eq!(
                read_frame_async(&mut client).await.unwrap().kind,
                MessageKind::HelloAck
            );
            let bearer = reddb_wire::redwire::handshake::build_auth_response_bearer_payload(&token);
            let bearer = reddb_wire::redwire::build_auth_response_frame(2, bearer).unwrap();
            client.write_all(&encode_frame(&bearer)).await.unwrap();
            assert_eq!(
                read_frame_async(&mut client).await.unwrap().kind,
                MessageKind::AuthOk
            );

            // `Query` and `QueryBinary` start in the single-task loop, `Get`
            // moves the session to the split loop, where `Query` runs again.
            let sql = b"SELECT note FROM b172".to_vec();
            let get = br#"{"collection":"b172","id":"1"}"#.to_vec();
            for (cid, kind, payload) in [
                (3, MessageKind::Query, sql.clone()),
                (4, MessageKind::QueryBinary, sql.clone()),
                (5, MessageKind::Get, get),
                (6, MessageKind::Query, sql),
            ] {
                let frame = build_request_frame(cid, kind, payload).unwrap();
                client.write_all(&encode_frame(&frame)).await.unwrap();
                let reply = read_frame_async(&mut client).await.unwrap();
                let body = String::from_utf8_lossy(&reply.payload);
                if kind == MessageKind::Get {
                    assert!(allowed || !body.contains("canary"), "{peer:?} {body}");
                } else {
                    let accepted = reply.kind != MessageKind::Error;
                    assert_eq!(accepted, allowed, "{peer:?} {kind:?}: {body}");
                    if kind == MessageKind::QueryBinary {
                        assert_eq!(body.contains("canary"), allowed, "{peer:?}: {body}");
                    }
                }
            }
            drop(client);
            server.await.unwrap();
        }
    }

    /// Logs in and returns the reply to one query in each loop of a session.
    async fn login_and_query(
        runtime: &Arc<RedDBRuntime>,
        auth: Option<&Arc<AuthStore>>,
        oauth: Option<&Arc<crate::auth::oauth::OAuthValidator>>,
        method: &str,
        response: Vec<u8>,
        sql: &str,
    ) -> Vec<Frame> {
        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let session = handle_session(
            server_io,
            Arc::clone(runtime),
            auth.cloned(),
            oauth.cloned(),
        );
        let server = tokio::spawn(async move {
            let _ = session.await;
        });
        client.write_all(&[1u8]).await.unwrap();
        let hello = reddb_wire::redwire::build_client_hello_frame(1, [method], 0, None).unwrap();
        client.write_all(&encode_frame(&hello)).await.unwrap();
        let ack = read_frame_async(&mut client).await.unwrap();
        assert_eq!(ack.kind, MessageKind::HelloAck);
        let response = reddb_wire::redwire::build_auth_response_frame(2, response).unwrap();
        client.write_all(&encode_frame(&response)).await.unwrap();
        let login = read_frame_async(&mut client).await.unwrap();
        if login.kind != MessageKind::AuthOk {
            return vec![login];
        }
        let mut replies = Vec::new();
        // `Get` moves the session from the single-task loop to the split loop.
        let get = br#"{"collection":"open","id":"1"}"#.to_vec();
        for (cid, kind, payload) in [
            (3, MessageKind::QueryBinary, sql.as_bytes().to_vec()),
            (4, MessageKind::Get, get),
            (5, MessageKind::QueryBinary, sql.as_bytes().to_vec()),
        ] {
            let frame = build_request_frame(cid, kind, payload).unwrap();
            client.write_all(&encode_frame(&frame)).await.unwrap();
            let reply = read_frame_async(&mut client).await.unwrap();
            if kind == MessageKind::QueryBinary {
                replies.push(reply);
            }
        }
        drop(client);
        server.await.unwrap();
        replies
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_logged_in_user_named_anonymous_runs_as_that_user() {
        let auth = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(
                r#"{"id":"open","version":1,"statements":[
                {"effect":"allow","actions":["select"],"resources":["database:*","table:open"]}]}"#,
            )
            .expect("policy"),
        )
        .expect("store policy");
        auth.attach_policy(
            crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("anonymous")),
            "open",
        )
        .expect("attach policy");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        let runtime = RedDBRuntime::in_memory().expect("runtime");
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

        // The name comes from the identity provider, so no local account with
        // it has to exist.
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
            assert_eq!(replies.len(), 2, "{sql}: {replies:?}");
            for reply in replies {
                let body = String::from_utf8_lossy(&reply.payload);
                assert_eq!(reply.kind != MessageKind::Error, allowed, "{sql}: {body}");
                assert_eq!(body.contains("free"), allowed, "{sql}: {body}");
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

        // Without login, a session without a user keeps working.
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE open (id INT, note TEXT)",
            "INSERT INTO open (id, note) VALUES (1, 'free')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let replies = login_and_query(
            &Arc::new(runtime),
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
        let auth = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        runtime.set_auth_store(Arc::clone(&auth));
        runtime.execute_query("CREATE TABLE kept (id INT)").unwrap();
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
        // `Get` moves the session from the single-task loop to the split loop.
        let cases = endings.flat_map(|ending| [(ending, false), (ending, true)]);
        for ((ending, end_login), split) in cases {
            let _ = auth.delete_user("alice");
            auth.create_user("alice", "secret", Role::Write).unwrap();
            let key = auth.create_api_key("alice", "app", Role::Write).unwrap();
            let token = key.key;
            let (server_io, mut client) = tokio::io::duplex(64 * 1024);
            let (rt, store) = (Arc::clone(&runtime), Arc::clone(&auth));
            let server = tokio::spawn(async move {
                let _ = handle_session(server_io, rt, Some(store), None).await;
            });
            client.write_all(&[1u8]).await.unwrap();
            let hello =
                reddb_wire::redwire::build_client_hello_frame(1, ["bearer"], 0, None).unwrap();
            client.write_all(&encode_frame(&hello)).await.unwrap();
            read_frame_async(&mut client).await.unwrap();
            let bearer = reddb_wire::redwire::handshake::build_auth_response_bearer_payload(&token);
            let bearer = reddb_wire::redwire::build_auth_response_frame(2, bearer).unwrap();
            client.write_all(&encode_frame(&bearer)).await.unwrap();
            let accepted = read_frame_async(&mut client).await.unwrap();
            assert_eq!(accepted.kind, MessageKind::AuthOk);
            if split {
                let get = br#"{"collection":"missing","id":"1"}"#.to_vec();
                let get = build_request_frame(3, MessageKind::Get, get).unwrap();
                client.write_all(&encode_frame(&get)).await.unwrap();
                read_frame_async(&mut client).await.unwrap();
            }
            for sql in ["BEGIN", "INSERT INTO kept (id) VALUES (1)"] {
                let query = build_request_frame(4, MessageKind::Query, sql.into()).unwrap();
                client.write_all(&encode_frame(&query)).await.unwrap();
                let reply = read_frame_async(&mut client).await.unwrap();
                assert_eq!(reply.kind, MessageKind::Result, "{sql}");
            }

            end_login(&auth);
            // The client sends nothing more, and the connection still ends.
            let refused = read_frame_async(&mut client);
            let refused = tokio::time::timeout(std::time::Duration::from_secs(30), refused)
                .await
                .unwrap_or_else(|_| panic!("{ending}: the connection stays open"))
                .unwrap();
            assert_eq!(refused.kind, MessageKind::Error, "{ending}");
            assert!(String::from_utf8_lossy(&refused.payload).contains(ACCOUNT_ENDED));
            assert!(read_frame_async(&mut client).await.is_err(), "closed");
            server.await.unwrap();
            let kept = runtime.execute_query("SELECT id FROM kept").unwrap();
            assert!(kept.result.records.is_empty(), "{ending}");
        }
    }

    /// Reviewer finding on #3270: RedWire SCRAM had no throttle at all.
    #[tokio::test]
    async fn redwire_scram_failures_ban_the_source_and_delay_the_account() {
        use crate::auth::login_guard::{
            AccountGuardConfig, LoginGuard, LoginGuardConfig, SourceBanConfig,
        };
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        let store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        store.create_user("alice", "secret", Role::Read).unwrap();
        store.create_user("bob", "secret", Role::Read).unwrap();
        store.set_login_guard(LoginGuard::new(LoginGuardConfig {
            source: SourceBanConfig {
                enabled: true,
                max_retry: 3,
                ..SourceBanConfig::default()
            },
            account: AccountGuardConfig {
                delay_threshold: 2,
                min_delay: std::time::Duration::from_secs(60),
                max_delay: std::time::Duration::from_secs(60),
                ..AccountGuardConfig::default()
            },
            ..LoginGuardConfig::default()
        }));
        let attacker: std::net::IpAddr = "203.0.113.9".parse().unwrap();
        let other: std::net::IpAddr = "203.0.113.10".parse().unwrap();
        let login = |peer, user: &'static str, password: &'static str| {
            redwire_scram_login(runtime.clone(), store.clone(), peer, user, password)
        };

        // Successful logins are never counted.
        for _ in 0..5 {
            assert_eq!(login(attacker, "bob", "secret").await, Ok(true));
        }
        // Two failed proofs on alice from the attacker's address start the
        // delay of (alice, that address): its next attempt is refused before
        // the challenge, even with the right password...
        assert_eq!(login(attacker, "alice", "guess-1").await, Ok(false));
        assert_eq!(login(attacker, "alice", "guess-2").await, Ok(false));
        let refused = login(attacker, "alice", "secret").await.unwrap_err();
        assert!(refused.contains("too many login attempts"), "{refused}");
        // ...while alice from her own address gets in.
        assert_eq!(login(other, "alice", "secret").await, Ok(true));
        // A third failure from the attacker's address (an unknown account,
        // indistinguishable from a known one) bans the source for everyone.
        assert_eq!(login(attacker, "nobody", "guess-3").await, Ok(false));
        let refused = login(attacker, "bob", "secret").await.unwrap_err();
        assert!(refused.contains("too many login attempts"), "{refused}");
        // Bob from another address is fine.
        assert_eq!(login(other, "bob", "secret").await, Ok(true));
        let guard = store.login_guard();
        use crate::auth::login_guard::LoginGuardCounter as C;
        assert_eq!(guard.counter(C::Failures), 3);
        assert_eq!(guard.counter(C::SourceBans), 1);
    }

    /// A primary with two rows and a client that has logged in.
    async fn primary_session(
        dir: &std::path::Path,
    ) -> (
        Arc<RedDBRuntime>,
        tokio::io::DuplexStream,
        tokio::task::JoinHandle<()>,
    ) {
        let runtime = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(dir.join("primary.rdb"))
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("primary runtime");
        for sql in [
            "CREATE TABLE point_reads (id INT PRIMARY KEY, note TEXT)",
            "INSERT INTO point_reads (id, note) VALUES (1, 'first'), (2, 'second')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let runtime = Arc::new(runtime);
        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let rt = Arc::clone(&runtime);
        let server = tokio::spawn(async move {
            let _ = handle_session(server_io, rt, None, None).await;
        });
        client.write_all(&[1u8]).await.unwrap();
        let hello =
            reddb_wire::redwire::build_client_hello_frame(1, ["anonymous"], 0, None).unwrap();
        client.write_all(&encode_frame(&hello)).await.unwrap();
        assert_eq!(
            read_frame_async(&mut client).await.unwrap().kind,
            MessageKind::HelloAck
        );
        let login = reddb_wire::redwire::build_auth_response_frame(2, b"{}".to_vec()).unwrap();
        client.write_all(&encode_frame(&login)).await.unwrap();
        assert_eq!(
            read_frame_async(&mut client).await.unwrap().kind,
            MessageKind::AuthOk
        );
        (runtime, client, server)
    }

    /// A write that waits is given up when its client goes away, and the
    /// session ends. A transaction follows the same way as single statements.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_primary_gives_up_a_waiting_statement_when_its_client_is_gone() {
        use std::sync::atomic::Ordering;
        const WAITS: u64 = 7_310_101;

        let dir = tempfile::tempdir().expect("directory");
        let (runtime, mut client, server) = primary_session(dir.path()).await;
        let ask = |correlation: u64, sql: &str| {
            encode_frame(
                &build_request_frame(correlation, MessageKind::Query, sql.as_bytes().to_vec())
                    .unwrap(),
            )
        };
        let read = "SELECT note FROM point_reads WHERE id = 1";
        for (number, sql, note) in [
            (11, "BEGIN", None),
            (
                12,
                "UPDATE point_reads SET note = 'undone' WHERE id = 1",
                None,
            ),
            (13, read, Some("undone")),
            (14, "ROLLBACK", None),
            (15, read, Some("first")),
        ] {
            client.write_all(&ask(number, sql)).await.unwrap();
            let reply = read_frame_async(&mut client).await.unwrap();
            let body = String::from_utf8_lossy(&reply.payload).into_owned();
            assert_ne!(reply.kind, MessageKind::Error, "{sql}: {body}");
            assert!(note.is_none_or(|note| body.contains(note)), "{sql}: {body}");
        }

        REDWIRE_TEST_BLOCKING_GATE_CORRELATION.store(WAITS, Ordering::Release);
        let update = "UPDATE point_reads SET note = 'late' WHERE id = 1";
        client.write_all(&ask(WAITS, update)).await.unwrap();
        let entered = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while REDWIRE_TEST_BLOCKING_GATE_ENTERED.load(Ordering::Acquire) != WAITS {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await;
        drop(client);
        let ended = tokio::time::timeout(std::time::Duration::from_secs(20), server).await;
        REDWIRE_TEST_BLOCKING_GATE_CORRELATION.store(0, Ordering::Release);
        entered.expect("the write runs on its own thread");
        ended
            .expect("the statement still waits for a client that is gone")
            .unwrap();
        let kept = runtime.execute_query(read).expect(read);
        let kept = format!("{:?}", kept.result.records);
        assert!(kept.contains("first") && !kept.contains("late"), "{kept}");
    }

    /// The gate holds a statement on the blocking worker. A point read on a
    /// primary never gets there; a write does, it may wait for a replica.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_primary_answers_point_reads_without_another_thread() {
        use reddb_wire::query_with_params::{encode_query_with_params, ParamValue};
        use std::sync::atomic::Ordering;
        const READ: u64 = 7_310_001;
        const WRITE: u64 = 7_310_002;

        let dir = tempfile::tempdir().expect("directory");
        let (_runtime, mut client, server) = primary_session(dir.path()).await;

        let read = |correlation: u64, id: i64| {
            let payload = encode_query_with_params(
                "SELECT note FROM point_reads WHERE id = $1",
                &[ParamValue::Int(id)],
            )
            .unwrap();
            encode_frame(
                &build_request_frame(correlation, MessageKind::QueryWithParams, payload).unwrap(),
            )
        };
        REDWIRE_TEST_BLOCKING_GATE_CORRELATION.store(READ, Ordering::Release);
        client.write_all(&read(READ, 2)).await.unwrap();
        let reply = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            read_frame_async(&mut client),
        )
        .await;
        REDWIRE_TEST_BLOCKING_GATE_CORRELATION.store(WRITE, Ordering::Release);
        let reply = reply.expect("the read waited for a worker").unwrap();
        let body = String::from_utf8_lossy(&reply.payload).into_owned();
        assert!(body.contains("second") && !body.contains("first"), "{body}");

        let update = encode_query_with_params(
            "UPDATE point_reads SET note = 'changed' WHERE id = $1",
            &[ParamValue::Int(2)],
        )
        .unwrap();
        let update = build_request_frame(WRITE, MessageKind::QueryWithParams, update).unwrap();
        client.write_all(&encode_frame(&update)).await.unwrap();
        let entered = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while REDWIRE_TEST_BLOCKING_GATE_ENTERED.load(Ordering::Acquire) != WRITE {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await;
        REDWIRE_TEST_BLOCKING_GATE_CORRELATION.store(0, Ordering::Release);
        entered.expect("a write left the I/O workers");
        let reply = read_frame_async(&mut client).await.unwrap();
        assert_ne!(reply.kind, MessageKind::Error);

        // The next read sees the write, and a missing row is no error.
        client.write_all(&read(READ + 10, 2)).await.unwrap();
        let reply = read_frame_async(&mut client).await.unwrap();
        let body = String::from_utf8_lossy(&reply.payload).into_owned();
        assert!(body.contains("changed"), "{body}");
        client.write_all(&read(READ + 11, 3)).await.unwrap();
        let reply = read_frame_async(&mut client).await.unwrap();
        let body = String::from_utf8_lossy(&reply.payload).into_owned();
        assert!(
            reply.kind != MessageKind::Error && !body.contains("changed"),
            "{body}"
        );
        drop(client);
        server.await.unwrap();
    }

    #[test]
    fn b29_redwire_inline_guard_allows_standalone_and_replica_but_blocks_primary() {
        let standalone = RedDBRuntime::in_memory().expect("standalone runtime");
        assert!(
            can_run_redwire_inline_for_runtime(&standalone),
            "standalone runtime should use the fast inline RedWire path"
        );

        let dir = tempfile::tempdir().expect("tempdir");
        let primary = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(dir.path().join("primary.rdb"))
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("primary runtime");
        assert!(
            !can_run_redwire_inline_for_runtime(&primary),
            "primary replication runtime must offload RedWire frames off Tokio I/O workers (B-29)"
        );

        let replica = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(dir.path().join("replica.rdb"))
                .with_replication(crate::replication::ReplicationConfig::replica(
                    "http://127.0.0.1:5000",
                ))
                .with_replica_loop_enabled(false),
        )
        .expect("replica runtime");
        assert!(
            can_run_redwire_inline_for_runtime(&replica),
            "read-replica runtime should stay on the fast inline RedWire path"
        );
    }

    #[test]
    fn wave5e_redwire_authorized_mask_and_fast_point_select_classification() {
        let ctx = OperationContextFactory::build(OperationContextInput {
            request_id: Some("redwire-7-0".to_string()),
            connection_id: Some(1),
            ..OperationContextInput::default()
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
            assert!(
                mask.allows(kind),
                "precomputed mask must authorize {kind:?}"
            );
        }

        let fast_q = build_request_frame(
            1,
            MessageKind::Query,
            b"SELECT id, title FROM items WHERE id = 42".to_vec(),
        )
        .unwrap();
        assert!(redwire_is_fast_point_select(&fast_q));

        let mut qwp_payload = Vec::new();
        let sql = b"SELECT id, score FROM items WHERE id = $1";
        qwp_payload.extend_from_slice(&(sql.len() as u32).to_le_bytes());
        qwp_payload.extend_from_slice(sql);
        let fast_qwp = build_request_frame(2, MessageKind::QueryWithParams, qwp_payload).unwrap();
        assert!(redwire_is_fast_point_select(&fast_qwp));

        let join_q = build_request_frame(
            3,
            MessageKind::Query,
            b"SELECT * FROM a JOIN b ON a.id = b.id WHERE a.id = 1".to_vec(),
        )
        .unwrap();
        assert!(!redwire_is_fast_point_select(&join_q));

        let group_q = build_request_frame(
            4,
            MessageKind::Query,
            b"SELECT org_id, COUNT(*) FROM items WHERE active = true GROUP BY org_id".to_vec(),
        )
        .unwrap();
        assert!(!redwire_is_fast_point_select(&group_q));

        let insert_q = build_request_frame(
            5,
            MessageKind::Query,
            b"INSERT INTO items (id) VALUES (1)".to_vec(),
        )
        .unwrap();
        assert!(!redwire_is_fast_point_select(&insert_q));
    }

    /// The server answers first and frees the slot right after that, so a fast
    /// client can look too early. A slot that is never freed still fails.
    async fn wait_until_free(slot: &str, active: impl Fn() -> usize) {
        let start = std::time::Instant::now();
        while active() != 0 {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "the {slot} slot was not freed"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn redwire_wires_pre_auth_and_transaction_admission_gate_with_rollback() {
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("in-memory runtime"));
        runtime.set_execution_admission_gate_disabled(false);
        runtime.configure_transaction_admission(1, 0, 2);
        runtime.configure_pre_auth_admission(1, 0);

        let hello_frame = |cid: u64, name: &str| {
            reddb_wire::redwire::build_client_hello_frame(cid, ["anonymous"], 0, Some(name))
                .expect("build hello frame")
        };
        let auth_resp_frame = |cid: u64| {
            reddb_wire::redwire::build_auth_response_frame(cid, b"{}".to_vec())
                .expect("build auth response frame")
        };

        // 1. Pre-auth storm shield: hold the single pre-auth slot and confirm a
        //    new RedWire handshake sheds cleanly with `AuthFail(pre_auth_storm_shed)`.
        let held_pre = runtime
            .execution_admission()
            .pre_auth()
            .acquire()
            .await
            .expect("hold pre-auth slot");
        {
            let (server_io, mut storm_client) = tokio::io::duplex(16 * 1024);
            let rt_clone = Arc::clone(&runtime);
            let task =
                tokio::spawn(async move { handle_session(server_io, rt_clone, None, None).await });
            storm_client.write_all(&[1u8]).await.expect("minor");
            storm_client
                .write_all(&encode_frame(&hello_frame(99, "storm")))
                .await
                .expect("hello");
            let reply = read_frame_async(&mut storm_client)
                .await
                .expect("auth fail frame");
            assert_eq!(reply.kind, MessageKind::AuthFail);
            assert_eq!(reply.correlation_id, 99);
            let msg = String::from_utf8_lossy(&reply.payload);
            assert!(
                msg.contains("pre_auth_storm_shed"),
                "shed handshake must report pre_auth_storm_shed: {msg}"
            );
            let _ = task.await;
        }
        assert_eq!(
            runtime
                .execution_admission()
                .pre_auth()
                .snapshot()
                .shed_total,
            1
        );
        drop(held_pre);

        // 2. Normal RedWire handshake admits + releases PreAuthAdmission cleanly.
        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let rt_clone = Arc::clone(&runtime);
        let task =
            tokio::spawn(async move { handle_session(server_io, rt_clone, None, None).await });
        client.write_all(&[1u8]).await.expect("minor");
        client
            .write_all(&encode_frame(&hello_frame(1, "client")))
            .await
            .expect("hello");
        assert_eq!(
            read_frame_async(&mut client).await.expect("hello ack").kind,
            MessageKind::HelloAck
        );
        client
            .write_all(&encode_frame(&auth_resp_frame(2)))
            .await
            .expect("auth resp");
        assert_eq!(
            read_frame_async(&mut client).await.expect("auth ok").kind,
            MessageKind::AuthOk
        );
        let pre_auth = || runtime.execution_admission().pre_auth().snapshot();
        assert_eq!(pre_auth().admitted_total, 2); // held_pre + normal handshake
        wait_until_free("pre-auth", || pre_auth().active).await;

        // 3. Autocommit Query acquires and immediately releases TransactionPermit.
        client
            .write_all(&encode_frame(
                &build_request_frame(10, MessageKind::Query, b"SELECT 1 AS ok".to_vec()).unwrap(),
            ))
            .await
            .expect("select 1");
        let q1 = read_frame_async(&mut client).await.expect("q1");
        assert_eq!(q1.kind, MessageKind::Result);
        let transactions = || runtime.execution_admission().transaction_gate().snapshot();
        assert_eq!(transactions().admitted_total, 1);
        wait_until_free("transaction", || transactions().active).await;

        // 4. Explicit BEGIN -> SELECT -> COMMIT reuses single permit under
        //    active_max=1, queued_max=0 without deadlock and drops on COMMIT.
        client
            .write_all(&encode_frame(
                &build_request_frame(11, MessageKind::Query, b"BEGIN".to_vec()).unwrap(),
            ))
            .await
            .expect("begin");
        assert_eq!(
            read_frame_async(&mut client).await.expect("begin res").kind,
            MessageKind::Result
        );
        assert_eq!(
            runtime
                .execution_admission()
                .transaction_gate()
                .snapshot()
                .active,
            1
        );

        client
            .write_all(&encode_frame(
                &build_request_frame(12, MessageKind::Query, b"SELECT 2 AS in_tx".to_vec())
                    .unwrap(),
            ))
            .await
            .expect("select 2");
        assert_eq!(
            read_frame_async(&mut client).await.expect("q2").kind,
            MessageKind::Result
        );

        client
            .write_all(&encode_frame(
                &build_request_frame(13, MessageKind::Query, b"COMMIT".to_vec()).unwrap(),
            ))
            .await
            .expect("commit");
        assert_eq!(
            read_frame_async(&mut client)
                .await
                .expect("commit res")
                .kind,
            MessageKind::Result
        );
        wait_until_free("transaction", || transactions().active).await;
        assert_eq!(transactions().admitted_total, 2);

        // 5. Saturated gate rejects idle Query with `transaction_queue_full`,
        //    then rollback switch bypasses cleanly.
        let held_txn = runtime
            .execution_admission()
            .transaction_gate()
            .acquire()
            .await
            .expect("saturate txn gate");
        client
            .write_all(&encode_frame(
                &build_request_frame(14, MessageKind::Query, b"SELECT 3 AS sat".to_vec()).unwrap(),
            ))
            .await
            .expect("select 3");
        let sat = read_frame_async(&mut client).await.expect("sat err");
        assert_eq!(sat.kind, MessageKind::Error);
        let err_text = String::from_utf8_lossy(&sat.payload);
        assert!(
            err_text.contains("transaction_queue_full"),
            "saturated RedWire query must report transaction_queue_full: {err_text}"
        );
        assert_eq!(
            runtime
                .execution_admission()
                .transaction_gate()
                .snapshot()
                .rejected_total,
            1
        );

        runtime.set_execution_admission_gate_disabled(true);
        client
            .write_all(&encode_frame(
                &build_request_frame(15, MessageKind::Query, b"SELECT 4 AS bypassed".to_vec())
                    .unwrap(),
            ))
            .await
            .expect("select 4");
        assert_eq!(
            read_frame_async(&mut client).await.expect("q4").kind,
            MessageKind::Result
        );

        drop(held_txn);
        client
            .write_all(&encode_frame(
                &build_request_frame(16, MessageKind::Bye, Vec::new()).unwrap(),
            ))
            .await
            .expect("bye");
        let _ = read_frame_async(&mut client).await;
        task.await.expect("session join").expect("session ok");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b84_redwire_classifies_oltp_writes_point_reads_and_protects_reserve_from_analytics() {
        // 1. Direct SQL classifier coverage.
        for oltp_sql in [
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
            assert!(
                redwire_sql_is_latency_sensitive(oltp_sql.as_bytes()),
                "expected OLTP classification for: {oltp_sql}"
            );
        }
        for analytics_sql in [
            "SELECT region, COUNT(*), SUM(amount) FROM orders GROUP BY region",
            "SELECT COUNT(*) FROM orders WHERE id = 1",
            "SELECT SUM(amount) FROM orders WHERE region = 'us'",
            "SELECT * FROM orders",
            "SELECT a.id FROM orders a JOIN items b ON a.id = b.order_id WHERE a.id = 1",
            "SELECT id FROM orders WHERE region = 'us' ORDER BY id DESC LIMIT 10",
            "VACUUM orders",
        ] {
            assert!(
                !redwire_sql_is_latency_sensitive(analytics_sql.as_bytes()),
                "expected analytics classification for: {analytics_sql}"
            );
        }

        // 2. End-to-end RedWire session over duplex with active_max=3, cap=2, oltp_reserve=1.
        let runtime = Arc::new(RedDBRuntime::in_memory().expect("in-memory runtime"));
        runtime.set_execution_admission_gate_disabled(false);
        runtime.configure_execution_admission(3, 8, 5_000);
        runtime
            .execute_query("CREATE TABLE rw_b84 (id INT PRIMARY KEY, region TEXT, amount INT)")
            .expect("create table");
        runtime
            .execute_query("SET CONFIG runtime.execution_admission.analytics_max_concurrency = 2")
            .expect("set cap");
        runtime
            .execute_query("SET CONFIG runtime.execution_admission.oltp_reserved_slots = 1")
            .expect("set reserve");

        let (server_io, mut client) = tokio::io::duplex(64 * 1024);
        let rt_clone = Arc::clone(&runtime);
        let task =
            tokio::spawn(async move { handle_session(server_io, rt_clone, None, None).await });

        // Handshake
        client.write_all(&[1u8]).await.expect("minor");
        let hello = reddb_wire::redwire::build_client_hello_frame(1, ["anonymous"], 0, Some("b84"))
            .expect("hello");
        client
            .write_all(&encode_frame(&hello))
            .await
            .expect("write hello");
        let _challenge = read_frame_async(&mut client).await.expect("challenge");
        let auth_resp =
            reddb_wire::redwire::build_auth_response_frame(2, b"{}".to_vec()).expect("auth resp");
        client
            .write_all(&encode_frame(&auth_resp))
            .await
            .expect("write auth resp");
        let auth_ok = read_frame_async(&mut client).await.expect("auth ok");
        assert_eq!(auth_ok.kind, MessageKind::AuthOk);

        let build_qwp_payload = |sql: &str| -> Vec<u8> {
            let mut payload = Vec::with_capacity(4 + sql.len() + 4);
            payload.extend_from_slice(&(sql.len() as u32).to_le_bytes());
            payload.extend_from_slice(sql.as_bytes());
            payload.extend_from_slice(&0u32.to_le_bytes()); // 0 bound params
            payload
        };

        // Hold BOTH analytics slots (saturating analytics_max_concurrency = 2), leaving ONLY
        // the 1 OLTP-reserved slot free!
        let admission = runtime.execution_admission();
        let held_a1 = admission
            .try_acquire_classified(false)
            .expect("analytics slot 1");
        let held_a2 = admission
            .try_acquire_classified(false)
            .expect("analytics slot 2");
        assert!(
            admission.try_acquire_classified(false).is_none(),
            "analytics cap=2 must be saturated"
        );

        let snap_before_oltp = admission.metrics_snapshot();

        // Send QueryWithParams INSERT, Query INSERT, QueryWithParams point SELECT, Query point SELECT:
        // all 4 MUST immediately succeed via the OLTP-reserved slot and increment class="oltp"!
        for (cid, kind, payload) in [
            (
                10u64,
                MessageKind::QueryWithParams,
                build_qwp_payload("INSERT INTO rw_b84 (id, region, amount) VALUES (1, 'us', 100)"),
            ),
            (
                11u64,
                MessageKind::Query,
                b"INSERT INTO rw_b84 (id, region, amount) VALUES (2, 'eu', 200)".to_vec(),
            ),
            (
                12u64,
                MessageKind::QueryWithParams,
                build_qwp_payload("SELECT id, amount FROM rw_b84 WHERE id = 1"),
            ),
            (
                13u64,
                MessageKind::Query,
                b"SELECT id, amount FROM rw_b84 WHERE id = 2".to_vec(),
            ),
        ] {
            client
                .write_all(&encode_frame(
                    &build_request_frame(cid, kind, payload).unwrap(),
                ))
                .await
                .expect("write oltp frame");
            let reply = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                read_frame_async(&mut client),
            )
            .await
            .expect("OLTP frame must not block behind saturated analytics cap")
            .expect("read oltp reply");
            assert_eq!(
                reply.kind,
                MessageKind::Result,
                "OLTP frame {cid} failed: {}",
                String::from_utf8_lossy(&reply.payload)
            );
        }

        let snap_after_oltp = admission.metrics_snapshot();
        assert_eq!(
            snap_after_oltp.oltp.admitted_total - snap_before_oltp.oltp.admitted_total,
            4,
            "all 4 RedWire OLTP writes & point reads must increment class=\"oltp\""
        );
        assert_eq!(
            snap_after_oltp.analytics.admitted_total, snap_before_oltp.analytics.admitted_total,
            "RedWire OLTP operations must not charge class=\"analytics\""
        );

        // Release held analytics permits and run aggregate QueryWithParams + Query:
        // both MUST charge class="analytics"!
        drop(held_a1);
        drop(held_a2);
        let snap_before_agg = admission.metrics_snapshot();
        for (cid, kind, payload) in [
            (
                20u64,
                MessageKind::QueryWithParams,
                build_qwp_payload(
                    "SELECT region, COUNT(*) AS n, SUM(amount) AS s FROM rw_b84 GROUP BY region",
                ),
            ),
            (
                21u64,
                MessageKind::Query,
                b"SELECT COUNT(*) AS n FROM rw_b84 WHERE id = 1".to_vec(),
            ),
        ] {
            client
                .write_all(&encode_frame(
                    &build_request_frame(cid, kind, payload).unwrap(),
                ))
                .await
                .expect("write agg frame");
            let reply = read_frame_async(&mut client).await.expect("read agg reply");
            assert_eq!(
                reply.kind,
                MessageKind::Result,
                "analytics frame {cid} failed: {}",
                String::from_utf8_lossy(&reply.payload)
            );
        }

        let snap_after_agg = admission.metrics_snapshot();
        assert_eq!(
            snap_after_agg.analytics.admitted_total - snap_before_agg.analytics.admitted_total,
            2,
            "RedWire aggregate queries must increment class=\"analytics\""
        );
        assert_eq!(
            snap_after_agg.oltp.admitted_total, snap_before_agg.oltp.admitted_total,
            "RedWire aggregate queries must not consume class=\"oltp\""
        );

        client
            .write_all(&encode_frame(
                &build_request_frame(99, MessageKind::Bye, Vec::new()).unwrap(),
            ))
            .await
            .expect("bye");
        let _ = read_frame_async(&mut client).await;
        task.await.expect("session join").expect("session ok");
    }

    #[tokio::test]
    async fn b118a_redwire_read_only_session_enforces_fail_closed_and_isolates_rw_sibling() {
        let runtime =
            Arc::new(RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap());
        runtime
            .execute_query("CREATE TABLE rw_b118a (id INTEGER PRIMARY KEY, note TEXT)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO rw_b118a (id, note) VALUES (1, 'seed')")
            .expect("seed row");
        runtime
            .execute_query("CREATE QUEUE rw_b118a_q")
            .expect("create queue");

        // 1. Read-only RedWire session (`Hello.read_only = true`).
        let (mut ro_client, ro_server) = tokio::io::duplex(64 * 1024);
        let ro_rt = Arc::clone(&runtime);
        let ro_task =
            tokio::spawn(async move { handle_session(ro_server, ro_rt, None, None).await });

        ro_client.write_all(&[1u8]).await.expect("ro minor");
        let ro_hello = reddb_wire::redwire::build_client_hello_frame_with_read_only(
            1,
            ["anonymous"],
            FEATURE_PARAMS,
            Some("b118a-ro"),
            true,
        )
        .expect("ro hello");
        ro_client
            .write_all(&encode_frame(&ro_hello))
            .await
            .expect("write ro hello");
        let hello_ack = read_frame_async(&mut ro_client).await.expect("hello ack");
        assert_eq!(hello_ack.kind, MessageKind::HelloAck);
        let ack_decoded =
            reddb_wire::redwire::HelloAck::from_payload(&hello_ack.payload).expect("decode ack");
        assert_ne!(
            ack_decoded.features & FEATURE_READ_ONLY,
            0,
            "HelloAck must advertise FEATURE_READ_ONLY"
        );

        let auth_resp =
            reddb_wire::redwire::build_auth_response_frame(2, b"{}".to_vec()).expect("auth resp");
        ro_client
            .write_all(&encode_frame(&auth_resp))
            .await
            .expect("write auth resp");
        let auth_ok = read_frame_async(&mut ro_client).await.expect("auth ok");
        assert_eq!(auth_ok.kind, MessageKind::AuthOk);
        let ok_decoded =
            reddb_wire::redwire::AuthOk::from_payload(&auth_ok.payload).expect("decode auth ok");
        assert_ne!(
            ok_decoded.features & FEATURE_READ_ONLY,
            0,
            "AuthOk must advertise FEATURE_READ_ONLY"
        );

        let build_qwp_payload = |sql: &str| -> Vec<u8> {
            let mut payload = Vec::with_capacity(4 + sql.len() + 4);
            payload.extend_from_slice(&(sql.len() as u32).to_le_bytes());
            payload.extend_from_slice(sql.as_bytes());
            payload.extend_from_slice(&0u32.to_le_bytes());
            payload
        };

        // Read operations succeed on the read-only session.
        ro_client
            .write_all(&encode_frame(
                &build_request_frame(10, MessageKind::Ping, Vec::new()).unwrap(),
            ))
            .await
            .expect("ping");
        assert_eq!(
            read_frame_async(&mut ro_client).await.expect("pong").kind,
            MessageKind::Pong
        );

        ro_client
            .write_all(&encode_frame(
                &build_request_frame(
                    11,
                    MessageKind::Query,
                    b"SELECT id, note FROM rw_b118a WHERE id = 1".to_vec(),
                )
                .unwrap(),
            ))
            .await
            .expect("select");
        assert_eq!(
            read_frame_async(&mut ro_client)
                .await
                .expect("select reply")
                .kind,
            MessageKind::Result
        );

        let qwp_select = build_qwp_payload("SELECT id, note FROM rw_b118a WHERE id = 1");
        ro_client
            .write_all(&encode_frame(
                &build_request_frame(12, MessageKind::QueryWithParams, qwp_select).unwrap(),
            ))
            .await
            .expect("qwp select");
        assert_eq!(
            read_frame_async(&mut ro_client)
                .await
                .expect("qwp select reply")
                .kind,
            MessageKind::Result
        );

        // SQL writes, DDL, read-write transaction escalation, and binary write
        // opcodes all fail closed with a read-only violation Error frame.
        let typed_insert_payload =
            reddb_wire::redwire::encode_typed_insert(&reddb_wire::redwire::TypedInsertRequest {
                collection: "rw_b118a".into(),
                fields: vec![
                    reddb_wire::redwire::TypedInsertField {
                        name: "id".into(),
                        value: RedWireParamValue::Int(2),
                    },
                    reddb_wire::redwire::TypedInsertField {
                        name: "note".into(),
                        value: RedWireParamValue::Text("blocked".into()),
                    },
                ],
            })
            .expect("encode typed insert");
        let bulk_insert_payload =
            br#"{"collection":"rw_b118a","payload":{"id":3,"note":"blocked"}}"#.to_vec();
        let delete_payload = br#"{"collection":"rw_b118a","id":"1"}"#.to_vec();
        let queue_push_payload =
            reddb_wire::redwire::encode_queue_push(&reddb_wire::redwire::QueuePushRequest {
                queue: "rw_b118a_q".into(),
                side: reddb_wire::redwire::BinaryQueueSide::Right,
                payloads: vec![reddb_wire::redwire::BinaryQueuePayload::Text(
                    "blocked".into(),
                )],
            })
            .expect("encode queue push");
        let queue_ack_payload =
            reddb_wire::redwire::encode_queue_ack(&reddb_wire::redwire::QueueAckRequest {
                queue: "rw_b118a_q".into(),
                group: "g".into(),
                message_ids: vec![1],
                auto_refill_credits: false,
            })
            .expect("encode queue ack");
        let input_stream_open = br#"{"direction":"in","target":"rw_b118a"}"#.to_vec();
        let qwp_update = build_qwp_payload("UPDATE rw_b118a SET note = 'mut' WHERE id = 1");

        for (cid, kind, payload) in [
            (
                20u64,
                MessageKind::Query,
                b"INSERT INTO rw_b118a (id, note) VALUES (2, 'blocked')".to_vec(),
            ),
            (21, MessageKind::QueryWithParams, qwp_update),
            (
                22,
                MessageKind::Query,
                b"CREATE TABLE rw_b118a_blocked (id INTEGER PRIMARY KEY)".to_vec(),
            ),
            (23, MessageKind::Query, b"BEGIN READ WRITE".to_vec()),
            (24, MessageKind::TypedInsert, typed_insert_payload),
            (25, MessageKind::BulkInsert, bulk_insert_payload),
            (26, MessageKind::Delete, delete_payload),
            (27, MessageKind::QueuePush, queue_push_payload),
            (28, MessageKind::QueueAck, queue_ack_payload),
            (29, MessageKind::OpenStream, input_stream_open),
        ] {
            ro_client
                .write_all(&encode_frame(
                    &build_request_frame(cid, kind, payload).unwrap(),
                ))
                .await
                .expect("write blocked frame");
            let reply = read_frame_async(&mut ro_client)
                .await
                .expect("read blocked reply");
            assert_eq!(
                reply.kind,
                MessageKind::Error,
                "read-only RedWire session must reject frame {cid} ({kind:?}), got {:?}: {}",
                reply.kind,
                String::from_utf8_lossy(&reply.payload)
            );
            let msg = String::from_utf8_lossy(&reply.payload).to_ascii_lowercase();
            assert!(
                msg.contains("read-only"),
                "expected read-only error for frame {cid} ({kind:?}), got: {msg}"
            );
        }

        // 2. Concurrent sibling read-write RedWire session writes cleanly while
        //    the read-only session is still open.
        let (mut rw_client, rw_server) = tokio::io::duplex(64 * 1024);
        let rw_rt = Arc::clone(&runtime);
        let rw_task =
            tokio::spawn(async move { handle_session(rw_server, rw_rt, None, None).await });

        rw_client.write_all(&[1u8]).await.expect("rw minor");
        let rw_hello = reddb_wire::redwire::build_client_hello_frame(
            1,
            ["anonymous"],
            FEATURE_PARAMS,
            Some("b118a-rw"),
        )
        .expect("rw hello");
        rw_client
            .write_all(&encode_frame(&rw_hello))
            .await
            .expect("write rw hello");
        assert_eq!(
            read_frame_async(&mut rw_client).await.unwrap().kind,
            MessageKind::HelloAck
        );
        let rw_auth_resp =
            reddb_wire::redwire::build_auth_response_frame(2, b"{}".to_vec()).expect("rw auth");
        rw_client
            .write_all(&encode_frame(&rw_auth_resp))
            .await
            .expect("rw auth");
        assert_eq!(
            read_frame_async(&mut rw_client).await.unwrap().kind,
            MessageKind::AuthOk
        );
        rw_client
            .write_all(&encode_frame(
                &build_request_frame(
                    3,
                    MessageKind::Query,
                    b"INSERT INTO rw_b118a (id, note) VALUES (2, 'from-rw-sibling')".to_vec(),
                )
                .unwrap(),
            ))
            .await
            .expect("rw insert");
        assert_eq!(
            read_frame_async(&mut rw_client).await.unwrap().kind,
            MessageKind::Result
        );

        // Read-only session still sees the sibling write and still blocks writes.
        ro_client
            .write_all(&encode_frame(
                &build_request_frame(
                    30,
                    MessageKind::Query,
                    b"SELECT COUNT(*) AS n FROM rw_b118a".to_vec(),
                )
                .unwrap(),
            ))
            .await
            .expect("ro count");
        assert_eq!(
            read_frame_async(&mut ro_client).await.unwrap().kind,
            MessageKind::Result
        );

        let rows = runtime
            .execute_query("SELECT COUNT(*) AS n FROM rw_b118a")
            .expect("verify count");
        assert_eq!(
            rows.result.records[0].get("n"),
            Some(&reddb_types::Value::Integer(2))
        );

        for client in [&mut ro_client, &mut rw_client] {
            client
                .write_all(&encode_frame(
                    &build_request_frame(99, MessageKind::Bye, Vec::new()).unwrap(),
                ))
                .await
                .expect("bye");
            let _ = read_frame_async(client).await;
        }
        ro_task.await.expect("ro join").expect("ro ok");
        rw_task.await.expect("rw join").expect("rw ok");
    }

    async fn b121_assert_read_only_queue_claim_rejected(kind: MessageKind, queue: &str) {
        let runtime =
            Arc::new(RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).unwrap());
        runtime
            .execute_query(&format!("CREATE QUEUE {queue}"))
            .expect("create queue");
        runtime
            .execute_query(&format!("QUEUE GROUP CREATE {queue} workers"))
            .expect("create group");
        runtime
            .execute_query(&format!("QUEUE PUSH {queue} 'seed'"))
            .expect("seed queue");

        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let rt = Arc::clone(&runtime);
        let task = tokio::spawn(async move { handle_session(server, rt, None, None).await });
        client.write_all(&[1u8]).await.expect("minor");
        let hello = reddb_wire::redwire::build_client_hello_frame_with_read_only(
            1,
            ["anonymous"],
            FEATURE_PARAMS,
            Some("b121-read-only"),
            true,
        )
        .expect("hello");
        client
            .write_all(&encode_frame(&hello))
            .await
            .expect("send hello");
        assert_eq!(
            read_frame_async(&mut client).await.unwrap().kind,
            MessageKind::HelloAck
        );
        let auth = reddb_wire::redwire::build_auth_response_frame(2, b"{}".to_vec()).expect("auth");
        client
            .write_all(&encode_frame(&auth))
            .await
            .expect("send auth");
        assert_eq!(
            read_frame_async(&mut client).await.unwrap().kind,
            MessageKind::AuthOk
        );

        let payload = match kind {
            MessageKind::QueueWaitOpen => format!(
                r#"{{"queue":"{queue}","group":"workers","consumer":"ro","count":1,"wait_ms":1000}}"#
            )
            .into_bytes(),
            MessageKind::QueueSubscribe => reddb_wire::redwire::encode_queue_subscribe(
                &reddb_wire::redwire::QueueSubscribeRequest {
                    queue: queue.into(),
                    group: "workers".into(),
                    consumer: "ro".into(),
                    prefetch_credits: 1,
                    max_batch: 1,
                },
            )
            .expect("encode subscribe"),
            _ => panic!("unexpected test opcode"),
        };
        let request = build_stream_frame(3, 7, kind, payload).expect("request");
        client
            .write_all(&encode_frame(&request))
            .await
            .expect("send request");
        let reply = tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut client))
            .await
            .expect("queue response deadline")
            .expect("queue response");
        let observed = if reply.kind == MessageKind::OpenAck {
            tokio::time::timeout(Duration::from_secs(3), read_frame_async(&mut client))
                .await
                .expect("subscription event deadline")
                .expect("subscription event")
                .kind
        } else {
            reply.kind
        };
        let pending = runtime
            .execute_query(&format!("QUEUE PENDING {queue} GROUP workers"))
            .expect("inspect pending")
            .result
            .records
            .len();
        assert_eq!(
            reply.kind,
            MessageKind::Error,
            "read-only {kind:?} must fail before claiming a lease; observed {observed:?}, pending={pending}"
        );
        assert!(String::from_utf8_lossy(&reply.payload)
            .to_ascii_lowercase()
            .contains("read-only"));
        assert_eq!(pending, 0, "read-only opcode must not create a queue lease");
        let available = runtime
            .execute_query(&format!(
                "QUEUE READ {queue} GROUP workers CONSUMER rw COUNT 1"
            ))
            .expect("read-write consumer claim");
        assert_eq!(available.result.records.len(), 1);

        client
            .write_all(&encode_frame(
                &build_request_frame(4, MessageKind::Bye, Vec::new()).unwrap(),
            ))
            .await
            .expect("bye");
        let _ = read_frame_async(&mut client).await;
        task.await.expect("session join").expect("session ok");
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
