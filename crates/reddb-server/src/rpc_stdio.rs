//! JSON-RPC 2.0 line-delimited stdio mode for the `red` binary.
//!
//! See `PLAN_DRIVERS.md` for the protocol spec. This module is the
//! sole server-side implementation of the protocol — drivers in
//! every language target this contract.
//!
//! Loop:
//!   1. Read a line from stdin (UTF-8, terminated by `\n`).
//!   2. Parse it as a JSON-RPC 2.0 request envelope.
//!   3. Dispatch on `method` to the runtime.
//!   4. Serialize the response as a single line on stdout, flush.
//!   5. Repeat until EOF or `close` method received.
//!
//! Errors do not crash the loop. Panics inside a method handler are
//! caught and reported as `INTERNAL_ERROR` so a buggy query cannot
//! kill the daemon.

mod cache;
mod sync;

use std::io::{BufRead, BufReader, Stdin, Write};
use std::panic::AssertUnwindSafe;

use tokio::sync::Mutex as AsyncMutex;

use crate::application::entity::{CreateRowInput, CreateRowsBatchInput};
use crate::application::ports::RuntimeEntityPort;
use crate::json::{self as json, Value};
use crate::runtime::query_request::{
    ParamValue, PreparedId, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use crate::runtime::{RedDBRuntime, RuntimeQueryResult};
use crate::storage::query::unified::UnifiedRecord;
#[cfg(not(target_family = "wasm"))]
use reddb_grpc_proto::RedDBClient;
use reddb_types::Value as SchemaValue;

/// Which backend the stdio loop is wrapping.
///
/// `Local` = the in-process engine (embedded). `Remote` = a tonic client
/// to a standalone `red server` talking gRPC. The remote variant is
/// boxed because `RedDBClient` + a `tokio::Runtime` reference is ~248
/// bytes against `Local`'s ~8 bytes (clippy::large_enum_variant).
///
/// The mutex uses `tokio::sync::Mutex` instead of `std::sync::Mutex`
/// because `dispatch_method_remote` holds the guard across `.await`
/// points inside `tokio_rt.block_on(...)` — holding a sync mutex
/// across an await would be a correctness bug in more complex
/// runtimes.
enum Backend<'a> {
    Local(&'a RedDBRuntime),
    #[cfg(not(target_family = "wasm"))]
    Remote(Box<RemoteBackend<'a>>),
}

#[cfg(not(target_family = "wasm"))]
struct RemoteBackend<'a> {
    client: AsyncMutex<RedDBClient>,
    tokio_rt: &'a tokio::runtime::Runtime,
}

/// Protocol version reported by the `version` method.
pub const PROTOCOL_VERSION: &str = "1.0";
const STDIO_BULK_INSERT_CHUNK_ROWS: usize = 500;

/// Remote behavior for one catalogued stdio method.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StdioRemoteDisposition {
    Served,
    Unsupported { error_code: &'static str },
}

/// One stdio JSON-RPC method mapped onto the canonical command vocabulary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StdioMethodCatalogEntry {
    pub(crate) method: &'static str,
    pub(crate) command_id: &'static str,
    pub(crate) remote: StdioRemoteDisposition,
}

const fn stdio_method(
    method: &'static str,
    command_id: &'static str,
    remote: StdioRemoteDisposition,
) -> StdioMethodCatalogEntry {
    StdioMethodCatalogEntry {
        method,
        command_id,
        remote,
    }
}

const fn served(method: &'static str, command_id: &'static str) -> StdioMethodCatalogEntry {
    stdio_method(method, command_id, StdioRemoteDisposition::Served)
}

const fn unsupported(
    method: &'static str,
    command_id: &'static str,
    error_code: &'static str,
) -> StdioMethodCatalogEntry {
    stdio_method(
        method,
        command_id,
        StdioRemoteDisposition::Unsupported { error_code },
    )
}

const fn cache_method(method: &'static str) -> StdioMethodCatalogEntry {
    unsupported(method, method, "UNSUPPORTED_TRANSPORT")
}

/// The complete non-auth stdio surface. Keeping the local command binding and
/// remote disposition in one table makes a silent local-only method impossible:
/// dispatch rejects any non-auth method absent from this catalog.
const STDIO_METHOD_CATALOG: &[StdioMethodCatalogEntry] = &[
    cache_method("cache.get"),
    cache_method("cache.put"),
    cache_method("cache.exists"),
    cache_method("cache.invalidate"),
    cache_method("cache.invalidate_prefix"),
    cache_method("cache.invalidate_tags"),
    cache_method("cache.flush_namespace"),
    unsupported("checkpoint", "physical.checkpoint", "UNSUPPORTED_TRANSPORT"),
    unsupported(
        "tx.begin",
        "query.execute",
        error_code::TX_NOT_SUPPORTED_REMOTE,
    ),
    unsupported(
        "tx.commit",
        "query.execute",
        error_code::TX_NOT_SUPPORTED_REMOTE,
    ),
    unsupported(
        "query.open",
        "streams.query.output",
        error_code::CURSOR_NOT_SUPPORTED_REMOTE,
    ),
    unsupported(
        "query.next",
        "streams.query.output",
        error_code::CURSOR_NOT_SUPPORTED_REMOTE,
    ),
    unsupported(
        "query.close",
        "streams.query.cancel",
        error_code::CURSOR_NOT_SUPPORTED_REMOTE,
    ),
    unsupported(
        "tx.rollback",
        "query.execute",
        error_code::TX_NOT_SUPPORTED_REMOTE,
    ),
    served("version", "health.live"),
    served("health", "ops.health.aggregate"),
    served("query", "query.execute"),
    unsupported(
        reddb_wire::sync::ROW_V1,
        "query.execute",
        "UNSUPPORTED_TRANSPORT",
    ),
    unsupported(
        "prepare",
        "query.execute",
        error_code::PREPARED_NOT_SUPPORTED_REMOTE,
    ),
    unsupported(
        "execute_prepared",
        "query.execute",
        error_code::PREPARED_NOT_SUPPORTED_REMOTE,
    ),
    served("insert", "collections.rows.create"),
    served("bulk_insert", "collections.bulk.rows"),
    served("get", "collections.entities.get"),
    served("delete", "collections.entities.delete"),
    served("close", "health.live"),
];

pub(crate) fn stdio_method_catalog() -> &'static [StdioMethodCatalogEntry] {
    STDIO_METHOD_CATALOG
}

/// Stable error codes. Drivers map these to idiomatic exceptions.
pub mod error_code {
    pub const PARSE_ERROR: &str = "PARSE_ERROR";
    pub const INVALID_REQUEST: &str = "INVALID_REQUEST";
    pub const INVALID_PARAMS: &str = "INVALID_PARAMS";
    pub const QUERY_ERROR: &str = "QUERY_ERROR";
    pub const NOT_FOUND: &str = "NOT_FOUND";
    pub const INTERNAL_ERROR: &str = "INTERNAL_ERROR";
    /// `tx.begin` was called while a transaction was already open in the
    /// same session.
    pub const TX_ALREADY_OPEN: &str = "TX_ALREADY_OPEN";
    /// `tx.commit` / `tx.rollback` was called without a matching
    /// `tx.begin`.
    pub const NO_TX_OPEN: &str = "NO_TX_OPEN";
    /// A buffered statement failed during `tx.commit` replay. The error
    /// message carries the index of the failing op and the number of
    /// operations that successfully applied before the failure.
    pub const TX_REPLAY_FAILED: &str = "TX_REPLAY_FAILED";
    /// Transactions over the remote gRPC proxy are not supported yet.
    pub const TX_NOT_SUPPORTED_REMOTE: &str = "TX_NOT_SUPPORTED_REMOTE";
    /// Cursors over the remote gRPC proxy are not supported yet.
    pub const CURSOR_NOT_SUPPORTED_REMOTE: &str = "CURSOR_NOT_SUPPORTED_REMOTE";
    /// Prepared statements over the remote gRPC proxy are not supported yet.
    pub const PREPARED_NOT_SUPPORTED_REMOTE: &str = "PREPARED_NOT_SUPPORTED_REMOTE";
    /// `query.next` / `query.close` referenced an unknown cursor id.
    /// Either the cursor was never opened, already closed, or was
    /// automatically dropped when its rows were exhausted.
    pub const CURSOR_NOT_FOUND: &str = "CURSOR_NOT_FOUND";
    /// Too many concurrent cursors open in a single session.
    pub const CURSOR_LIMIT_EXCEEDED: &str = "CURSOR_LIMIT_EXCEEDED";
}

/// Maximum number of cursors a single stdio session may hold open
/// simultaneously. Serves as a memory-pressure guard against runaway
/// clients that `query.open` without ever closing.
pub(crate) const MAX_CURSORS_PER_SESSION: usize = 64;
/// Default batch size for `query.next` when the client does not specify
/// one explicitly. Tuned for small-to-medium rows; large-row clients
/// should set a smaller value.
pub(crate) const DEFAULT_CURSOR_BATCH_SIZE: usize = 100;
/// Hard upper bound on `query.next` batch size. Prevents a single call
/// from stalling the stdio loop with a multi-megabyte line.
pub(crate) const MAX_CURSOR_BATCH_SIZE: usize = 10_000;

// ---------------------------------------------------------------------------
// Session state (transaction buffer)
// ---------------------------------------------------------------------------
//
// Transactions in the stdio protocol are scoped to a single connection —
// one process = one session = at most one open transaction. The state
// lives in the stack of `run_backend` so nothing leaks between
// connections, and there is no cross-session visibility of buffered
// writes.
//
// Isolation model: `read_committed_deferred`. Reads inside a transaction
// observe the latest *committed* state; they do **not** see writes the
// same session has buffered via `insert` / `delete` / `bulk_insert`.
// Commit replay opens a real engine transaction and relies on the live
// SnapshotManager xid/FCW path for ordering and rollback. Reads before
// commit still do not see this session's buffered writes.

/// Per-connection session that tracks the currently open transaction
/// and any active streaming cursors.
pub(crate) struct Session {
    next_tx_id: u64,
    current_tx: Option<OpenTx>,
    next_cursor_id: u64,
    cursors: std::collections::HashMap<u64, Cursor>,
    /// Request-module prepared state scoped to this stdio connection.
    prepared: PreparedRegistry,
}

impl Session {
    pub(crate) fn new() -> Self {
        Self {
            next_tx_id: 1,
            current_tx: None,
            next_cursor_id: 1,
            cursors: std::collections::HashMap::new(),
            prepared: PreparedRegistry::new(),
        }
    }

    fn open_tx(&mut self) -> Result<u64, (&'static str, String)> {
        if let Some(tx) = &self.current_tx {
            return Err((
                error_code::TX_ALREADY_OPEN,
                format!("transaction {} already open in this session", tx.tx_id),
            ));
        }
        let tx_id = self.next_tx_id;
        self.next_tx_id = self.next_tx_id.saturating_add(1);
        self.current_tx = Some(OpenTx {
            tx_id,
            write_set: Vec::new(),
        });
        Ok(tx_id)
    }

    fn take_tx(&mut self) -> Option<OpenTx> {
        self.current_tx.take()
    }

    fn current_tx_mut(&mut self) -> Option<&mut OpenTx> {
        self.current_tx.as_mut()
    }

    /// Register a freshly materialised cursor and return its id.
    /// Enforces [`MAX_CURSORS_PER_SESSION`] before allocating.
    fn insert_cursor(&mut self, cursor: Cursor) -> Result<u64, (&'static str, String)> {
        if self.cursors.len() >= MAX_CURSORS_PER_SESSION {
            return Err((
                error_code::CURSOR_LIMIT_EXCEEDED,
                format!(
                    "session already holds {} cursors (max {}) — close some before opening new ones",
                    self.cursors.len(),
                    MAX_CURSORS_PER_SESSION
                ),
            ));
        }
        let id = self.next_cursor_id;
        self.next_cursor_id = self.next_cursor_id.saturating_add(1);
        let mut cursor = cursor;
        cursor.cursor_id = id;
        self.cursors.insert(id, cursor);
        Ok(id)
    }

    fn cursor_mut(&mut self, id: u64) -> Option<&mut Cursor> {
        self.cursors.get_mut(&id)
    }

    fn drop_cursor(&mut self, id: u64) -> Option<Cursor> {
        self.cursors.remove(&id)
    }

    fn clear_cursors(&mut self) {
        self.cursors.clear();
    }
}

impl Default for Session {
    fn default() -> Self {
        Self::new()
    }
}

/// An in-flight transaction for a single stdio session.
struct OpenTx {
    tx_id: u64,
    write_set: Vec<PendingSql>,
}

/// A buffered mutation waiting for `tx.commit`. Each variant carries a
/// ready-to-execute SQL string so the replay loop is a straight
/// `execute_query` call.
enum PendingSql {
    Insert(String),
    Delete(String),
}

impl PendingSql {
    fn sql(&self) -> &str {
        match self {
            PendingSql::Insert(s) | PendingSql::Delete(s) => s,
        }
    }
}

/// An open streaming cursor over a materialised query result.
///
/// MVP model: the underlying [`RuntimeQueryResult`] has already been
/// fully executed at `query.open` time and lives inside the cursor.
/// Each `query.next` call slices off `batch_size` rows from the tail and
/// advances `position`. This pays normal memory cost but lets the client
/// consume the result in chunks, abort mid-stream, or pipeline the next
/// batch request while processing the previous one.
///
/// A future iteration can swap the rows field for a lazy iterator pulled
/// from the execution engine without changing the wire protocol.
pub(crate) struct Cursor {
    cursor_id: u64,
    rows: Vec<UnifiedRecord>,
    position: usize,
}

impl Cursor {
    fn new(rows: Vec<UnifiedRecord>) -> Self {
        Self {
            cursor_id: 0, // overwritten by Session::insert_cursor
            rows,
            position: 0,
        }
    }

    fn total(&self) -> usize {
        self.rows.len()
    }

    fn remaining(&self) -> usize {
        self.rows.len().saturating_sub(self.position)
    }

    fn is_exhausted(&self) -> bool {
        self.position >= self.rows.len()
    }

    /// Extract up to `batch_size` rows from the current position forward.
    /// Advances the position to the end of the returned slice.
    fn take_batch(&mut self, batch_size: usize) -> &[UnifiedRecord] {
        let end = (self.position + batch_size).min(self.rows.len());
        let slice = &self.rows[self.position..end];
        self.position = end;
        slice
    }
}

/// Run the stdio JSON-RPC loop against a local in-process runtime.
///
/// Returns the process exit code. `0` on normal shutdown (EOF or
/// explicit `close`). Non-zero only on fatal I/O errors reading
/// stdin or writing stdout.
pub fn run(runtime: &RedDBRuntime) -> i32 {
    run_with_io(runtime, std::io::stdin(), &mut std::io::stdout())
}

/// Run the stdio JSON-RPC loop as a proxy to a remote gRPC server.
///
/// Every method is forwarded via tonic. This is what
/// `red rpc --stdio --connect grpc://host:port` uses, and it is also
/// what the JS and Python drivers spawn when the user calls
/// `connect("grpc://...")`.
#[cfg(not(target_family = "wasm"))]
pub fn run_remote(endpoint: &str, token: Option<String>) -> i32 {
    let tokio_rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            tracing::error!(err = %e, "rpc: failed to build tokio runtime");
            return 1;
        }
    };
    let client = match tokio_rt.block_on(RedDBClient::connect(endpoint, token)) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(endpoint, err = %e, "rpc: failed to connect");
            return 1;
        }
    };
    let backend = Backend::Remote(Box::new(RemoteBackend {
        client: AsyncMutex::new(client),
        tokio_rt: &tokio_rt,
    }));
    run_backend(&backend, std::io::stdin(), &mut std::io::stdout())
}

/// Same as [`run`] but takes explicit I/O handles. Used by tests.
pub fn run_with_io<W: Write>(runtime: &RedDBRuntime, stdin: Stdin, stdout: &mut W) -> i32 {
    run_backend(&Backend::Local(runtime), stdin, stdout)
}

/// One JSON-RPC session over an in-process engine, driven a request at a
/// time instead of by a stdin loop.
///
/// This is the transport an embedded language binding (the Node addon) uses
/// so it speaks the exact protocol and method surface the `red rpc --stdio`
/// subprocess serves, without spawning anything: transactions, cursors and
/// prepared statements live in the [`Session`], and the runtime's per-
/// connection transaction state is keyed by this session's own connection id.
///
/// The connection id is a thread-local, so it is installed around every
/// [`handle`](Self::handle) call rather than once: the caller may service
/// requests from different threads (a binding's worker pool) and must not
/// leak the id onto a thread that is returned to a pool.
pub struct EmbeddedRpcSession {
    runtime: std::sync::Arc<RedDBRuntime>,
    session: Session,
    conn_id: u64,
}

impl EmbeddedRpcSession {
    pub fn new(runtime: std::sync::Arc<RedDBRuntime>) -> Self {
        Self {
            runtime,
            session: Session::new(),
            conn_id: next_stdio_conn_id(),
        }
    }

    /// Handle one request line and return the single-line JSON response plus
    /// whether it was the `close` method (the caller should then drop the
    /// session). Never panics: handler panics are reported as
    /// `INTERNAL_ERROR` responses, exactly as over stdio.
    pub fn handle(&mut self, line: &str) -> (String, bool) {
        crate::runtime::impl_core::set_current_connection_id(self.conn_id);
        let response = handle_line(&Backend::Local(&self.runtime), &mut self.session, line);
        crate::runtime::impl_core::clear_current_connection_id();
        let closed = response.contains("\"__close__\":true");
        (response, closed)
    }
}

impl Drop for EmbeddedRpcSession {
    fn drop(&mut self) {
        // Same as stdio EOF: an open transaction is dropped unapplied.
        let _ = self.session.take_tx();
    }
}

/// Per-stdio-session connection-id counter. Each session captures a
/// unique id so its `tx.commit` BEGIN/COMMIT pair routes to a distinct
/// `TxnContext` in the runtime — without this every stdio session
/// would share `conn_id = 0` and trample each other's transactions.
/// Starts at a high base so we don't collide with PG-wire / gRPC
/// transports that allocate from their own pools below.
static STDIO_SESSION_CONN_ID: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(1_000_000);

fn next_stdio_conn_id() -> u64 {
    STDIO_SESSION_CONN_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

fn run_backend<W: Write>(backend: &Backend<'_>, stdin: Stdin, stdout: &mut W) -> i32 {
    let reader = BufReader::new(stdin.lock());
    let mut session = Session::new();
    // Bind the session to a stable connection id so the runtime's
    // Transaction State (keyed by conn_id) survives across `handle_line`
    // calls within the same session.
    let conn_id = next_stdio_conn_id();
    crate::runtime::impl_core::set_current_connection_id(conn_id);
    for line_result in reader.lines() {
        let line = match line_result {
            Ok(l) => l,
            Err(e) => {
                let _ = writeln!(
                    stdout,
                    "{}",
                    error_response(&Value::Null, error_code::INTERNAL_ERROR, &e.to_string())
                );
                let _ = stdout.flush();
                return 1;
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let response = handle_line(backend, &mut session, &line);
        if writeln!(stdout, "{}", response).is_err() || stdout.flush().is_err() {
            return 1;
        }
        if response.contains("\"__close__\":true") {
            return 0;
        }
    }
    // EOF: silently drop any open transaction — atomicity is preserved
    // (nothing was ever applied to the store) and no error is surfaced to
    // the caller because EOF may be graceful client disconnect.
    let _ = session.take_tx();
    crate::runtime::impl_core::clear_current_connection_id();
    0
}

/// Parse one input line and dispatch. Always returns a single-line
/// JSON string suitable for direct write to stdout. Never panics
/// (panics inside handlers are caught and reported).
fn handle_line(backend: &Backend<'_>, session: &mut Session, line: &str) -> String {
    let parsed: Value = match json::from_str(line) {
        Ok(v) => v,
        Err(err) => {
            return error_response(
                &Value::Null,
                error_code::PARSE_ERROR,
                &format!("invalid JSON: {err}"),
            );
        }
    };

    let id = parsed.get("id").cloned().unwrap_or(Value::Null);

    let method = match parsed.get("method").and_then(Value::as_str) {
        Some(m) => m.to_string(),
        None => {
            return error_response(&id, error_code::INVALID_REQUEST, "missing 'method' field");
        }
    };

    let params = parsed.get("params").cloned().unwrap_or(Value::Null);

    let dispatch = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let entry = stdio_method_catalog()
            .iter()
            .find(|entry| entry.method == method);
        if !method.starts_with("auth.") && entry.is_none() {
            return Err((
                error_code::INVALID_REQUEST,
                format!("unknown method: {method}"),
            ));
        }
        #[cfg(not(target_family = "wasm"))]
        if let Some(entry) = entry {
            if crate::server::command_catalog()
                .command(entry.command_id)
                .is_none()
            {
                return Err((
                    error_code::INTERNAL_ERROR,
                    format!(
                        "stdio method {method} names missing catalog command {}",
                        entry.command_id
                    ),
                ));
            }
        }

        match backend {
            Backend::Local(rt) => dispatch_method(rt, session, &method, &params),
            #[cfg(not(target_family = "wasm"))]
            Backend::Remote(remote) => match entry.map(|entry| entry.remote) {
                Some(StdioRemoteDisposition::Unsupported { error_code }) => Err((
                    error_code,
                    format!("{method} is not supported over remote gRPC yet"),
                )),
                Some(StdioRemoteDisposition::Served) | None => {
                    dispatch_method_remote(&remote.client, remote.tokio_rt, &method, &params)
                }
            },
        }
    }));

    match dispatch {
        Ok(Ok(result)) => success_response(&id, &result, method == "close"),
        Ok(Err((code, msg))) => error_response(&id, code, &msg),
        Err(_) => error_response(&id, error_code::INTERNAL_ERROR, "handler panicked (caught)"),
    }
}

fn json_obj<const N: usize>(entries: [(&str, Value); N]) -> Value {
    Value::Object(
        entries
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    )
}

fn req_str<'a>(params: &'a Value, key: &str) -> Result<&'a str, (&'static str, String)> {
    params.get(key).and_then(Value::as_str).ok_or_else(|| {
        (
            error_code::INVALID_PARAMS,
            format!("missing '{key}' string"),
        )
    })
}

fn req_u64(params: &Value, key: &str, missing_msg: &str) -> Result<u64, (&'static str, String)> {
    params
        .get(key)
        .and_then(Value::as_f64)
        .map(|n| n as u64)
        .ok_or_else(|| (error_code::INVALID_PARAMS, missing_msg.to_string()))
}

fn map_query_error(error: crate::api::RedDBError) -> (&'static str, String) {
    let code = if matches!(error, crate::api::RedDBError::Validation { .. }) {
        error_code::INVALID_PARAMS
    } else {
        error_code::QUERY_ERROR
    };
    (code, error.to_string())
}

fn version_payload() -> Value {
    json_obj([
        (
            "version",
            Value::String(env!("CARGO_PKG_VERSION").to_string()),
        ),
        ("protocol", Value::String(PROTOCOL_VERSION.to_string())),
    ])
}

/// Dispatch a parsed method call. Returns the `result` value on
/// success or `(error_code, message)` on failure.
fn dispatch_method(
    runtime: &RedDBRuntime,
    session: &mut Session,
    method: &str,
    params: &Value,
) -> Result<Value, (&'static str, String)> {
    match method {
        method if method.starts_with("cache.") => {
            cache::dispatch(runtime.result_blob_cache(), method, params)
        }
        "tx.begin" => {
            let tx_id = session.open_tx()?;
            Ok(json_obj([
                ("tx_id", Value::Number(tx_id as f64)),
                (
                    "isolation",
                    Value::String("read_committed_deferred".to_string()),
                ),
            ]))
        }

        "tx.commit" => {
            let tx = session.take_tx().ok_or((
                error_code::NO_TX_OPEN,
                "no transaction is open in this session".to_string(),
            ))?;
            let tx_id = tx.tx_id;
            let op_count = tx.write_set.len();

            // Drive the replay through a real engine transaction so
            // failures roll back the buffered write_set atomically.
            let replay: Result<(u64, usize), (usize, String)> = (|| {
                runtime
                    .execute_query("BEGIN")
                    .map_err(|e| (0usize, format!("BEGIN: {e}")))?;
                let mut total_affected: u64 = 0;
                for (idx, op) in tx.write_set.iter().enumerate() {
                    match runtime.execute_query(op.sql()) {
                        Ok(qr) => total_affected += qr.affected_rows,
                        Err(e) => {
                            let _ = runtime.execute_query("ROLLBACK");
                            return Err((idx, e.to_string()));
                        }
                    }
                }
                runtime
                    .execute_query("COMMIT")
                    .map_err(|e| (op_count, format!("COMMIT: {e}")))?;
                Ok((total_affected, op_count))
            })();

            match replay {
                Ok((affected, replayed)) => Ok(json_obj([
                    ("tx_id", Value::Number(tx_id as f64)),
                    ("ops_replayed", Value::Number(replayed as f64)),
                    ("affected", Value::Number(affected as f64)),
                ])),
                Err((failed_idx, msg)) => Err((
                    error_code::TX_REPLAY_FAILED,
                    format!(
                        "tx {tx_id} replay failed at op {failed_idx}/{op_count}: {msg} \
                         (ops 0..{failed_idx} already applied and are NOT rolled back)"
                    ),
                )),
            }
        }

        "query.open" => {
            let sql = req_str(params, "sql")?;
            let qr = runtime
                .execute_query(sql)
                .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;

            let columns: Vec<String> = qr
                .result
                .records
                .first()
                .map(|first| {
                    let mut keys: Vec<String> = first
                        .column_names()
                        .into_iter()
                        .map(|k| k.to_string())
                        .collect();
                    keys.sort();
                    keys
                })
                .unwrap_or_default();

            let cursor = Cursor::new(qr.result.records);
            let total = cursor.total();
            let cursor_id = session.insert_cursor(cursor)?;

            Ok(json_obj([
                ("cursor_id", Value::Number(cursor_id as f64)),
                (
                    "columns",
                    Value::Array(columns.into_iter().map(Value::String).collect()),
                ),
                ("total_rows", Value::Number(total as f64)),
            ]))
        }

        "query.next" => {
            let cursor_id = req_u64(params, "cursor_id", "missing 'cursor_id' number")?;
            let batch_size = params
                .get("batch_size")
                .and_then(|v| v.as_f64())
                .map(|n| n as usize)
                .unwrap_or(DEFAULT_CURSOR_BATCH_SIZE)
                .clamp(1, MAX_CURSOR_BATCH_SIZE);

            let (rows, done, remaining) = {
                let cursor = session.cursor_mut(cursor_id).ok_or((
                    error_code::CURSOR_NOT_FOUND,
                    format!("cursor {cursor_id} not found"),
                ))?;
                let batch = cursor.take_batch(batch_size);
                let rows_json: Vec<Value> = batch.iter().map(record_to_json_object).collect();
                (rows_json, cursor.is_exhausted(), cursor.remaining())
            };

            if done {
                let _ = session.drop_cursor(cursor_id);
            }

            Ok(json_obj([
                ("cursor_id", Value::Number(cursor_id as f64)),
                ("rows", Value::Array(rows)),
                ("done", Value::Bool(done)),
                ("remaining", Value::Number(remaining as f64)),
            ]))
        }

        "query.close" => {
            let cursor_id = req_u64(params, "cursor_id", "missing 'cursor_id' number")?;
            if session.drop_cursor(cursor_id).is_none() {
                return Err((
                    error_code::CURSOR_NOT_FOUND,
                    format!("cursor {cursor_id} not found"),
                ));
            }
            Ok(json_obj([
                ("cursor_id", Value::Number(cursor_id as f64)),
                ("closed", Value::Bool(true)),
            ]))
        }

        "tx.rollback" => {
            let tx = session.take_tx().ok_or((
                error_code::NO_TX_OPEN,
                "no transaction is open in this session".to_string(),
            ))?;
            Ok(json_obj([
                ("tx_id", Value::Number(tx.tx_id as f64)),
                ("ops_discarded", Value::Number(tx.write_set.len() as f64)),
            ]))
        }

        "checkpoint" => {
            runtime
                .checkpoint()
                .map_err(|error| (error_code::INTERNAL_ERROR, error.to_string()))?;
            Ok(Value::Null)
        }

        "version" => Ok(version_payload()),

        "health" => Ok(json_obj([
            ("ok", Value::Bool(true)),
            (
                "version",
                Value::String(env!("CARGO_PKG_VERSION").to_string()),
            ),
        ])),

        "query" => {
            let sql = req_str(params, "sql")?;

            // Optional positional `$N` bind parameters (#353 tracer slice).
            let bind_values: Vec<ParamValue> = params
                .get("params")
                .map(|v| {
                    v.as_array()
                        .ok_or((
                            error_code::INVALID_PARAMS,
                            "'params' must be an array".to_string(),
                        ))
                        .and_then(|arr| {
                            arr.iter()
                                .map(ParamValue::decode_json)
                                .collect::<Result<Vec<_>, _>>()
                                .map_err(|message| (error_code::INVALID_PARAMS, message))
                        })
                })
                .transpose()?
                .unwrap_or_default();

            let qr = QueryRequestExecutor::new(runtime, &session.prepared)
                .execute(QueryRequest::sql(sql, bind_values))
                .map_err(map_query_error)?;
            if params.get("result_format").and_then(Value::as_str) == Some("table") {
                return Ok(crate::presentation::query_result::tagged_table(&qr));
            }
            Ok(query_result_to_json(&qr))
        }

        "sync.row.v1" => sync::reconcile(runtime, session, params),

        "prepare" => {
            let sql = req_str(params, "sql")?;
            let prepared = session
                .prepared
                .prepare_auto_parameterized(runtime, sql)
                .map_err(|error| (error_code::QUERY_ERROR, error.to_string()))?;
            Ok(json_obj([
                ("prepared_id", Value::Number(prepared.id.into_raw() as f64)),
                (
                    "parameter_count",
                    Value::Number(prepared.parameter_count as f64),
                ),
            ]))
        }

        "execute_prepared" => {
            let id = req_u64(params, "prepared_id", "missing 'prepared_id'")?;
            let binds: Vec<ParamValue> = params
                .get("binds")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .map(ParamValue::decode_json)
                        .collect::<Result<Vec<_>, _>>()
                })
                .transpose()
                .map_err(|message| (error_code::INVALID_PARAMS, message))?
                .unwrap_or_default();

            let qr = QueryRequestExecutor::new(runtime, &session.prepared)
                .execute(QueryRequest::prepared(PreparedId::from_raw(id), binds))
                .map_err(map_query_error)?;
            Ok(query_result_to_json(&qr))
        }

        "insert" => {
            let collection = req_str(params, "collection")?;
            let payload = params.get("payload").ok_or((
                error_code::INVALID_PARAMS,
                "missing 'payload' object".to_string(),
            ))?;
            let payload_obj = payload.as_object().ok_or((
                error_code::INVALID_PARAMS,
                "'payload' must be a JSON object".to_string(),
            ))?;
            if let Some(tx) = session.current_tx_mut() {
                ensure_sql_collection(collection).map_err(|m| (error_code::INVALID_PARAMS, m))?;
                tx.write_set.push(PendingSql::Insert(build_insert_sql(
                    collection,
                    payload_obj.iter(),
                )));
                return Ok(pending_tx_response(tx.tx_id));
            }

            let output = runtime
                .create_row(flat_payload_to_row_input(collection, payload_obj))
                .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;
            Ok(json_obj([
                ("affected", Value::Number(1.0)),
                ("id", Value::String(output.id.raw().to_string())),
            ]))
        }

        "bulk_insert" => {
            let collection = req_str(params, "collection")?;
            let payloads = params.get("payloads").and_then(Value::as_array).ok_or((
                error_code::INVALID_PARAMS,
                "missing 'payloads' array".to_string(),
            ))?;

            let mut objects = Vec::with_capacity(payloads.len());
            for entry in payloads {
                objects.push(entry.as_object().ok_or((
                    error_code::INVALID_PARAMS,
                    "each payload must be a JSON object".to_string(),
                ))?);
            }

            if let Some(tx) = session.current_tx_mut() {
                for obj in &objects {
                    tx.write_set
                        .push(PendingSql::Insert(build_insert_sql(collection, obj.iter())));
                }
                return Ok(json_obj([
                    ("affected", Value::Number(0.0)),
                    ("buffered", Value::Number(objects.len() as f64)),
                    ("pending", Value::Bool(true)),
                    ("tx_id", Value::Number(tx.tx_id as f64)),
                ]));
            }

            if should_bulk_insert_graph(runtime, collection, &objects) {
                return bulk_insert_graph(runtime, collection, &objects)
                    .map_err(|e| (error_code::QUERY_ERROR, e.to_string()));
            }

            let mut total_affected: u64 = 0;
            let mut ids = Vec::with_capacity(objects.len());
            for chunk in objects.chunks(STDIO_BULK_INSERT_CHUNK_ROWS) {
                let rows = chunk
                    .iter()
                    .map(|obj| flat_payload_to_row_input(collection, obj))
                    .collect();
                let outputs = runtime
                    .create_rows_batch(CreateRowsBatchInput {
                        collection: collection.to_string(),
                        rows,
                        suppress_events: false,
                    })
                    .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;
                total_affected += outputs.len() as u64;
                ids.extend(
                    outputs
                        .into_iter()
                        .map(|output| Value::String(output.id.raw().to_string())),
                );
            }
            Ok(json_obj([
                ("affected", Value::Number(total_affected as f64)),
                ("ids", Value::Array(ids)),
            ]))
        }

        "get" => {
            let collection = req_str(params, "collection")?;
            let id = req_str(params, "id")?;
            ensure_sql_collection(collection).map_err(|m| (error_code::INVALID_PARAMS, m))?;
            let Some(rid) = rid_from_str(id) else {
                return Ok(json_obj([("entity", Value::Null)]));
            };
            let sql = format!("SELECT * FROM {collection} WHERE rid = {rid} LIMIT 1");
            let qr = runtime
                .execute_query(&sql)
                .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;
            let entity = qr
                .result
                .records
                .first()
                .map(record_to_json_object)
                .unwrap_or(Value::Null);
            Ok(json_obj([("entity", entity)]))
        }

        "delete" => {
            let collection = req_str(params, "collection")?;
            let id = req_str(params, "id")?;
            ensure_sql_collection(collection).map_err(|m| (error_code::INVALID_PARAMS, m))?;
            let Some(rid) = rid_from_str(id) else {
                return Ok(json_obj([("affected", Value::Number(0.0))]));
            };
            let sql = format!("DELETE FROM {collection} WHERE rid = {rid}");

            if let Some(tx) = session.current_tx_mut() {
                tx.write_set.push(PendingSql::Delete(sql));
                return Ok(pending_tx_response(tx.tx_id));
            }

            let qr = runtime
                .execute_query(&sql)
                .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;
            Ok(json_obj([(
                "affected",
                Value::Number(qr.affected_rows as f64),
            )]))
        }

        "close" => {
            let _ = session.take_tx();
            session.clear_cursors();
            let _ = runtime.checkpoint();
            Ok(Value::Null)
        }

        "auth.login"
        | "auth.whoami"
        | "auth.change_password"
        | "auth.create_api_key"
        | "auth.revoke_api_key" => {
            let _ = (session, params);
            Err((
                error_code::INVALID_REQUEST,
                format!(
                    "{method}: auth methods are only available on grpc:// connections; \
                     embedded modes (memory://, file://) inherit caller privileges"
                ),
            ))
        }

        other => Err((
            error_code::INVALID_REQUEST,
            format!("unknown method: {other}"),
        )),
    }
}

// ---------------------------------------------------------------------------
// Response builders
// ---------------------------------------------------------------------------

fn success_response(id: &Value, result: &Value, is_close: bool) -> String {
    let mut envelope = json::Map::from([
        ("jsonrpc".to_string(), Value::String("2.0".to_string())),
        ("id".to_string(), id.clone()),
        ("result".to_string(), result.clone()),
    ]);
    if is_close {
        envelope.insert("__close__".to_string(), Value::Bool(true));
    }
    Value::Object(envelope).to_string_compact()
}

fn error_response(id: &Value, code: &str, message: &str) -> String {
    let err = json_obj([
        ("code", Value::String(code.to_string())),
        ("message", Value::String(message.to_string())),
        ("data", Value::Null),
    ]);
    json_obj([
        ("jsonrpc", Value::String("2.0".to_string())),
        ("id", id.clone()),
        ("error", err),
    ])
    .to_string_compact()
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Envelope returned by `insert` and `delete` when the call was buffered
/// into an open transaction instead of being auto-committed.
fn pending_tx_response(tx_id: u64) -> Value {
    json_obj([
        ("affected", Value::Number(0.0)),
        ("pending", Value::Bool(true)),
        ("tx_id", Value::Number(tx_id as f64)),
    ])
}

/// Reject a client-supplied collection name that cannot be spliced into
/// generated SQL as a bare identifier (same rule as the HTTP insert
/// path, issue #763). Values go through `value_to_sql_literal`; the
/// table name has no literal form, so it must be validated instead.
pub(crate) fn ensure_sql_collection(collection: &str) -> Result<(), String> {
    if reddb_wire::redwire::stream::is_safe_sql_identifier(collection) {
        Ok(())
    } else {
        Err(format!(
            "invalid collection name '{collection}': expected [A-Za-z_][A-Za-z0-9_]*"
        ))
    }
}

/// Parse a client-supplied entity id for a `WHERE rid = …` predicate.
/// Rids are unsigned integers, so any other text names no row: callers
/// answer "not found" / 0 affected without splicing it into SQL.
pub(crate) fn rid_from_str(id: &str) -> Option<u64> {
    id.parse::<u64>().ok()
}

pub(crate) fn build_insert_sql<'a, I>(collection: &str, fields: I) -> String
where
    I: Iterator<Item = (&'a String, &'a Value)>,
{
    let mut cols = Vec::new();
    let mut vals = Vec::new();
    for (k, v) in fields {
        cols.push(k.clone());
        vals.push(value_to_sql_literal(v));
    }
    format!(
        "INSERT INTO {collection} ({}) VALUES ({})",
        cols.join(", "),
        vals.join(", "),
    )
}

fn flat_payload_to_row_input(
    collection: &str,
    payload: &json::Map<String, Value>,
) -> CreateRowInput {
    CreateRowInput {
        collection: collection.to_string(),
        fields: payload
            .iter()
            .map(|(key, value)| {
                (
                    key.clone(),
                    SchemaValue::from(ParamValue::decode_json_lossy(value)),
                )
            })
            .collect(),
        metadata: Vec::new(),
        node_links: Vec::new(),
        vector_links: Vec::new(),
    }
}

#[cfg(test)]
fn bulk_insert_chunk_count(row_count: usize) -> usize {
    if row_count == 0 {
        0
    } else {
        ((row_count - 1) / STDIO_BULK_INSERT_CHUNK_ROWS) + 1
    }
}

pub(crate) fn should_bulk_insert_graph(
    runtime: &RedDBRuntime,
    collection: &str,
    payloads: &[&json::Map<String, Value>],
) -> bool {
    let graph_shaped = payloads
        .iter()
        .all(|payload| payload.get("label").and_then(Value::as_str).is_some());
    if !graph_shaped {
        return false;
    }

    matches!(
        runtime
            .db()
            .catalog_model_snapshot()
            .collections
            .iter()
            .find(|descriptor| descriptor.name == collection)
            .map(|descriptor| descriptor.declared_model.unwrap_or(descriptor.model)),
        Some(crate::catalog::CollectionModel::Graph | crate::catalog::CollectionModel::Mixed)
    )
}

pub(crate) fn bulk_insert_graph(
    runtime: &RedDBRuntime,
    collection: &str,
    payloads: &[&json::Map<String, Value>],
) -> crate::RedDBResult<Value> {
    use crate::application::entity_payload::{parse_create_edge_input, parse_create_node_input};
    use crate::application::ports::RuntimeEntityPort;

    let mut ids = Vec::with_capacity(payloads.len());
    for payload in payloads {
        let input_payload = normalize_flat_graph_payload(payload);
        let id = if payload.contains_key("from") || payload.contains_key("to") {
            runtime
                .create_edge(parse_create_edge_input(
                    collection.to_string(),
                    &input_payload,
                )?)?
                .id
        } else {
            runtime
                .create_node(parse_create_node_input(
                    collection.to_string(),
                    &input_payload,
                )?)?
                .id
        };
        ids.push(Value::Number(id.raw() as f64));
    }

    Ok(json_obj([
        ("affected", Value::Number(ids.len() as f64)),
        ("ids", Value::Array(ids)),
    ]))
}

fn normalize_flat_graph_payload(payload: &json::Map<String, Value>) -> Value {
    if payload.contains_key("properties") || payload.contains_key("fields") {
        return Value::Object(payload.clone());
    }

    let is_edge = payload.contains_key("from") || payload.contains_key("to");
    let mut normalized = payload.clone();
    let mut properties = json::Map::new();
    for (key, value) in payload {
        let reserved = if is_edge {
            matches!(
                key.as_str(),
                "label"
                    | "from"
                    | "to"
                    | "weight"
                    | "metadata"
                    | "properties"
                    | "fields"
                    | "_ttl_ms"
                    | "_expires_at"
            )
        } else {
            matches!(
                key.as_str(),
                "label"
                    | "node_type"
                    | "metadata"
                    | "links"
                    | "embeddings"
                    | "properties"
                    | "fields"
                    | "_ttl_ms"
                    | "_expires_at"
            )
        };
        if !reserved {
            properties.insert(key.clone(), value.clone());
        }
    }
    if !properties.is_empty() {
        normalized.insert("properties".to_string(), Value::Object(properties));
    }
    Value::Object(normalized)
}

pub(crate) fn value_to_sql_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Integer(n) => n.to_string(),
        Value::Number(n) => {
            if n.fract() == 0.0 {
                format!("{}", *n as i64)
            } else {
                n.to_string()
            }
        }
        Value::String(s) => format!("'{}'", s.replace('\'', "''")),
        other => format!("'{}'", other.to_string_compact().replace('\'', "''")),
    }
}

/// The stdio JSON-RPC result envelope. Presentation owns the tagged
/// lossless encoding every driver decodes; this is only the entry point.
pub(crate) fn query_result_to_json(qr: &RuntimeQueryResult) -> Value {
    crate::presentation::query_result::tagged_summary(qr)
}

pub(crate) fn insert_result_to_json(qr: &RuntimeQueryResult) -> Value {
    let mut envelope = json::Map::new();
    envelope.insert(
        "affected".to_string(),
        Value::Number(qr.affected_rows as f64),
    );
    // A plain INSERT result has no records; callers that want the
    // assigned id append `RETURNING rid`, which lands it as the `rid`
    // column of the first row.
    if let Some(first) = qr.result.records.first() {
        if let Some(id_val) = first
            .iter_fields()
            .find(|(k, _)| {
                let s: &str = k;
                s == "rid"
            })
            .map(|(_, v)| schema_value_to_json(v))
        {
            envelope.insert("id".to_string(), id_val);
        }
    }
    Value::Object(envelope)
}

fn record_to_json_object(record: &UnifiedRecord) -> Value {
    crate::presentation::query_result::tagged_record(record)
}

fn schema_value_to_json(v: &SchemaValue) -> Value {
    crate::presentation::query_result::tagged_value(v)
}

// ---------------------------------------------------------------------------
// Remote dispatch (grpc://)
// ---------------------------------------------------------------------------

/// Dispatch a parsed JSON-RPC call over gRPC. Mirrors `dispatch_method`
/// but every operation goes through the tonic client. The server's
/// own `RedDBRuntime` does the actual work — we are just a wire
/// adapter between the JSON-RPC framing the drivers speak and the
/// gRPC protobuf framing the server speaks.
#[cfg(not(target_family = "wasm"))]
fn dispatch_method_remote(
    client: &AsyncMutex<RedDBClient>,
    tokio_rt: &tokio::runtime::Runtime,
    method: &str,
    params: &Value,
) -> Result<Value, (&'static str, String)> {
    match method {
        "version" => Ok(version_payload()),

        "health" => {
            let status = tokio_rt
                .block_on(async { client.lock().await.health_status().await })
                .map_err(|e| (error_code::INTERNAL_ERROR, e.to_string()))?;
            Ok(json_obj([
                ("ok", Value::Bool(status.healthy)),
                ("state", Value::String(status.state)),
                (
                    "checked_at_unix_ms",
                    Value::Number(status.checked_at_unix_ms as f64),
                ),
                (
                    "version",
                    Value::String(env!("CARGO_PKG_VERSION").to_string()),
                ),
            ]))
        }

        "query" => {
            let sql = req_str(params, "sql")?;
            let json_str = tokio_rt
                .block_on(async { client.lock().await.query(sql).await })
                .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;
            json::from_str::<Value>(&json_str)
                .map_err(|e| (error_code::INTERNAL_ERROR, format!("bad server JSON: {e}")))
        }

        "insert" => {
            let collection = req_str(params, "collection")?;
            let payload = params.get("payload").ok_or((
                error_code::INVALID_PARAMS,
                "missing 'payload' object".to_string(),
            ))?;
            if payload.as_object().is_none() {
                return Err((
                    error_code::INVALID_PARAMS,
                    "'payload' must be a JSON object".to_string(),
                ));
            }
            let payload_json = payload.to_string_compact();
            let reply = tokio_rt
                .block_on(async {
                    client
                        .lock()
                        .await
                        .create_row_entity(collection, &payload_json)
                        .await
                })
                .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;
            Ok(json_obj([
                ("affected", Value::Number(1.0)),
                ("id", Value::String(reply.id.to_string())),
            ]))
        }

        "bulk_insert" => {
            let collection = req_str(params, "collection")?;
            let payloads = params.get("payloads").and_then(Value::as_array).ok_or((
                error_code::INVALID_PARAMS,
                "missing 'payloads' array".to_string(),
            ))?;
            let mut encoded = Vec::with_capacity(payloads.len());
            for entry in payloads {
                if entry.as_object().is_none() {
                    return Err((
                        error_code::INVALID_PARAMS,
                        "each payload must be a JSON object".to_string(),
                    ));
                }
                encoded.push(entry.to_string_compact());
            }
            let status = tokio_rt
                .block_on(async {
                    client
                        .lock()
                        .await
                        .bulk_create_rows(collection, encoded)
                        .await
                })
                .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;
            Ok(json_obj([
                ("affected", Value::Number(status.count as f64)),
                (
                    "ids",
                    Value::Array(
                        status
                            .items
                            .into_iter()
                            .map(|item| Value::Number(item.id as f64))
                            .collect(),
                    ),
                ),
            ]))
        }

        "get" => {
            let collection = req_str(params, "collection")?;
            let id = req_str(params, "id")?;
            ensure_sql_collection(collection).map_err(|m| (error_code::INVALID_PARAMS, m))?;
            let Some(rid) = rid_from_str(id) else {
                return Ok(json_obj([("entity", Value::Null)]));
            };
            let sql = format!("SELECT * FROM {collection} WHERE rid = {rid} LIMIT 1");
            let json_str = tokio_rt
                .block_on(async { client.lock().await.query(&sql).await })
                .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;
            let parsed = json::from_str::<Value>(&json_str)
                .map_err(|e| (error_code::INTERNAL_ERROR, format!("bad server JSON: {e}")))?;
            let entity = parsed
                .get("rows")
                .and_then(Value::as_array)
                .and_then(|rows| rows.first().cloned())
                .unwrap_or(Value::Null);
            Ok(json_obj([("entity", entity)]))
        }

        "delete" => {
            let collection = req_str(params, "collection")?;
            let id = req_str(params, "id")?.parse::<u64>().map_err(|_| {
                (
                    error_code::INVALID_PARAMS,
                    "id must be a numeric string".to_string(),
                )
            })?;
            let _reply = tokio_rt
                .block_on(async { client.lock().await.delete_entity(collection, id).await })
                .map_err(|e| (error_code::QUERY_ERROR, e.to_string()))?;
            Ok(json_obj([("affected", Value::Number(1.0))]))
        }

        "close" => Ok(Value::Null),

        other => Err((
            error_code::INVALID_REQUEST,
            format!("unknown method: {other}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::json;
    use crate::presentation::query_result::single_key_object;
    use crate::storage::query::unified::UnifiedResult;
    use proptest::prelude::*;

    fn make_runtime() -> RedDBRuntime {
        RedDBRuntime::in_memory().expect("in-memory runtime")
    }

    fn create_graph_collection(rt: &RedDBRuntime, name: &str) {
        let db = rt.db();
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
            declared_model: crate::catalog::CollectionModel::Graph,
            schema_mode: crate::catalog::SchemaMode::Dynamic,
            origin: crate::physical::ContractOrigin::Explicit,
            version: 1,
            created_at_unix_ms: now,
            updated_at_unix_ms: now,
            default_ttl_ms: None,
            vector_dimension: None,
            vector_metric: None,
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

    fn handle(rt: &RedDBRuntime, line: &str) -> String {
        let mut session = Session::new();
        handle_line(&Backend::Local(rt), &mut session, line)
    }

    fn rpc(id: u64, method: &str, params: Value) -> String {
        json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}).to_string_compact()
    }

    fn query_request(id: u64, sql: &str) -> String {
        rpc(id, "query", json!({"sql": sql}))
    }

    fn query_request_with_params(id: u64, sql: &str, binds: Vec<Value>) -> String {
        rpc(
            id,
            "query",
            json!({"sql": sql, "params": Value::Array(binds)}),
        )
    }

    fn run_sql(rt: &RedDBRuntime, sql: &str) -> String {
        handle(rt, &query_request(1, sql))
    }

    fn with_session<F: FnOnce(&dyn Fn(&str) -> String, &RedDBRuntime)>(rt: &RedDBRuntime, f: F) {
        let session = std::cell::RefCell::new(Session::new());
        let call = |line: &str| handle_line(&Backend::Local(rt), &mut session.borrow_mut(), line);
        f(&call, rt);
    }

    fn result_rows(response: &str) -> Vec<Value> {
        json::from_str::<Value>(response)
            .expect("json response")
            .get("result")
            .and_then(|r| r.get("rows"))
            .and_then(Value::as_array)
            .map(|rows| rows.to_vec())
            .unwrap_or_default()
    }

    fn result_name_kind(response: &str) -> Vec<(String, String)> {
        result_rows(response)
            .into_iter()
            .map(|row| {
                let obj = row.as_object().expect("row object");
                (
                    obj.get("name")
                        .and_then(Value::as_str)
                        .expect("row name")
                        .to_string(),
                    obj.get("kind")
                        .and_then(Value::as_str)
                        .expect("row kind")
                        .to_string(),
                )
            })
            .collect()
    }

    fn fake_query_result(
        query: &str,
        statement: &'static str,
        engine: &'static str,
        result: UnifiedResult,
    ) -> RuntimeQueryResult {
        RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement,
            engine,
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }
    }

    fn json_scalar_param() -> impl Strategy<Value = Value> {
        prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::Bool),
            (-1000_i64..1000_i64).prop_map(|n| Value::Number(n as f64)),
            "[a-z']{0,8}".prop_map(Value::String),
        ]
    }

    fn sql_literal_for_json(value: &Value) -> String {
        match value {
            Value::Null => "NULL".to_string(),
            Value::Bool(true) => "TRUE".to_string(),
            Value::Bool(false) => "FALSE".to_string(),
            Value::Number(n) => format!("{n:.0}"),
            Value::String(s) => format!("'{}'", s.replace('\'', "''")),
            _ => panic!("unsupported scalar param: {value:?}"),
        }
    }

    #[test]
    fn embedded_cache_uses_native_namespaces_and_policy() {
        let rt = make_runtime();
        let call = |method: &str, params: Value| {
            json::from_str::<Value>(&handle(&rt, &rpc(1, method, params))).expect("RPC JSON")
        };
        let key = || json!({"namespace": "fare", "key": "GIG-LHR"});
        let put = || {
            json!({
                "namespace": "fare",
                "key": "GIG-LHR",
                "value": "AP8=",
                "tags": vec!["route"],
                "policy": json!({"ttl_ms": 30000})
            })
        };
        assert_eq!(
            call("cache.put", put())["result"]["ok"].as_bool(),
            Some(true)
        );
        assert_eq!(
            call("cache.get", key())["result"]["value"].as_str(),
            Some("AP8=")
        );
        assert_eq!(
            call("cache.exists", key())["result"]["status"].as_str(),
            Some("present")
        );
        assert!(rt.result_blob_cache().get("fare", "GIG-LHR").is_none());
        let invalid = json!({"namespace": "fare", "key": "GIG-LHR", "value": "", "ttl_ms": 100, "policy": json!({"ttl_ms": 200})});
        assert_eq!(
            call("cache.put", invalid)["error"]["code"].as_str(),
            Some("INVALID_PARAMS")
        );
        assert_eq!(
            call(
                "cache.invalidate_tags",
                json!({"namespace": "fare", "tags": vec!["route"]})
            )["result"]["removed"]
                .as_u64(),
            Some(1)
        );
        assert_eq!(call("cache.get", key())["result"]["value"], Value::Null);
        assert_eq!(
            call("cache.put", put())["result"]["ok"].as_bool(),
            Some(true)
        );
        assert_eq!(
            call(
                "cache.invalidate_prefix",
                json!({"namespace": "fare", "prefix": "GIG"})
            )["result"]["removed"]
                .as_u64(),
            Some(1)
        );
        assert_eq!(
            call("cache.put", put())["result"]["ok"].as_bool(),
            Some(true)
        );
        assert_eq!(
            call("cache.flush_namespace", key())["result"]["ok"].as_bool(),
            Some(true)
        );
        assert_eq!(
            call("cache.exists", key())["result"]["status"].as_str(),
            Some("absent")
        );
    }

    #[test]
    fn version_method_returns_version_and_protocol() {
        let resp = handle(&make_runtime(), &rpc(1, "version", json!({})));
        assert!(
            resp.contains("\"id\":1")
                && resp.contains("\"protocol\":\"1.0\"")
                && resp.contains("\"version\"")
        );
    }

    #[test]
    fn health_method_returns_ok_true() {
        let resp = handle(
            &make_runtime(),
            r#"{"jsonrpc":"2.0","id":"abc","method":"health","params":{}}"#,
        );
        assert!(resp.contains("\"ok\":true") && resp.contains("\"id\":\"abc\""));
    }

    #[test]
    fn parse_error_for_invalid_json() {
        let resp = handle(&make_runtime(), "not json {");
        assert!(resp.contains("\"code\":\"PARSE_ERROR\"") && resp.contains("\"id\":null"));
    }

    #[test]
    fn invalid_request_when_method_missing() {
        let resp = handle(&make_runtime(), r#"{"jsonrpc":"2.0","id":1,"params":{}}"#);
        assert!(resp.contains("\"code\":\"INVALID_REQUEST\""));
    }

    #[test]
    fn unknown_method_is_invalid_request() {
        let resp = handle(&make_runtime(), &rpc(1, "frobnicate", json!({})));
        assert!(resp.contains("\"code\":\"INVALID_REQUEST\"") && resp.contains("frobnicate"));
    }

    #[test]
    fn invalid_params_when_query_sql_missing() {
        let resp = handle(&make_runtime(), &rpc(1, "query", json!({})));
        assert!(resp.contains("\"code\":\"INVALID_PARAMS\""));
    }

    #[test]
    fn query_params_reject_superseded_exact_number_envelope() {
        let resp = handle(
            &make_runtime(),
            r#"{"jsonrpc":"2.0","id":1,"method":"query","params":{"sql":"SELECT $1","params":[{"$number":"1"}]}}"#,
        );
        assert!(resp.contains("\"code\":\"INVALID_PARAMS\""), "got: {resp}");
        assert!(
            resp.contains("superseded exact-number envelope"),
            "got: {resp}"
        );
    }

    #[test]
    fn embedded_session_serves_the_stdio_protocol_without_a_process() {
        let rt = std::sync::Arc::new(make_runtime());
        let mut a = EmbeddedRpcSession::new(rt.clone());
        let mut b = EmbeddedRpcSession::new(rt);
        let (resp, closed) = a.handle(&rpc(1, "version", json!({})));
        assert!(resp.contains("\"result\"") && !closed, "got: {resp}");
        let (resp, _) = a.handle(&query_request(
            2,
            "CREATE TABLE emb (id INTEGER, name TEXT)",
        ));
        assert!(resp.contains("\"result\""), "got: {resp}");
        let (resp, _) = a.handle(&query_request(
            3,
            "INSERT INTO emb (id, name) VALUES (1, 'x')",
        ));
        assert!(resp.contains("\"result\""), "got: {resp}");
        let (resp, _) = b.handle(&query_request(4, "SELECT id, name FROM emb"));
        assert!(resp.contains("\"x\""), "got: {resp}");
        let (resp, closed) = a.handle(&rpc(5, "close", json!({})));
        assert!(closed, "got: {resp}");
    }

    #[test]
    fn embedded_session_transactions_are_scoped_to_the_session() {
        let rt = std::sync::Arc::new(make_runtime());
        let mut a = EmbeddedRpcSession::new(rt.clone());
        let mut b = EmbeddedRpcSession::new(rt);
        let _ = a.handle(&query_request(1, "CREATE TABLE emb_tx (id INTEGER)"));
        let (begin, _) = a.handle(&rpc(2, "tx.begin", json!({})));
        assert!(begin.contains("\"result\""), "got: {begin}");
        let (begin_b, _) = b.handle(&rpc(3, "tx.begin", json!({})));
        assert!(begin_b.contains("\"result\""), "got: {begin_b}");
        let (again, _) = a.handle(&rpc(4, "tx.begin", json!({})));
        assert!(again.contains("TX_ALREADY_OPEN"), "got: {again}");
    }

    #[test]
    fn close_method_marks_response_for_shutdown() {
        let resp = handle(&make_runtime(), &rpc(1, "close", json!({})));
        assert!(resp.contains("\"__close__\":true"));
    }

    #[test]
    fn query_with_int_text_params_round_trips() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE p (id INTEGER, name TEXT)");
        let _ = run_sql(&rt, "INSERT INTO p (id, name) VALUES (1, 'Alice')");
        let _ = run_sql(&rt, "INSERT INTO p (id, name) VALUES (2, 'Bob')");
        let resp = handle(
            &rt,
            &query_request_with_params(
                4,
                "SELECT * FROM p WHERE id = $1 AND name = $2",
                vec![json!(1), json!("Alice")],
            ),
        );
        assert!(
            resp.contains("\"Alice\"") && !resp.contains("\"Bob\""),
            "got: {resp}"
        );
    }

    #[test]
    fn query_with_question_params_covers_select_insert_update_delete() {
        let rt = make_runtime();
        let create = run_sql(&rt, "CREATE TABLE qp (id INTEGER, name TEXT)");
        assert!(!create.contains("\"error\""), "got: {create}");
        let inserted = handle(
            &rt,
            &query_request_with_params(
                2,
                "INSERT INTO qp (id, name) VALUES (?, ?)",
                vec![json!(1), json!("O'Reilly")],
            ),
        );
        assert!(inserted.contains("\"affected\":1"), "got: {inserted}");
        let selected = handle(
            &rt,
            &query_request_with_params(3, "SELECT name FROM qp WHERE id = ?", vec![json!(1)]),
        );
        let rows = result_rows(&selected);
        assert_eq!(rows.len(), 1, "got: {selected}");
        assert_eq!(
            rows[0].get("name").and_then(Value::as_str),
            Some("O'Reilly")
        );
        let selected_numbered = handle(
            &rt,
            &query_request_with_params(
                4,
                "SELECT name FROM qp WHERE name = ?1 AND id = ?2",
                vec![json!("O'Reilly"), json!(1)],
            ),
        );
        assert_eq!(
            result_rows(&selected_numbered).len(),
            1,
            "got: {selected_numbered}"
        );
        let updated = handle(
            &rt,
            &query_request_with_params(
                5,
                "UPDATE qp SET name = ? WHERE id = ?",
                vec![json!("Alice"), json!(1)],
            ),
        );
        assert!(updated.contains("\"affected\":1"), "got: {updated}");
        let deleted = handle(
            &rt,
            &query_request_with_params(6, "DELETE FROM qp WHERE name = ?", vec![json!("Alice")]),
        );
        assert!(deleted.contains("\"affected\":1"), "got: {deleted}");
        let remaining = handle(&rt, &query_request(7, "SELECT * FROM qp"));
        assert!(result_rows(&remaining).is_empty(), "got: {remaining}");
    }

    #[test]
    fn query_with_params_insert_and_search_round_trip() {
        let rt = make_runtime();
        let insert = handle(
            &rt,
            r#"{"jsonrpc":"2.0","id":1,"method":"query","params":{"sql":"INSERT INTO bun_embeddings VECTOR (dense, content) VALUES ($1, $2)","params":[[1.0,0.0],"bun vector"]}}"#,
        );
        assert!(insert.contains("\"affected\":1"), "got: {insert}");
        let search = handle(
            &rt,
            r#"{"jsonrpc":"2.0","id":2,"method":"query","params":{"sql":"SEARCH SIMILAR $1 COLLECTION bun_embeddings LIMIT 1","params":[[1.0,0.0]]}}"#,
        );
        assert!(
            search.contains("\"rows\"")
                && search.contains("\"score\":1")
                && !search.contains("\"error\""),
            "got: {search}"
        );
    }

    #[test]
    fn query_with_question_vector_param_round_trips() {
        let rt = make_runtime();
        let insert = handle(
            &rt,
            &query_request_with_params(
                1,
                "INSERT INTO question_embeddings VECTOR (dense, content) VALUES (?, ?)",
                vec![json!([1.0, 0.0]), json!("question vector")],
            ),
        );
        assert!(insert.contains("\"affected\":1"), "got: {insert}");
        let search = handle(
            &rt,
            &query_request_with_params(
                2,
                "SEARCH SIMILAR ? COLLECTION question_embeddings LIMIT 1",
                vec![json!([1.0, 0.0])],
            ),
        );
        assert!(
            search.contains("\"rows\"")
                && search.contains("\"score\":1")
                && !search.contains("\"error\""),
            "got: {search}"
        );
    }

    #[test]
    fn query_with_typed_json_rpc_params_round_trips() {
        let rt = make_runtime();
        let create = run_sql(&rt, "CREATE TABLE value_params (ok BOOLEAN, score FLOAT, payload BLOB, body JSON, seen_at TIMESTAMP, ident UUID)");
        assert!(!create.contains("\"error\""), "got: {create}");
        let insert = handle(
            &rt,
            r#"{"jsonrpc":"2.0","id":2,"method":"query","params":{"sql":"INSERT INTO value_params (ok, score, payload, body, seen_at, ident) VALUES ($1, $2, $3, $4, $5, $6)","params":[true,{"$float":"NaN"},{"$bytes":"3q2+7w=="},{"z":[1,{"a":true}],"a":null},{"$ts":"1700000000123456789"},{"$uuid":"00112233-4455-6677-8899-aabbccddeeff"}]}}"#,
        );
        assert!(insert.contains("\"affected\":1"), "got: {insert}");
        let selected = run_sql(&rt, "SELECT * FROM value_params");
        for needle in [
            "\"ok\":true",
            "\"$float\":\"NaN\"",
            "\"$bytes\":\"3q2+7w==\"",
            "\"body\":{\"a\":null,\"z\":[1,{\"a\":true}]}",
            "\"$ts\":\"1700000000123456789\"",
            "\"$uuid\":\"00112233-4455-6677-8899-aabbccddeeff\"",
        ] {
            assert!(selected.contains(needle), "missing {needle} in: {selected}");
        }
    }

    #[test]
    fn select_timeseries_tags_decodes_json_payload() {
        let rt = make_runtime();
        assert!(!run_sql(&rt, "CREATE TIMESERIES ts1").contains("\"error\""));
        let insert = run_sql(
            &rt,
            r#"INSERT INTO ts1 (metric, value, tags, timestamp) VALUES ('cpu', 85, '{"host":"a"}', 1000)"#,
        );
        assert!(insert.contains("\"affected\":1"), "got: {insert}");
        let selected = run_sql(&rt, "SELECT tags FROM ts1");
        assert!(!selected.contains("<json"), "got: {selected}");
        assert_eq!(
            result_rows(&selected)[0].get("tags"),
            Some(&json!({"host": "a"}))
        );
    }

    #[test]
    fn select_table_json_column_round_trips_after_single_parse() {
        let rt = make_runtime();
        assert!(!run_sql(&rt, "CREATE TABLE docs (payload JSON)").contains("\"error\""));
        let original = r#"{"nested":{"items":[1,true,"x"],"object":{"k":"v"}}}"#;
        let insert = run_sql(
            &rt,
            &format!("INSERT INTO docs (payload) VALUES ({original})"),
        );
        assert!(insert.contains("\"affected\":1"), "got: {insert}");
        let selected = run_sql(&rt, "SELECT payload FROM docs");
        assert!(!selected.contains("<json"), "got: {selected}");
        let rows = result_rows(&selected);
        let payload = rows[0].get("payload").expect("payload field");
        let expected = json::from_str::<Value>(original).expect("expected json");
        assert_eq!(payload, &expected);
        assert_eq!(
            json::from_str::<Value>(&payload.to_string_compact()).expect("single parse"),
            expected
        );
    }

    #[test]
    fn select_json_corruption_falls_back_to_code_and_hex() {
        let mut result = UnifiedResult::with_columns(vec!["payload".into()]);
        let mut record = UnifiedRecord::new();
        record.set("payload", SchemaValue::Json(b"{not json".to_vec()));
        result.push(record);
        let json = query_result_to_json(&fake_query_result(
            "SELECT payload FROM docs",
            "select",
            "runtime-table",
            result,
        ));
        let payload = &json["rows"].as_array().unwrap()[0]["payload"];
        assert_eq!(
            payload.get("code").and_then(Value::as_str),
            Some("INVALID_JSON")
        );
        assert_eq!(
            payload.get("hex").and_then(Value::as_str),
            Some("7b6e6f74206a736f6e")
        );
    }

    #[test]
    fn query_result_json_preserves_exact_numbers() {
        let mut result =
            UnifiedResult::with_columns(vec!["big".into(), "unsigned".into(), "decimal".into()]);
        let mut record = UnifiedRecord::new();
        record.set("big", SchemaValue::Integer(9_007_199_254_740_993));
        record.set(
            "unsigned",
            SchemaValue::UnsignedInteger(i64::MAX as u64 + 1),
        );
        record.set(
            "decimal",
            SchemaValue::DecimalText("3.14159265358979323846".to_string()),
        );
        result.push(record);
        let json = query_result_to_json(&fake_query_result(
            "SELECT exact",
            "select",
            "runtime-table",
            result,
        ));
        let row = &json["rows"].as_array().unwrap()[0];
        assert_eq!(
            row.get("big"),
            Some(&single_key_object(
                "$int",
                Value::String("9007199254740993".to_string())
            ))
        );
        assert_eq!(
            row.get("unsigned"),
            Some(&single_key_object(
                "$uint",
                Value::String("9223372036854775808".to_string())
            ))
        );
        assert_eq!(
            row.get("decimal"),
            Some(&single_key_object(
                "$decimal",
                Value::String("3.14159265358979323846".to_string())
            ))
        );
    }

    #[test]
    fn query_with_params_arity_mismatch_rejected() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE pa (id INTEGER)");
        let resp = handle(
            &rt,
            &query_request_with_params(
                2,
                "SELECT * FROM pa WHERE id = $1",
                vec![json!(1), json!(2)],
            ),
        );
        assert!(resp.contains("\"INVALID_PARAMS\""), "got: {resp}");
    }

    #[test]
    fn query_with_question_params_arity_mismatch_rejected() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE qpa (id INTEGER)");
        let resp = handle(
            &rt,
            &query_request_with_params(
                2,
                "SELECT * FROM qpa WHERE id = ?",
                vec![json!(1), json!(2)],
            ),
        );
        assert!(
            resp.contains("\"INVALID_PARAMS\"") && resp.contains("SQL expects 1, got 2"),
            "got: {resp}"
        );
    }

    #[test]
    fn query_with_params_gap_rejected() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE pg (a INTEGER, b INTEGER)");
        let resp = handle(
            &rt,
            &query_request_with_params(
                2,
                "SELECT * FROM pg WHERE a = $1 AND b = $3",
                vec![json!(1), json!(2), json!(3)],
            ),
        );
        assert!(resp.contains("\"INVALID_PARAMS\""), "got: {resp}");
    }

    #[test]
    fn query_with_question_numbered_gap_rejected() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE qpg (id INTEGER)");
        let resp = handle(
            &rt,
            &query_request_with_params(
                2,
                "SELECT * FROM qpg WHERE id = ?2",
                vec![json!(1), json!(2)],
            ),
        );
        assert!(
            resp.contains("\"INVALID_PARAMS\"") && resp.contains("parameter $`1` is missing"),
            "got: {resp}"
        );
    }

    #[test]
    fn query_with_question_params_type_mismatch_names_slot() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE qpt (id INTEGER)");
        let resp = handle(
            &rt,
            &query_request_with_params(
                2,
                "INSERT INTO qpt (id) VALUES (?)",
                vec![json!("not-an-integer")],
            ),
        );
        assert!(
            resp.contains("\"QUERY_ERROR\"") && resp.contains("id") && resp.contains("integer"),
            "got: {resp}"
        );
    }

    #[test]
    fn query_select_one_returns_rows() {
        let resp = run_sql(&make_runtime(), "SELECT 1 AS one");
        assert!(resp.contains("\"result\"") && !resp.contains("\"error\""));
    }

    #[test]
    fn ask_query_result_uses_canonical_envelope() {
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
        record.set("answer", SchemaValue::text("Deploy failed [^1]."));
        record.set("provider", SchemaValue::text("openai"));
        record.set("model", SchemaValue::text("gpt-4o-mini"));
        record.set("prompt_tokens", SchemaValue::Integer(11));
        record.set("completion_tokens", SchemaValue::Integer(7));
        record.set("sources_flat", SchemaValue::Json(br#"[{"urn":"urn:reddb:row:deployments:1","kind":"row","collection":"deployments","id":"1"}]"#.to_vec()));
        record.set(
            "citations",
            SchemaValue::Json(br#"[{"marker":1,"urn":"urn:reddb:row:deployments:1"}]"#.to_vec()),
        );
        record.set(
            "validation",
            SchemaValue::Json(br#"{"ok":true,"warnings":[],"errors":[]}"#.to_vec()),
        );
        result.push(record);
        let json = query_result_to_json(&fake_query_result(
            "ASK 'why did deploy fail?'",
            "ask",
            "runtime-ai",
            result,
        ));
        assert_eq!(
            json.get("answer").and_then(Value::as_str),
            Some("Deploy failed [^1].")
        );
        assert_eq!(json.get("cache_hit").and_then(Value::as_bool), Some(false));
        assert_eq!(json.get("cost_usd").and_then(Value::as_f64), Some(0.0));
        assert_eq!(json.get("mode").and_then(Value::as_str), Some("strict"));
        assert_eq!(json.get("retry_count").and_then(Value::as_u64), Some(0));
        assert!(
            json.get("rows").is_none(),
            "ASK envelope must not be row-wrapped: {json}"
        );
        assert!(
            json.get("sources_flat")
                .and_then(Value::as_array)
                .is_some_and(
                    |s| s.len() == 1 && s[0].get("payload").and_then(Value::as_str).is_some()
                ),
            "sources_flat must be a parsed array: {json}"
        );
        assert!(
            json.get("citations")
                .and_then(Value::as_array)
                .is_some_and(|c| c.len() == 1),
            "citations must be a parsed array: {json}"
        );
        assert_eq!(
            json.get("validation")
                .and_then(|v| v.get("ok"))
                .and_then(Value::as_bool),
            Some(true)
        );
    }

    // -----------------------------------------------------------------
    // Transaction tests
    // -----------------------------------------------------------------

    #[test]
    fn tx_begin_returns_tx_id_and_isolation() {
        with_session(&make_runtime(), |call, _| {
            let resp = call(&rpc(1, "tx.begin", Value::Null));
            assert!(
                resp.contains("\"tx_id\":1")
                    && resp.contains("\"isolation\":\"read_committed_deferred\"")
                    && !resp.contains("\"error\"")
            );
        });
    }

    #[test]
    fn tx_begin_twice_returns_already_open() {
        with_session(&make_runtime(), |call, _| {
            let _ = call(&rpc(1, "tx.begin", Value::Null));
            assert!(call(&rpc(2, "tx.begin", Value::Null)).contains("\"code\":\"TX_ALREADY_OPEN\""));
        });
    }

    #[test]
    fn tx_commit_without_begin_returns_no_tx_open() {
        with_session(&make_runtime(), |call, _| {
            assert!(call(&rpc(1, "tx.commit", Value::Null)).contains("\"code\":\"NO_TX_OPEN\""));
        });
    }

    #[test]
    fn tx_rollback_without_begin_returns_no_tx_open() {
        with_session(&make_runtime(), |call, _| {
            assert!(call(&rpc(1, "tx.rollback", Value::Null)).contains("\"code\":\"NO_TX_OPEN\""));
        });
    }

    #[test]
    fn insert_inside_tx_returns_pending_envelope() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE users (name TEXT)");
        with_session(&rt, |call, _| {
            let _ = call(&rpc(1, "tx.begin", Value::Null));
            let resp = call(&rpc(
                2,
                "insert",
                json!({"collection": "users", "payload": json!({"name": "alice"})}),
            ));
            assert!(
                resp.contains("\"pending\":true")
                    && resp.contains("\"tx_id\":1")
                    && resp.contains("\"affected\":0")
            );
        });
    }

    #[test]
    fn begin_insert_rollback_does_not_persist() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE u (name TEXT)");
        with_session(&rt, |call, _| {
            let _ = call(&rpc(1, "tx.begin", Value::Null));
            let _ = call(&rpc(
                2,
                "insert",
                json!({"collection": "u", "payload": json!({"name": "ghost"})}),
            ));
            let rollback = call(&rpc(3, "tx.rollback", Value::Null));
            assert!(rollback.contains("\"ops_discarded\":1") && rollback.contains("\"tx_id\":1"));
        });
        assert!(!run_sql(&rt, "SELECT * FROM u").contains("\"ghost\""));
    }

    #[test]
    fn begin_insert_commit_persists() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE u2 (name TEXT)");
        with_session(&rt, |call, _| {
            let _ = call(&rpc(1, "tx.begin", Value::Null));
            let _ = call(&rpc(
                2,
                "insert",
                json!({"collection": "u2", "payload": json!({"name": "alice"})}),
            ));
            let _ = call(&rpc(
                3,
                "insert",
                json!({"collection": "u2", "payload": json!({"name": "bob"})}),
            ));
            let commit = call(&rpc(4, "tx.commit", Value::Null));
            assert!(commit.contains("\"ops_replayed\":2") && !commit.contains("\"error\""));
        });
        let resp = run_sql(&rt, "SELECT * FROM u2");
        assert!(resp.contains("\"alice\"") && resp.contains("\"bob\""));
    }

    #[test]
    fn bulk_insert_inside_tx_buffers_everything() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE u3 (name TEXT)");
        with_session(&rt, |call, _| {
            let _ = call(&rpc(1, "tx.begin", Value::Null));
            let resp = call(
                r#"{"jsonrpc":"2.0","id":2,"method":"bulk_insert","params":{"collection":"u3","payloads":[{"name":"a"},{"name":"b"},{"name":"c"}]}}"#,
            );
            assert!(
                resp.contains("\"buffered\":3")
                    && resp.contains("\"pending\":true")
                    && resp.contains("\"affected\":0")
            );
            assert!(call(&rpc(3, "tx.commit", Value::Null)).contains("\"ops_replayed\":3"));
        });
    }

    #[test]
    fn bulk_insert_chunks_at_internal_500_row_limit() {
        for (rows, expected) in [(0, 0), (1, 1), (500, 1), (501, 2), (1000, 2), (1001, 3)] {
            assert_eq!(bulk_insert_chunk_count(rows), expected);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 12, ..ProptestConfig::default() })]

        #[test]
        fn bulk_insert_matches_sequential_insert_state(
            names in proptest::collection::vec("[a-z]{1,8}", 1usize..20)
        ) {
            let rt = make_runtime();
            let payloads: Vec<String> = names.iter().map(|n| format!(r#"{{"name":"{n}","kind":"bulk"}}"#)).collect();
            let bulk = handle(&rt, &format!(r#"{{"jsonrpc":"2.0","id":1,"method":"bulk_insert","params":{{"collection":"bulk_prop","payloads":[{}]}}}}"#, payloads.join(",")));
            let bulk_result = json::from_str::<Value>(&bulk).expect("bulk json");
            let bulk_ids = bulk_result["result"]["ids"].as_array().expect("bulk ids");
            prop_assert_eq!(bulk_ids.len(), names.len());
            for (index, payload) in payloads.iter().enumerate() {
                let insert = handle(&rt, &format!(r#"{{"jsonrpc":"2.0","id":{},"method":"insert","params":{{"collection":"seq_prop","payload":{payload}}}}}"#, index + 10));
                let insert_result = json::from_str::<Value>(&insert).expect("insert json");
                prop_assert!(insert_result.get("result").and_then(|r| r.get("id")).is_some(), "insert response missing id: {insert}");
            }
            let bulk_rows = result_name_kind(&run_sql(&rt, "SELECT name, kind FROM bulk_prop ORDER BY rid"));
            let seq_rows = result_name_kind(&run_sql(&rt, "SELECT name, kind FROM seq_prop ORDER BY rid"));
            prop_assert_eq!(bulk_rows, seq_rows);
        }

        #[test]
        fn question_param_select_matches_inlined_literal(value in json_scalar_param()) {
            let rt = make_runtime();
            let bound = handle(&rt, &query_request_with_params(1, "SELECT ? AS v", vec![value.clone()]));
            let inlined = handle(&rt, &query_request(2, &format!("SELECT {} AS v", sql_literal_for_json(&value))));
            prop_assert_eq!(result_rows(&bound), result_rows(&inlined), "bound={}, inlined={}", bound, inlined);
        }
    }

    #[test]
    fn bulk_insert_graph_nodes_accepts_flat_rows_and_returns_ids() {
        let rt = make_runtime();
        create_graph_collection(&rt, "social");
        let resp = handle(
            &rt,
            r#"{"jsonrpc":"2.0","id":2,"method":"bulk_insert","params":{"collection":"social","payloads":[{"label":"User","name":"alice"},{"label":"User","name":"bob"}]}}"#,
        );
        let result = &json::from_str::<Value>(&resp).expect("json response")["result"];
        assert_eq!(result.get("affected").and_then(Value::as_u64), Some(2));
        assert_eq!(
            result
                .get("ids")
                .and_then(Value::as_array)
                .map(|ids| ids.len()),
            Some(2)
        );
        let query = run_sql(&rt, "MATCH (n:User) RETURN n.name");
        assert!(
            query.contains("\"alice\"") && query.contains("\"bob\""),
            "got: {query}"
        );
    }

    #[test]
    fn bulk_insert_graph_edges_accepts_flat_rows_and_returns_ids() {
        let rt = make_runtime();
        create_graph_collection(&rt, "network");
        let nodes = handle(
            &rt,
            r#"{"jsonrpc":"2.0","id":2,"method":"bulk_insert","params":{"collection":"network","payloads":[{"label":"Host","name":"app"},{"label":"Host","name":"db"}]}}"#,
        );
        let ids = json::from_str::<Value>(&nodes).expect("node response")["result"]["ids"]
            .as_array()
            .expect("node ids")
            .to_vec();
        let (from, to) = (
            ids[0].as_u64().expect("from id"),
            ids[1].as_u64().expect("to id"),
        );
        let resp = handle(
            &rt,
            &format!(
                r#"{{"jsonrpc":"2.0","id":3,"method":"bulk_insert","params":{{"collection":"network","payloads":[{{"label":"connects","from":{from},"to":{to},"weight":0.5,"role":"primary"}}]}}}}"#
            ),
        );
        let result = &json::from_str::<Value>(&resp).expect("edge response")["result"];
        assert_eq!(result.get("affected").and_then(Value::as_u64), Some(1));
        assert_eq!(
            result
                .get("ids")
                .and_then(Value::as_array)
                .map(|ids| ids.len()),
            Some(1)
        );
    }

    #[test]
    fn delete_inside_tx_is_buffered() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE u4 (name TEXT)");
        let _ = run_sql(&rt, "INSERT INTO u4 (name) VALUES ('keep')");
        with_session(&rt, |call, _| {
            let _ = call(&rpc(1, "tx.begin", Value::Null));
            assert!(
                call(&rpc(2, "delete", json!({"collection": "u4", "id": "1"})))
                    .contains("\"pending\":true")
            );
            let _ = call(&rpc(3, "tx.rollback", Value::Null));
        });
        assert!(run_sql(&rt, "SELECT * FROM u4").contains("\"keep\""));
    }

    #[test]
    fn close_with_open_tx_auto_rollbacks() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE u5 (name TEXT)");
        with_session(&rt, |call, _| {
            let _ = call(&rpc(1, "tx.begin", Value::Null));
            let _ = call(&rpc(
                2,
                "insert",
                json!({"collection": "u5", "payload": json!({"name": "ghost"})}),
            ));
            let close = call(&rpc(3, "close", Value::Null));
            assert!(close.contains("\"__close__\":true") && !close.contains("\"error\""));
        });
        assert!(!run_sql(&rt, "SELECT * FROM u5").contains("\"ghost\""));
    }

    // -----------------------------------------------------------------
    // Cursor streaming tests
    // -----------------------------------------------------------------

    fn seed_numbers_table(rt: &RedDBRuntime, table: &str, count: u32) {
        let _ = run_sql(rt, &format!("CREATE TABLE {table} (n INTEGER)"));
        for i in 0..count {
            let _ = run_sql(rt, &format!("INSERT INTO {table} (n) VALUES ({i})"));
        }
    }

    fn open_nums_cursor(call: &dyn Fn(&str) -> String, table: &str) -> String {
        let sql = format!("SELECT n FROM {table}");
        call(&rpc(1, "query.open", json!({"sql": sql})))
    }

    #[test]
    fn cursor_open_returns_id_columns_and_total() {
        let rt = make_runtime();
        seed_numbers_table(&rt, "nums1", 3);
        with_session(&rt, |call, _| {
            let resp = open_nums_cursor(call, "nums1");
            assert!(
                resp.contains("\"cursor_id\":1")
                    && resp.contains("\"total_rows\":3")
                    && resp.contains("\"columns\"")
                    && !resp.contains("\"error\"")
            );
        });
    }

    #[test]
    fn cursor_next_chunks_rows_and_signals_done() {
        let rt = make_runtime();
        seed_numbers_table(&rt, "nums2", 5);
        with_session(&rt, |call, _| {
            let _ = open_nums_cursor(call, "nums2");
            for (id, done, rem) in [(2, "false", 3), (3, "false", 1), (4, "true", 0)] {
                let resp = call(&rpc(
                    id,
                    "query.next",
                    json!({"cursor_id": 1, "batch_size": 2}),
                ));
                assert!(
                    resp.contains(&format!("\"done\":{done}"))
                        && resp.contains(&format!("\"remaining\":{rem}"))
                );
            }
        });
    }

    #[test]
    fn cursor_auto_drops_when_exhausted() {
        let rt = make_runtime();
        seed_numbers_table(&rt, "nums3", 2);
        with_session(&rt, |call, _| {
            let _ = open_nums_cursor(call, "nums3");
            let _ = call(&rpc(
                2,
                "query.next",
                json!({"cursor_id": 1, "batch_size": 100}),
            ));
            assert!(call(&rpc(
                3,
                "query.next",
                json!({"cursor_id": 1, "batch_size": 100})
            ))
            .contains("\"code\":\"CURSOR_NOT_FOUND\""));
        });
    }

    #[test]
    fn cursor_close_removes_it() {
        let rt = make_runtime();
        seed_numbers_table(&rt, "nums4", 3);
        with_session(&rt, |call, _| {
            let _ = open_nums_cursor(call, "nums4");
            assert!(
                call(&rpc(2, "query.close", json!({"cursor_id": 1}))).contains("\"closed\":true")
            );
            assert!(call(&rpc(
                3,
                "query.next",
                json!({"cursor_id": 1, "batch_size": 10})
            ))
            .contains("\"code\":\"CURSOR_NOT_FOUND\""));
        });
    }

    #[test]
    fn cursor_close_unknown_errors() {
        with_session(&make_runtime(), |call, _| {
            assert!(call(&rpc(1, "query.close", json!({"cursor_id": 9999})))
                .contains("\"code\":\"CURSOR_NOT_FOUND\""));
        });
    }

    #[test]
    fn cursor_next_without_cursor_id_errors() {
        with_session(&make_runtime(), |call, _| {
            assert!(call(&rpc(1, "query.next", json!({}))).contains("\"code\":\"INVALID_PARAMS\""));
        });
    }

    #[test]
    fn cursor_default_batch_size_returns_all_when_smaller_than_default() {
        let rt = make_runtime();
        seed_numbers_table(&rt, "nums5", 7);
        with_session(&rt, |call, _| {
            let _ = open_nums_cursor(call, "nums5");
            let resp = call(&rpc(2, "query.next", json!({"cursor_id": 1})));
            assert!(resp.contains("\"done\":true") && resp.contains("\"remaining\":0"));
        });
    }

    #[test]
    fn close_method_drops_open_cursors() {
        let rt = make_runtime();
        seed_numbers_table(&rt, "nums6", 3);
        with_session(&rt, |call, _| {
            let _ = open_nums_cursor(call, "nums6");
            assert!(call(&rpc(2, "close", Value::Null)).contains("\"__close__\":true"));
            assert!(call(&rpc(
                3,
                "query.next",
                json!({"cursor_id": 1, "batch_size": 10})
            ))
            .contains("\"code\":\"CURSOR_NOT_FOUND\""));
        });
    }

    #[test]
    fn cursor_independent_of_transaction_state() {
        let rt = make_runtime();
        seed_numbers_table(&rt, "nums7", 4);
        with_session(&rt, |call, _| {
            let _ = open_nums_cursor(call, "nums7");
            let _ = call(&rpc(2, "tx.begin", Value::Null));
            let _ = call(&rpc(3, "tx.commit", Value::Null));
            let resp = call(&rpc(
                4,
                "query.next",
                json!({"cursor_id": 1, "batch_size": 10}),
            ));
            assert!(resp.contains("\"done\":true") && !resp.contains("\"error\""));
        });
    }

    #[test]
    fn second_tx_after_commit_gets_fresh_id() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE u6 (name TEXT)");
        with_session(&rt, |call, _| {
            assert!(call(&rpc(1, "tx.begin", Value::Null)).contains("\"tx_id\":1"));
            let _ = call(&rpc(
                2,
                "insert",
                json!({"collection": "u6", "payload": json!({"name": "x"})}),
            ));
            let _ = call(&rpc(3, "tx.commit", Value::Null));
            assert!(call(&rpc(4, "tx.begin", Value::Null)).contains("\"tx_id\":2"));
            let _ = call(&rpc(5, "tx.rollback", Value::Null));
        });
    }

    #[test]
    fn prepare_and_execute_prepared_statement() {
        let rt = make_runtime();
        let _ = run_sql(&rt, "CREATE TABLE ps_test (n INTEGER)");
        let _ = run_sql(&rt, "INSERT INTO ps_test (n) VALUES (42)");
        with_session(&rt, |call, _| {
            let prep = call(&rpc(
                3,
                "prepare",
                json!({"sql": "SELECT n FROM ps_test WHERE n = 42"}),
            ));
            assert!(prep.contains("\"prepared_id\""), "prepare response: {prep}");
            let id = json::from_str::<Value>(&prep).expect("json")["result"]["prepared_id"]
                .as_f64()
                .expect("prepared_id") as u64;
            let exec = call(&rpc(
                4,
                "execute_prepared",
                json!({"prepared_id": id, "binds": json!([42])}),
            ));
            assert!(
                exec.contains("\"rows\""),
                "execute_prepared response: {exec}"
            );
            assert!(exec.contains("42"), "expected row with n=42 in: {exec}");
        });
    }

    #[test]
    fn prepare_with_explicit_placeholder_keeps_sql_literals() {
        with_session(&make_runtime(), |call, _| {
            let prep: Value = json::from_str(&call(&rpc(
                1,
                "prepare",
                json!({"sql": "SELECT $1 + 1 AS n"}),
            )))
            .unwrap();
            assert_eq!(prep["result"]["parameter_count"].as_f64(), Some(1.0));
            let id = prep["result"]["prepared_id"].as_f64().unwrap() as u64;
            let exec: Value = json::from_str(&call(&rpc(
                2,
                "execute_prepared",
                json!({"prepared_id": id, "binds": json!([41])}),
            )))
            .unwrap();
            let row = exec["result"]["rows"]
                .as_array()
                .and_then(|rows| rows.first())
                .expect("prepared SELECT returned a row");
            assert_eq!(row["n"].as_f64(), Some(42.0));
        });
    }
}
