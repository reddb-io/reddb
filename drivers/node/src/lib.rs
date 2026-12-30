//! Node addon: the RedDB engine, in process.
//!
//! `@reddb-io/sdk` used to spawn `red rpc --stdio` and talk JSON-RPC over the
//! child's pipes. This addon serves both:
//! - the canonical JSON-RPC 2.0 session ([`reddb::rpc_stdio::EmbeddedRpcSession`])
//!   via `call` / `callSync` for full backwards compatibility (`tx.*`, `cache.*`,
//!   `insert`, `bulk_insert`, `version`, `health`, `ASK`, cursors), and
//! - direct zero-JSON binary N-API query and prepared-statement entry points
//!   (`queryDirect`, `queryDirectSync`, `prepare`, `executePrepared`,
//!   `executePreparedSync`, `releasePrepared`) that execute lock-free against
//!   the shared `Arc<RedDBRuntime>` whenever no transaction is active.

mod direct;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use napi::bindgen_prelude::*;
use napi::ScopedTask;
use napi_derive::napi;
use reddb::api::RedDBOptions;
use reddb::operational_bootstrap::{resolve_operational_bootstrap, OperationalBootstrapInput};
use reddb::rpc_stdio::EmbeddedRpcSession;
use reddb::runtime::mvcc::{current_connection_id, set_current_connection_id};
use reddb::runtime::query_request::PreparedRegistry;
use reddb::RedDBRuntime;
use reddb_types::Value;

#[doc(hidden)]
pub use crate::direct::DirectQueryOutcome;
use crate::direct::{
    decode_js_params, execute_prepared_handle, execute_with_cached_plan, outcome_to_napi,
    reddb_error, PlanCache, PreparedTable,
};

/// Installs a connection ID on the current worker thread for the duration of a
/// transactional or session-scoped operation, restoring the prior ID on drop
/// so libuv worker threads never leak connection state across tasks.
struct ConnIdGuard {
    previous: u64,
}

impl ConnIdGuard {
    fn install(conn_id: u64) -> Self {
        let previous = current_connection_id();
        set_current_connection_id(conn_id);
        Self { previous }
    }
}

impl Drop for ConnIdGuard {
    fn drop(&mut self) {
        set_current_connection_id(self.previous);
    }
}

/// Live in-process engine state shared across concurrent N-API operations.
///
/// Non-transactional direct queries execute against `runtime` directly without
/// locking `session`. Transactional queries, session-scoped SQL (`BEGIN`,
/// `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `SET`, multi-statement SQL), and legacy
/// JSON-RPC calls serialize on `session` using the unified `sql_tx_conn_id`.
struct OpenEngine {
    runtime: Arc<RedDBRuntime>,
    session: Mutex<Option<EmbeddedRpcSession>>,
    prepared: Arc<PreparedRegistry>,
    plan_cache: PlanCache,
    prepared_table: PreparedTable,
    sql_tx_conn_id: u64,
    sql_tx_active: AtomicBool,
    rpc_tx_active: AtomicBool,
    closed: AtomicBool,
}

impl OpenEngine {
    fn new(runtime: RedDBRuntime) -> Self {
        let runtime = Arc::new(runtime);
        let session = EmbeddedRpcSession::new(Arc::clone(&runtime));
        let sql_tx_conn_id = session.connection_id();
        Self {
            runtime,
            session: Mutex::new(Some(session)),
            prepared: Arc::new(PreparedRegistry::new()),
            plan_cache: PlanCache::new(),
            prepared_table: PreparedTable::new(),
            sql_tx_conn_id,
            sql_tx_active: AtomicBool::new(false),
            rpc_tx_active: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        }
    }

    #[inline]
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[inline]
    fn sql_tx_active(&self) -> bool {
        self.sql_tx_active.load(Ordering::Acquire)
    }

    #[inline]
    fn tx_active(&self) -> bool {
        self.sql_tx_active() || self.rpc_tx_active.load(Ordering::Acquire)
    }

    fn call_rpc(&self, request: &str) -> Result<(String, bool)> {
        let mut guard = self.session.lock().map_err(|_| closed_error())?;
        let session = guard.as_mut().ok_or_else(closed_error)?;
        let (response, closed) = session.handle(request);

        let active = self.runtime.connection_in_transaction(self.sql_tx_conn_id);
        self.sql_tx_active.store(active, Ordering::Release);

        // Keep deferred RPC transaction tracking synchronized with `tx.*` calls.
        if request.contains("\"tx.") && !response.contains("\"error\"") {
            if request.contains("\"tx.begin\"") {
                self.rpc_tx_active.store(true, Ordering::Release);
            } else if request.contains("\"tx.commit\"") || request.contains("\"tx.rollback\"") {
                self.rpc_tx_active.store(false, Ordering::Release);
            }
        }

        Ok((response, closed))
    }

    fn with_sql_tx_connection<R>(&self, operation: impl FnOnce() -> Result<R>) -> Result<R> {
        let guard = self.session.lock().map_err(|_| closed_error())?;
        if guard.is_none() || self.is_closed() {
            return Err(closed_error());
        }
        let _conn_guard = ConnIdGuard::install(self.sql_tx_conn_id);
        let result = operation();
        let active = self.runtime.connection_in_transaction(self.sql_tx_conn_id);
        self.sql_tx_active.store(active, Ordering::Release);
        result
    }

    fn query_direct(&self, sql: &str, params: &[Value]) -> Result<DirectQueryOutcome> {
        let entry = self.plan_cache.get_or_resolve(&self.runtime, sql);
        let tx_active = self.tx_active();
        if entry.flags.session_scoped || tx_active {
            self.with_sql_tx_connection(|| {
                let in_tx = self.tx_active();
                execute_with_cached_plan(&self.runtime, &entry, sql, params, in_tx)
            })
        } else {
            execute_with_cached_plan(&self.runtime, &entry, sql, params, false)
        }
    }

    fn prepare(&self, sql: &str) -> Result<u32> {
        self.prepared_table
            .prepare(&self.runtime, &self.prepared, sql)
    }

    fn execute_prepared(&self, stmt_id: u32, params: &[Value]) -> Result<DirectQueryOutcome> {
        let handle = self
            .prepared_table
            .get_fresh(&self.runtime, &self.prepared, stmt_id)?;
        let tx_active = self.tx_active();
        if handle.flags.session_scoped || tx_active {
            self.with_sql_tx_connection(|| {
                let in_tx = self.tx_active();
                execute_prepared_handle(&self.runtime, &self.prepared, &handle, params, in_tx)
            })
        } else {
            execute_prepared_handle(&self.runtime, &self.prepared, &handle, params, false)
        }
    }

    fn release_prepared(&self, stmt_id: u32) -> Result<bool> {
        self.prepared_table.release(&self.prepared, stmt_id)
    }

    fn shutdown(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.plan_cache.clear();
        self.prepared_table.clear(&self.prepared);
        self.sql_tx_active.store(false, Ordering::Release);
        self.rpc_tx_active.store(false, Ordering::Release);
        // Drop the session first (ends its connection & discards any open
        // transaction), then checkpoint: the runtime does not checkpoint on drop.
        if let Ok(mut guard) = self.session.lock() {
            let _ = guard.take();
        }
        let _ = self.runtime.checkpoint();
    }
}

/// Slot owning the active [`OpenEngine`]. `close` removes the `Arc` so the
/// embedded writer lock and temporary directory are released deterministically
/// instead of waiting for V8 garbage collection.
struct EngineSlot {
    open: RwLock<Option<Arc<OpenEngine>>>,
}

impl EngineSlot {
    fn new(engine: OpenEngine) -> Self {
        Self {
            open: RwLock::new(Some(Arc::new(engine))),
        }
    }

    fn get_open(&self) -> Result<Arc<OpenEngine>> {
        let guard = self.open.read().map_err(|_| closed_error())?;
        let engine = guard.as_ref().ok_or_else(closed_error)?;
        if engine.is_closed() {
            return Err(closed_error());
        }
        Ok(Arc::clone(engine))
    }

    fn call_rpc(&self, request: &str) -> Result<String> {
        let engine = self.get_open()?;
        let (response, closed) = engine.call_rpc(request)?;
        drop(engine);
        if closed {
            self.shutdown();
        }
        Ok(response)
    }

    fn query_direct(&self, sql: &str, params: &[Value]) -> Result<DirectQueryOutcome> {
        let engine = self.get_open()?;
        engine.query_direct(sql, params)
    }

    fn execute_prepared(&self, stmt_id: u32, params: &[Value]) -> Result<DirectQueryOutcome> {
        let engine = self.get_open()?;
        engine.execute_prepared(stmt_id, params)
    }

    fn in_transaction(&self) -> bool {
        self.open
            .read()
            .ok()
            .and_then(|guard| guard.as_ref().map(|engine| engine.tx_active()))
            .unwrap_or(false)
    }

    fn shutdown(&self) {
        let taken = self.open.write().ok().and_then(|mut guard| guard.take());
        if let Some(engine) = taken {
            engine.shutdown();
        }
    }
}

impl Drop for EngineSlot {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn env_truthy(name: &str) -> bool {
    env(name).is_some_and(|value| {
        matches!(
            value.to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

/// Options for a file-backed engine, resolved the way `red rpc --stdio --path`
/// does it with no flags: the storage profile comes from the `REDDB_STORAGE_*`
/// environment (and the built-in default when unset), with no topology and no
/// config file. The subprocess this addon replaces inherited the app's
/// environment, so those variables keep working, and an invalid value fails
/// the open instead of being ignored. Mirrors `operational_bootstrap_input` in
/// `src/bin/red.rs`.
fn persistent_options(path: &str) -> std::result::Result<RedDBOptions, String> {
    let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
        storage_preset: env("REDDB_STORAGE_PRESET"),
        storage_profile: env("REDDB_STORAGE_PROFILE").or_else(|| env("REDDB_DEPLOY_PROFILE")),
        storage_packaging: env("REDDB_STORAGE_PACKAGING"),
        replica_count: env("REDDB_REPLICA_COUNT"),
        managed_backup: env_truthy("REDDB_MANAGED_BACKUP"),
        wal_retention: env_truthy("REDDB_WAL_RETENTION"),
        ..Default::default()
    })?;
    RedDBOptions::persistent(path)
        .with_storage_profile(plan.storage_profile)
        .map_err(|e| format!("storage profile: {e}"))
}

fn closed_error() -> Error {
    reddb_error("CLIENT_CLOSED", "RedDB engine is closed")
}

/// An open embedded engine.
#[napi]
pub struct Engine {
    slot: Arc<EngineSlot>,
}

#[napi]
impl Engine {
    /// Open the database at `path`, or an in-memory one when `path` is
    /// omitted. Opening a file takes the single-writer lock; it throws if
    /// another process holds it.
    #[napi(factory)]
    pub fn open(path: Option<String>) -> Result<Engine> {
        let runtime = match path.filter(|p| !p.is_empty()) {
            Some(path) if path == "tmp://" => RedDBRuntime::with_options(RedDBOptions::temporary())
                .map_err(|e| Error::from_reason(e.to_string()))?,
            Some(path) => {
                let options = persistent_options(&path).map_err(Error::from_reason)?;
                RedDBRuntime::with_options(options)
                    .map_err(|e| Error::from_reason(format!("open {path}: {e}")))?
            }
            None => RedDBRuntime::memory_only().map_err(|e| Error::from_reason(e.to_string()))?,
        };
        Ok(Engine {
            slot: Arc::new(EngineSlot::new(OpenEngine::new(runtime))),
        })
    }

    /// Serve one JSON-RPC 2.0 request (a single JSON document, no trailing
    /// newline) and resolve with the single-line JSON response. Runs on the
    /// libuv thread pool, so a long query does not block the event loop.
    /// Requests on one engine are served one at a time, but not necessarily
    /// in call order if several are in flight; a caller that needs ordering
    /// across un-awaited calls must chain them (the SDK's client does).
    #[napi(ts_return_type = "Promise<string>")]
    pub fn call(&self, request: String) -> AsyncTask<CallTask> {
        AsyncTask::new(CallTask {
            slot: Arc::clone(&self.slot),
            request,
        })
    }

    /// Synchronous variant of [`call`](Self::call).
    #[napi]
    pub fn call_sync(&self, request: String) -> Result<String> {
        self.slot.call_rpc(&request)
    }

    /// Execute a SQL query directly across N-API with zero JSON serialization,
    /// returning a Promise resolving to `{ statement, affected, columns, rows }`.
    /// Non-transactional queries execute concurrently across libuv worker
    /// threads without locking the RPC session mutex.
    #[napi(ts_return_type = "Promise<unknown>")]
    pub fn query_direct(
        &self,
        env: Env,
        sql: String,
        params: Option<Unknown<'_>>,
    ) -> Result<AsyncTask<DirectQueryTask>> {
        let bind_values = decode_js_params(env.raw(), params)?;
        Ok(AsyncTask::new(DirectQueryTask {
            slot: Arc::clone(&self.slot),
            sql,
            params: bind_values,
        }))
    }

    /// Synchronous in-process variant of [`query_direct`](Self::query_direct)
    /// with zero thread-pool hop and zero Promise allocation.
    #[napi(ts_return_type = "unknown")]
    pub fn query_direct_sync<'env>(
        &self,
        env: &'env Env,
        sql: String,
        params: Option<Unknown<'_>>,
    ) -> Result<Unknown<'env>> {
        let bind_values = decode_js_params(env.raw(), params)?;
        let outcome = self.slot.query_direct(&sql, &bind_values)?;
        outcome_to_napi(env.raw(), outcome)
    }

    /// Prepare a SQL statement once and return its handle ID for reuse via
    /// [`execute_prepared`](Self::execute_prepared) /
    /// [`execute_prepared_sync`](Self::execute_prepared_sync).
    #[napi]
    pub fn prepare(&self, sql: String) -> Result<u32> {
        let engine = self.slot.get_open()?;
        engine.prepare(&sql)
    }

    /// Execute a previously prepared statement asynchronously on the libuv
    /// thread pool with direct binary N-API parameter & result conversion.
    #[napi(ts_return_type = "Promise<unknown>")]
    pub fn execute_prepared(
        &self,
        env: Env,
        stmt_id: u32,
        params: Option<Unknown<'_>>,
    ) -> Result<AsyncTask<PreparedQueryTask>> {
        let bind_values = decode_js_params(env.raw(), params)?;
        Ok(AsyncTask::new(PreparedQueryTask {
            slot: Arc::clone(&self.slot),
            stmt_id,
            params: bind_values,
        }))
    }

    /// Synchronous variant of [`execute_prepared`](Self::execute_prepared).
    #[napi(ts_return_type = "unknown")]
    pub fn execute_prepared_sync<'env>(
        &self,
        env: &'env Env,
        stmt_id: u32,
        params: Option<Unknown<'_>>,
    ) -> Result<Unknown<'env>> {
        let bind_values = decode_js_params(env.raw(), params)?;
        let outcome = self.slot.execute_prepared(stmt_id, &bind_values)?;
        outcome_to_napi(env.raw(), outcome)
    }

    /// Release a prepared statement handle created by [`prepare`](Self::prepare).
    #[napi]
    pub fn release_prepared(&self, stmt_id: u32) -> Result<bool> {
        let engine = self.slot.get_open()?;
        engine.release_prepared(stmt_id)
    }

    /// Returns `true` while a SQL or RPC transaction is active on this engine.
    #[napi]
    pub fn in_transaction(&self) -> bool {
        self.slot.in_transaction()
    }

    /// Discard any open transaction, flush to disk and release the file
    /// lock. Idempotent; the `close` RPC method does the same.
    #[napi]
    pub fn close(&self) -> Result<()> {
        self.slot.shutdown();
        Ok(())
    }
}

pub struct CallTask {
    slot: Arc<EngineSlot>,
    request: String,
}

impl Task for CallTask {
    type Output = String;
    type JsValue = String;

    fn compute(&mut self) -> Result<Self::Output> {
        self.slot.call_rpc(&self.request)
    }

    fn resolve(&mut self, _env: Env, output: Self::Output) -> Result<Self::JsValue> {
        Ok(output)
    }
}

pub struct DirectQueryTask {
    slot: Arc<EngineSlot>,
    sql: String,
    params: Vec<Value>,
}

impl<'task> ScopedTask<'task> for DirectQueryTask {
    type Output = DirectQueryOutcome;
    type JsValue = Unknown<'task>;

    fn compute(&mut self) -> Result<Self::Output> {
        self.slot.query_direct(&self.sql, &self.params)
    }

    fn resolve(&mut self, env: &'task Env, output: Self::Output) -> Result<Self::JsValue> {
        outcome_to_napi(env.raw(), output)
    }
}

pub struct PreparedQueryTask {
    slot: Arc<EngineSlot>,
    stmt_id: u32,
    params: Vec<Value>,
}

impl<'task> ScopedTask<'task> for PreparedQueryTask {
    type Output = DirectQueryOutcome;
    type JsValue = Unknown<'task>;

    fn compute(&mut self) -> Result<Self::Output> {
        self.slot.execute_prepared(self.stmt_id, &self.params)
    }

    fn resolve(&mut self, env: &'task Env, output: Self::Output) -> Result<Self::JsValue> {
        outcome_to_napi(env.raw(), output)
    }
}
