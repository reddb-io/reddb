mod direct;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use napi::bindgen_prelude::*;
use napi::ScopedTask;
use napi_derive::napi;
use parking_lot::{Mutex, RwLock};
use reddb_server::api::RedDBOptions;
use reddb_server::operational_bootstrap::{
    resolve_operational_bootstrap, OperationalBootstrapInput,
};
use reddb_server::rpc_stdio::EmbeddedRpcSession;
use reddb_server::runtime::mvcc::{current_connection_id, set_current_connection_id};
use reddb_server::runtime::query_request::PreparedRegistry;
use reddb_server::RedDBRuntime;
use reddb_types::Value;

#[doc(hidden)]
pub use crate::direct::DirectQueryOutcome;
use crate::direct::{
    decode_js_params, execute_prepared_handle, execute_with_cached_plan, outcome_to_napi,
    outcome_to_napi_with_shape, reddb_error, with_sync_params, PlanCache, PreparedHandle,
    PreparedState, PreparedTable, PreparedTransaction, ResultShape,
};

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

struct OpenEngine {
    runtime: Arc<RedDBRuntime>,
    session: Mutex<Option<EmbeddedRpcSession>>,
    prepared: Arc<PreparedRegistry>,
    plan_cache: PlanCache,
    prepared_table: PreparedTable,
    packed: OnceLock<Arc<direct::PackedScratch>>,
    sql_tx_conn_id: u64,
    sql_tx_active: AtomicBool,
    rpc_tx_active: AtomicBool,
    closed: AtomicBool,
}

impl OpenEngine {
    fn new(runtime: RedDBRuntime) -> Self {
        let runtime = Arc::new(runtime);
        let session = EmbeddedRpcSession::with_owner_checkpoint(Arc::clone(&runtime));
        let sql_tx_conn_id = session.connection_id();
        Self {
            runtime,
            session: Mutex::new(Some(session)),
            prepared: Arc::new(PreparedRegistry::new()),
            plan_cache: PlanCache::new(),
            prepared_table: PreparedTable::new(),
            packed: OnceLock::new(),
            sql_tx_conn_id,
            sql_tx_active: AtomicBool::new(false),
            rpc_tx_active: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        }
    }
    #[inline]
    fn packed_scratch(&self) -> Option<&direct::PackedScratch> {
        self.packed.get().map(Arc::as_ref)
    }
    fn init_packed_scratch(&self) -> &Arc<direct::PackedScratch> {
        self.packed.get_or_init(direct::PackedScratch::new)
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
        let mut guard = self.session.lock();
        let session = guard.as_mut().ok_or_else(closed_error)?;
        let (response, closed) = session.handle(request);
        let active = self.runtime.connection_in_transaction(self.sql_tx_conn_id);
        self.sql_tx_active.store(active, Ordering::Release);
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
        let guard = self.session.lock();
        if guard.is_none() || self.is_closed() {
            return Err(closed_error());
        }
        let _conn_guard = ConnIdGuard::install(self.sql_tx_conn_id);
        let result = operation();
        let active = self.runtime.connection_in_transaction(self.sql_tx_conn_id);
        self.sql_tx_active.store(active, Ordering::Release);
        result
    }
    #[inline]
    fn with_sql_tx_non_session_op<R>(&self, operation: impl FnOnce() -> Result<R>) -> Result<R> {
        let guard = self.session.lock();
        if guard.is_none() || self.is_closed() {
            return Err(closed_error());
        }
        let _conn_guard = ConnIdGuard::install(self.sql_tx_conn_id);
        operation()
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
    fn prepare_state(&self, sql: &str) -> Result<Arc<PreparedState>> {
        Ok(Arc::new(PreparedState::new(
            &self.runtime,
            &self.prepared,
            sql,
        )?))
    }
    fn execute_prepared_state(
        &self,
        state: &PreparedState,
        params: &[Value],
        shape: ResultShape,
    ) -> Result<DirectQueryOutcome> {
        let handle = state.get_fresh(&self.runtime, &self.prepared)?;
        self.execute_handle(&handle, params, shape)
    }
    fn execute_prepared_batch(
        &self,
        handle: &PreparedHandle,
        mut rows: Vec<Vec<Value>>,
    ) -> Result<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        self.with_sql_tx_connection(|| {
            if self.rpc_tx_active.load(Ordering::Acquire) {
                return Err(reddb_error(
                    "INVALID_ARGUMENT",
                    "runManySync cannot join an RPC transaction",
                ));
            }
            let nested = self.runtime.connection_in_transaction(self.sql_tx_conn_id);
            if !nested {
                if let Some(result) =
                    direct::try_execute_fast_insert_batch(&self.runtime, handle, &mut rows)
                {
                    return result;
                }
            }
            let control = |sql| {
                self.runtime
                    .execute_query(sql)
                    .map(drop)
                    .map_err(direct::map_runtime_error)
            };
            let (begin, commit, rollback) = if nested {
                (
                    "SAVEPOINT reddb_node_batch",
                    "RELEASE SAVEPOINT reddb_node_batch",
                    "ROLLBACK TO SAVEPOINT reddb_node_batch",
                )
            } else {
                ("BEGIN", "COMMIT", "ROLLBACK")
            };
            control(begin)?;
            let result =
                direct::execute_prepared_batch(&self.runtime, &self.prepared, handle, rows)
                    .and_then(|count| control(commit).map(|()| count));
            result.map_err(|error| {
                let cleanup =
                    control(rollback).and_then(|()| if nested { control(commit) } else { Ok(()) });
                if let Err(rollback_error) = cleanup {
                    return reddb_error(
                        "QUERY_ERROR",
                        format!("{error}; batch rollback failed: {rollback_error}"),
                    );
                }
                error
            })
        })
    }
    fn prepare(&self, sql: &str) -> Result<u32> {
        self.prepared_table
            .prepare(&self.runtime, &self.prepared, sql)
    }
    fn execute_prepared(&self, stmt_id: u32, params: &[Value]) -> Result<DirectQueryOutcome> {
        let handle = self
            .prepared_table
            .get_fresh(&self.runtime, &self.prepared, stmt_id)?;
        self.execute_handle(&handle, params, ResultShape::Envelope)
    }
    fn execute_handle_owned(
        &self,
        handle: &PreparedHandle,
        params: Vec<Value>,
        shape: ResultShape,
    ) -> Result<DirectQueryOutcome> {
        let execute = |tx| {
            direct::execute_prepared_handle_owned(&self.runtime, &self.prepared, handle, params, tx)
        };
        if !handle.flags.session_scoped && !self.tx_active() {
            return execute(PreparedTransaction::Autocommit(shape));
        }
        if !handle.flags.session_scoped {
            return self.with_sql_tx_non_session_op(|| {
                let tx = if self.rpc_tx_active.load(Ordering::Acquire) {
                    PreparedTransaction::Rpc
                } else if self.sql_tx_active() {
                    PreparedTransaction::Sql(shape)
                } else {
                    PreparedTransaction::Autocommit(shape)
                };
                execute(tx)
            });
        }
        self.with_sql_tx_connection(|| {
            let tx = if self.rpc_tx_active.load(Ordering::Acquire) {
                PreparedTransaction::Rpc
            } else if self.sql_tx_active() {
                PreparedTransaction::Sql(shape)
            } else {
                PreparedTransaction::Autocommit(shape)
            };
            execute(tx)
        })
    }
    fn execute_handle(
        &self,
        handle: &PreparedHandle,
        params: &[Value],
        shape: ResultShape,
    ) -> Result<DirectQueryOutcome> {
        let execute =
            |tx| execute_prepared_handle(&self.runtime, &self.prepared, handle, params, tx);
        if !handle.flags.session_scoped && !self.tx_active() {
            return execute(PreparedTransaction::Autocommit(shape));
        }
        self.with_sql_tx_connection(|| {
            let tx = if self.rpc_tx_active.load(Ordering::Acquire) {
                PreparedTransaction::Rpc
            } else if self.sql_tx_active() {
                PreparedTransaction::Sql(shape)
            } else {
                PreparedTransaction::Autocommit(shape)
            };
            execute(tx)
        })
    }
    fn release_prepared(&self, stmt_id: u32) -> Result<bool> {
        self.prepared_table.release(&self.prepared, stmt_id)
    }
    fn shutdown(&self) -> Result<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.plan_cache.clear();
        self.prepared_table.clear(&self.prepared);
        self.sql_tx_active.store(false, Ordering::Release);
        self.rpc_tx_active.store(false, Ordering::Release);
        let _ = self.session.lock().take();
        self.runtime.checkpoint().map_err(direct::map_runtime_error)
    }
}

struct EngineSlot {
    open: RwLock<Option<Arc<OpenEngine>>>,
}

impl EngineSlot {
    fn new(engine: OpenEngine) -> Self {
        Self {
            open: RwLock::new(Some(Arc::new(engine))),
        }
    }
    #[inline]
    fn with_open<R>(&self, run: impl FnOnce(&OpenEngine) -> Result<R>) -> Result<R> {
        let guard = self.open.read();
        let engine = guard.as_deref().ok_or_else(closed_error)?;
        if engine.is_closed() {
            return Err(closed_error());
        }
        run(engine)
    }
    fn get_open(&self) -> Result<Arc<OpenEngine>> {
        let guard = self.open.read();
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
            self.shutdown()?;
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
    fn execute_prepared_state(
        &self,
        state: &PreparedState,
        params: &[Value],
        shape: ResultShape,
    ) -> Result<DirectQueryOutcome> {
        let engine = self.get_open()?;
        engine.execute_prepared_state(state, params, shape)
    }
    fn prepared_registry(&self) -> Option<Arc<PreparedRegistry>> {
        self.open
            .read()
            .as_ref()
            .map(|engine| Arc::clone(&engine.prepared))
    }
    fn in_transaction(&self) -> bool {
        self.open
            .read()
            .as_ref()
            .map(|engine| engine.tx_active())
            .unwrap_or(false)
    }
    fn shutdown(&self) -> Result<()> {
        let taken = self.open.write().take();
        if let Some(engine) = taken {
            engine.shutdown()?;
        }
        Ok(())
    }
}

impl Drop for EngineSlot {
    fn drop(&mut self) {
        let _ = self.shutdown();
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

#[napi]
pub struct Engine {
    slot: Arc<EngineSlot>,
}

#[napi]
impl Engine {
    #[napi(factory)]
    pub fn open(path: Option<String>) -> Result<Engine> {
        let path = path.as_deref().filter(|p| !p.is_empty());
        let options = match path {
            Some("tmp://") => RedDBOptions::temporary(),
            Some(path) => persistent_options(path).map_err(Error::from_reason)?,
            None => RedDBOptions::memory_only(),
        };
        let runtime = RedDBRuntime::with_options(options.for_embedded_driver()).map_err(|e| {
            Error::from_reason(match path {
                Some(path) if path != "tmp://" => format!("open {path}: {e}"),
                _ => e.to_string(),
            })
        })?;
        Ok(Engine {
            slot: Arc::new(EngineSlot::new(OpenEngine::new(runtime))),
        })
    }
    #[napi(ts_return_type = "Promise<string>")]
    pub fn call(&self, request: String) -> AsyncTask<CallTask> {
        AsyncTask::new(CallTask {
            slot: Arc::clone(&self.slot),
            request,
        })
    }
    #[napi]
    pub fn call_sync(&self, request: String) -> Result<String> {
        self.slot.call_rpc(&request)
    }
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
    #[napi]
    pub fn prepare(&self, sql: String) -> Result<u32> {
        let engine = self.slot.get_open()?;
        engine.prepare(&sql)
    }
    #[napi]
    pub fn prepare_statement(&self, sql: String) -> Result<NativeStatement> {
        let engine = self.slot.get_open()?;
        let state = engine.prepare_state(&sql)?;
        Ok(NativeStatement {
            slot: Arc::clone(&self.slot),
            state,
        })
    }
    #[napi(ts_return_type = "unknown")]
    pub fn init_packed_buffer<'env>(&self, env: &'env Env) -> Result<Unknown<'env>> {
        self.slot
            .with_open(|engine| engine.init_packed_scratch().create_js_views(env.raw()))
    }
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
    #[napi]
    pub fn release_prepared(&self, stmt_id: u32) -> Result<bool> {
        let engine = self.slot.get_open()?;
        engine.release_prepared(stmt_id)
    }
    #[napi]
    pub fn in_transaction(&self) -> bool {
        self.slot.in_transaction()
    }
    #[napi]
    pub fn close(&self) -> Result<()> {
        self.slot.shutdown()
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

#[napi]
pub struct NativeStatement {
    slot: Arc<EngineSlot>,
    state: Arc<PreparedState>,
}

impl Drop for NativeStatement {
    fn drop(&mut self) {
        let registry = self.slot.prepared_registry();
        let _ = self.state.release(registry.as_deref());
    }
}

#[napi]
impl NativeStatement {
    #[napi(ts_return_type = "Promise<unknown>")]
    pub fn execute(
        &self,
        env: Env,
        params: Option<Unknown<'_>>,
    ) -> Result<AsyncTask<StatementQueryTask>> {
        self.spawn_task(env.raw(), params, ResultShape::Envelope)
    }
    #[napi(ts_return_type = "unknown")]
    pub fn execute_sync<'env>(
        &self,
        env: &'env Env,
        params: Option<Unknown<'_>>,
    ) -> Result<Unknown<'env>> {
        self.run_sync_with_shape(env.raw(), params, ResultShape::Envelope)
    }
    #[napi(ts_return_type = "Promise<unknown[]>")]
    pub fn all(
        &self,
        env: Env,
        params: Option<Unknown<'_>>,
        raw: Option<bool>,
    ) -> Result<AsyncTask<StatementQueryTask>> {
        let use_raw = raw.unwrap_or_else(|| self.state.is_raw());
        let shape = if use_raw {
            ResultShape::AllRaw
        } else {
            ResultShape::AllObjects
        };
        self.spawn_task(env.raw(), params, shape)
    }
    #[napi(ts_return_type = "unknown[]")]
    pub fn all_sync<'env>(
        &self,
        env: &'env Env,
        params: Option<Unknown<'_>>,
    ) -> Result<Unknown<'env>> {
        let shape = if self.state.is_raw() {
            ResultShape::AllRaw
        } else {
            ResultShape::AllObjects
        };
        self.run_sync_with_shape(env.raw(), params, shape)
    }
    #[napi(ts_return_type = "Promise<unknown>")]
    pub fn get(
        &self,
        env: Env,
        params: Option<Unknown<'_>>,
        raw: Option<bool>,
    ) -> Result<AsyncTask<StatementQueryTask>> {
        let use_raw = raw.unwrap_or_else(|| self.state.is_raw());
        let shape = if use_raw {
            ResultShape::GetRaw
        } else {
            ResultShape::GetObject
        };
        self.spawn_task(env.raw(), params, shape)
    }
    #[napi(ts_return_type = "unknown")]
    pub fn get_sync<'env>(
        &self,
        env: &'env Env,
        params: Option<Unknown<'_>>,
    ) -> Result<Unknown<'env>> {
        let shape = if self.state.is_raw() {
            ResultShape::GetRaw
        } else {
            ResultShape::GetObject
        };
        self.run_sync_with_shape(env.raw(), params, shape)
    }
    #[napi(ts_return_type = "Promise<unknown>")]
    pub fn run(
        &self,
        env: Env,
        params: Option<Unknown<'_>>,
    ) -> Result<AsyncTask<StatementQueryTask>> {
        self.spawn_task(env.raw(), params, ResultShape::RunSummary)
    }
    #[napi(ts_return_type = "unknown")]
    pub fn run_sync<'env>(
        &self,
        env: &'env Env,
        params: Option<Unknown<'_>>,
    ) -> Result<Unknown<'env>> {
        let raw_env = env.raw();
        let values = decode_js_params(raw_env, params)?;
        let outcome = self.slot.with_open(|engine| {
            self.state
                .with_fresh(&engine.runtime, &engine.prepared, |handle| {
                    engine.execute_handle_owned(handle, values, ResultShape::RunSummary)
                })
        })?;
        outcome_to_napi_with_shape(raw_env, outcome, ResultShape::RunSummary)
    }
    #[napi(ts_return_type = "number")]
    pub fn run_sync_2_count<'env>(
        &self,
        env: &'env Env,
        a: Unknown<'_>,
        b: Unknown<'_>,
    ) -> Result<Unknown<'env>> {
        let raw_env = env.raw();
        let values = direct::decode_two_js_values(raw_env, a, b)?;
        let outcome = self.slot.with_open(|engine| {
            self.state
                .with_fresh(&engine.runtime, &engine.prepared, |handle| {
                    engine.execute_handle_owned(handle, values, ResultShape::RunSummary)
                })
        })?;
        let count = match outcome {
            DirectQueryOutcome::FastDml { affected_rows, .. } => affected_rows,
            DirectQueryOutcome::Direct(qr) => qr.affected_rows,
            DirectQueryOutcome::FastSelect { .. } => 0,
        };
        direct::count_to_js_unknown(raw_env, count)
    }
    #[napi(ts_return_type = "number")]
    pub fn run_sync_4_count<'env>(
        &self,
        env: &'env Env,
        a: Unknown<'_>,
        b: Unknown<'_>,
        c: Unknown<'_>,
        d: Unknown<'_>,
    ) -> Result<Unknown<'env>> {
        let raw_env = env.raw();
        let values = direct::decode_four_js_values(raw_env, a, b, c, d)?;
        let outcome = self.slot.with_open(|engine| {
            self.state
                .with_fresh(&engine.runtime, &engine.prepared, |handle| {
                    engine.execute_handle_owned(handle, values, ResultShape::RunSummary)
                })
        })?;
        let count = match outcome {
            DirectQueryOutcome::FastDml { affected_rows, .. } => affected_rows,
            DirectQueryOutcome::Direct(qr) => qr.affected_rows,
            DirectQueryOutcome::FastSelect { .. } => 0,
        };
        direct::count_to_js_unknown(raw_env, count)
    }
    #[napi(ts_return_type = "unknown")]
    pub fn get_sync_packed_1<'env>(
        &self,
        env: &'env Env,
        param: Unknown<'_>,
    ) -> Result<Unknown<'env>> {
        let raw_env = env.raw();
        let value = direct::decode_single_js_value(raw_env, param)?;
        self.slot.with_open(|engine| {
            let Some(scratch) = engine.packed_scratch() else {
                return direct::create_null_unknown(raw_env);
            };
            self.state
                .with_fresh(&engine.runtime, &engine.prepared, |handle| {
                    if handle.flags.session_scoped {
                        return direct::create_null_unknown(raw_env);
                    }
                    if !engine.tx_active() {
                        if let Some(res) = direct::try_sync_point_get_packed(
                            raw_env,
                            &engine.runtime,
                            handle,
                            scratch,
                            &value,
                            false,
                        )? {
                            return Ok(res);
                        }
                    } else if !engine.rpc_tx_active.load(Ordering::Acquire)
                        && engine.sql_tx_active()
                    {
                        let fast = engine.with_sql_tx_non_session_op(|| {
                            if engine.rpc_tx_active.load(Ordering::Acquire)
                                || !engine.sql_tx_active()
                            {
                                return Ok(None);
                            }
                            direct::try_sync_point_get_packed(
                                raw_env,
                                &engine.runtime,
                                handle,
                                scratch,
                                &value,
                                true,
                            )
                        })?;
                        if let Some(res) = fast {
                            return Ok(res);
                        }
                    }
                    direct::create_null_unknown(raw_env)
                })
        })
    }
    #[napi(ts_return_type = "unknown")]
    pub fn all_sync_packed_1<'env>(
        &self,
        env: &'env Env,
        param: Unknown<'_>,
    ) -> Result<Unknown<'env>> {
        let raw_env = env.raw();
        let value = direct::decode_single_js_value(raw_env, param)?;
        self.slot.with_open(|engine| {
            let Some(scratch) = engine.packed_scratch() else {
                return direct::create_null_unknown(raw_env);
            };
            self.state
                .with_fresh(&engine.runtime, &engine.prepared, |handle| {
                    if handle.flags.session_scoped || engine.tx_active() {
                        return direct::create_null_unknown(raw_env);
                    }
                    if let Some(res) = direct::try_sync_ordered_page_packed(
                        raw_env,
                        &engine.runtime,
                        handle,
                        scratch,
                        &value,
                    )? {
                        return Ok(res);
                    }
                    direct::create_null_unknown(raw_env)
                })
        })
    }
    #[napi(ts_return_type = "string[]")]
    pub fn packed_columns<'env>(&self, env: &'env Env) -> Result<Unknown<'env>> {
        self.state.packed_columns_js(env.raw())
    }
    #[napi(ts_return_type = "unknown")]
    pub fn run_many_sync<'env>(&self, env: &'env Env, rows: Unknown<'_>) -> Result<Unknown<'env>> {
        let engine = self.slot.get_open()?;
        let handle = self.state.get_fresh(&engine.runtime, &engine.prepared)?;
        let rows = direct::decode_js_batch(env.raw(), rows, &engine.runtime, &handle)?;
        let handle = self.state.get_fresh(&engine.runtime, &engine.prepared)?;
        let count = engine.execute_prepared_batch(&handle, rows)?;
        direct::build_run_summary(env.raw(), count)
    }
    #[napi]
    pub fn raw(&self, enabled: Option<bool>) -> Result<bool> {
        if self.state.is_closed() {
            return Err(reddb_error(
                "INVALID_ARGUMENT",
                "prepared statement is closed",
            ));
        }
        let next = enabled.unwrap_or(true);
        self.state.set_raw(next);
        Ok(next)
    }
    #[napi(getter)]
    pub fn is_raw(&self) -> bool {
        self.state.is_raw()
    }
    #[napi]
    pub fn close(&self) -> Result<bool> {
        let registry = self.slot.prepared_registry();
        self.state.release(registry.as_deref())
    }
    fn spawn_task(
        &self,
        env: napi::sys::napi_env,
        params: Option<Unknown<'_>>,
        shape: ResultShape,
    ) -> Result<AsyncTask<StatementQueryTask>> {
        if self.state.is_closed() {
            return Err(reddb_error(
                "INVALID_ARGUMENT",
                "prepared statement is closed",
            ));
        }
        let bind_values = decode_js_params(env, params)?;
        Ok(AsyncTask::new(StatementQueryTask {
            slot: Arc::clone(&self.slot),
            state: Arc::clone(&self.state),
            params: bind_values,
            shape,
        }))
    }
    fn run_sync_with_shape<'env>(
        &self,
        env: napi::sys::napi_env,
        params: Option<Unknown<'_>>,
        shape: ResultShape,
    ) -> Result<Unknown<'env>> {
        with_sync_params(env, params, |values| {
            self.slot.with_open(|engine| {
                self.state
                    .with_fresh(&engine.runtime, &engine.prepared, |handle| {
                        if !handle.flags.session_scoped {
                            if !engine.tx_active() {
                                if matches!(shape, ResultShape::GetRaw | ResultShape::GetObject) {
                                    if let Some(row) = direct::try_sync_point_get(
                                        env,
                                        &engine.runtime,
                                        handle,
                                        values,
                                        shape == ResultShape::GetRaw,
                                        false,
                                    )? {
                                        return Ok(row);
                                    }
                                }
                                if let Some(page) = direct::try_sync_ordered_page(
                                    env,
                                    &engine.runtime,
                                    handle,
                                    values,
                                    shape,
                                )? {
                                    return Ok(page);
                                }
                            } else if matches!(shape, ResultShape::GetRaw | ResultShape::GetObject)
                                && !engine.rpc_tx_active.load(Ordering::Acquire)
                                && engine.sql_tx_active()
                            {
                                let fast = engine.with_sql_tx_non_session_op(|| {
                                    if engine.rpc_tx_active.load(Ordering::Acquire)
                                        || !engine.sql_tx_active()
                                    {
                                        return Ok(None);
                                    }
                                    direct::try_sync_point_get(
                                        env,
                                        &engine.runtime,
                                        handle,
                                        values,
                                        shape == ResultShape::GetRaw,
                                        true,
                                    )
                                })?;
                                if let Some(row) = fast {
                                    return Ok(row);
                                }
                            }
                        }
                        let outcome = engine.execute_handle(handle, values, shape)?;
                        outcome_to_napi_with_shape(env, outcome, shape)
                    })
            })
        })
    }
}

pub struct StatementQueryTask {
    slot: Arc<EngineSlot>,
    state: Arc<PreparedState>,
    params: Vec<Value>,
    shape: ResultShape,
}

impl<'task> ScopedTask<'task> for StatementQueryTask {
    type Output = DirectQueryOutcome;
    type JsValue = Unknown<'task>;
    fn compute(&mut self) -> Result<Self::Output> {
        self.slot
            .execute_prepared_state(&self.state, &self.params, self.shape)
    }
    fn resolve(&mut self, env: &'task Env, output: Self::Output) -> Result<Self::JsValue> {
        outcome_to_napi_with_shape(env.raw(), output, self.shape)
    }
}
