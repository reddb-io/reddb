mod json_rpc;
mod kv;
mod prepared;
#[cfg(not(target_family = "wasm"))]
mod stack;

use std::collections::HashMap;
use std::ffi::{c_char, c_int, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::ptr;
#[cfg(not(target_family = "wasm"))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use reddb_server::api::RedDBOptions;
use reddb_server::json::{self, Map as JsonMap, Value as JsonValue};
use reddb_server::rpc_stdio::EmbeddedRpcSession;
use reddb_server::runtime::mvcc::{current_connection_id, set_current_connection_id};
use reddb_server::runtime::query_request::{
    ParamValue, PreparedId, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use reddb_server::RedDBRuntime;
use reddb_types::Value;

#[cfg(target_os = "wasi")]
const _: () = {
    // Browser embedded WASM (`@reddb-io/browser` and docs playground) requires
    // `ai` (including `http-types` for `browser_rest`, plus `ASK` and
    // `AUTO EMBED`) and `geo-h3` (`H3_*` functions). Enforce both at compile
    // time so slim-feature refactors cannot silently drop them from WASI builds.
    let _ = reddb_server::ai::DEFAULT_OPENAI_EMBEDDING_MODEL;
    assert!(
        reddb_server::HAS_GEO_H3,
        "WASI reddb-io-ffi builds must enable reddb-server/geo-h3"
    );
};

pub use kv::{
    reddb_kv_close, reddb_kv_delete, reddb_kv_get, reddb_kv_open, reddb_kv_put_blob,
    reddb_kv_put_bool, reddb_kv_put_double, reddb_kv_put_int64, reddb_kv_put_null,
    reddb_kv_put_text, reddb_kv_value_blob, reddb_kv_value_bool, reddb_kv_value_double,
    reddb_kv_value_int64, reddb_kv_value_text, reddb_kv_value_type, reddb_kv_value_uint64,
    ReddbKvSlot,
};
pub use prepared::{
    reddb_prepare, reddb_stmt_affected_rows, reddb_stmt_bind_blob, reddb_stmt_bind_bool,
    reddb_stmt_bind_double, reddb_stmt_bind_int64, reddb_stmt_bind_null, reddb_stmt_bind_text,
    reddb_stmt_bind_uint64, reddb_stmt_clear_bindings, reddb_stmt_column_blob,
    reddb_stmt_column_bool, reddb_stmt_column_count, reddb_stmt_column_double,
    reddb_stmt_column_int64, reddb_stmt_column_name, reddb_stmt_column_text,
    reddb_stmt_column_type, reddb_stmt_column_uint64, reddb_stmt_finalize, reddb_stmt_param_count,
    reddb_stmt_reset, reddb_stmt_step, ReddbStmt, ReddbValueType, REDDB_DONE, REDDB_ROW,
};

use json_rpc::{
    error_rpc_response, ok_rpc_response, sql_has_user_placeholder, sql_is_definitely_read_only,
    sql_is_session_scoped, statement_type_may_mutate, tagged_summary_json,
};

const ABI_VERSION: u32 = 1;
const MAX_POOLED_RPC_SESSIONS: usize = 32;

#[repr(i32)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReddbStatus {
    Ok = 0,
    InvalidArgument = 1,
    OpenError = 2,
    CallError = 3,
    InternalError = 4,
}

#[derive(Clone)]
struct RpcPreparedMeta {
    sql: String,
    parameter_count: usize,
    uses_user_placeholders: bool,
    session_scoped_sql: bool,
}

pub(crate) struct OpenEngine {
    pub(crate) runtime: Arc<RedDBRuntime>,
    pub(crate) prepared: Arc<PreparedRegistry>,
    rpc_prepared: RwLock<HashMap<u64, RpcPreparedMeta>>,
    #[cfg(not(target_family = "wasm"))]
    rpc_prepared_stack_bytes: AtomicUsize,
    primary_session: Mutex<EmbeddedRpcSession>,
    session_pool: Mutex<Vec<EmbeddedRpcSession>>,
    sql_tx_conn_id: u64,
    sql_tx_active: AtomicBool,
    rpc_tx_active: AtomicBool,
    is_persistent: bool,
    needs_checkpoint: AtomicBool,
    closed: AtomicBool,
    #[cfg(not(target_family = "wasm"))]
    pub(crate) stack_pool: stack::SmallStackPool,
}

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

impl OpenEngine {
    fn open(path: Option<&str>) -> Result<Self, String> {
        let is_persistent = matches!(path, Some(p) if p != "tmp://");
        let existed_before_open = match path {
            Some(p) if p != "tmp://" => Path::new(p).exists(),
            _ => false,
        };
        let runtime = match path {
            Some("tmp://") => RedDBRuntime::in_memory().map_err(|error| error.to_string())?,
            Some(path) => {
                let options = RedDBOptions::embedded_single_file(path)
                    .map_err(|error| format!("open {path}: {error}"))?;
                #[cfg(target_os = "wasi")]
                let options =
                    options.with_durability_mode(reddb_server::api::DurabilityMode::Strict);
                RedDBRuntime::with_options(options)
                    .map_err(|error| format!("open {path}: {error}"))?
            }
            None => RedDBRuntime::memory_only().map_err(|error| error.to_string())?,
        };
        let has_pending_wal = is_persistent
            && runtime
                .db()
                .embedded_pending_wal_records()
                .is_some_and(|pending| pending > 0);
        let initial_dirty = is_persistent && (!existed_before_open || has_pending_wal);
        let runtime = Arc::new(runtime);
        let primary_session = EmbeddedRpcSession::new(Arc::clone(&runtime));
        let sql_tx_conn_id = primary_session.connection_id();
        Ok(Self {
            runtime,
            prepared: Arc::new(PreparedRegistry::new()),
            rpc_prepared: RwLock::new(HashMap::new()),
            #[cfg(not(target_family = "wasm"))]
            rpc_prepared_stack_bytes: AtomicUsize::new(0),
            primary_session: Mutex::new(primary_session),
            session_pool: Mutex::new(Vec::new()),
            sql_tx_conn_id,
            sql_tx_active: AtomicBool::new(false),
            rpc_tx_active: AtomicBool::new(false),
            is_persistent,
            needs_checkpoint: AtomicBool::new(initial_dirty),
            closed: AtomicBool::new(false),
            #[cfg(not(target_family = "wasm"))]
            stack_pool: stack::SmallStackPool::new(),
        })
    }
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    #[inline]
    pub(crate) fn sql_tx_active(&self) -> bool {
        self.sql_tx_active.load(Ordering::Acquire)
    }
    #[inline]
    fn rpc_tx_active(&self) -> bool {
        self.rpc_tx_active.load(Ordering::Acquire)
    }
    #[inline]
    pub(crate) fn tx_active(&self) -> bool {
        self.sql_tx_active() || self.rpc_tx_active()
    }
    #[inline]
    pub(crate) fn mark_dirty(&self) {
        if self.is_persistent && !self.needs_checkpoint.load(Ordering::Relaxed) {
            self.needs_checkpoint.store(true, Ordering::Release);
        }
    }
    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn fits_callers_stack(&self, text: &str) -> bool {
        stack::has_sufficient_stack(stack::MAX_STATEMENT_STACK_BYTES)
            || (!self.runtime.has_views()
                && stack::has_sufficient_stack(stack::statement_stack_bytes(text)))
    }
    pub(crate) fn with_sql_tx_connection<R>(
        &self,
        operation: impl FnOnce() -> Result<R, (ReddbStatus, String)>,
    ) -> Result<R, (ReddbStatus, String)> {
        let _guard = self.primary_session.lock().map_err(|_| {
            (
                ReddbStatus::InternalError,
                "embedded session lock is poisoned".to_string(),
            )
        })?;
        let _conn_guard = ConnIdGuard::install(self.sql_tx_conn_id);
        let result = operation();
        let active = self.runtime.connection_in_transaction(self.sql_tx_conn_id);
        self.sql_tx_active.store(active, Ordering::Release);
        result
    }
    fn take_pooled_session(&self) -> EmbeddedRpcSession {
        if let Ok(mut pool) = self.session_pool.lock() {
            if let Some(session) = pool.pop() {
                return session;
            }
        }
        EmbeddedRpcSession::new(Arc::clone(&self.runtime))
    }
    fn return_pooled_session(&self, session: EmbeddedRpcSession) {
        if let Ok(mut pool) = self.session_pool.lock() {
            if pool.len() < MAX_POOLED_RPC_SESSIONS {
                pool.push(session);
            }
        }
    }
    fn shutdown(&self) -> Result<(), String> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        if self.sql_tx_active.swap(false, Ordering::AcqRel) {
            if let Ok(_session) = self.primary_session.lock() {
                let _conn_guard = ConnIdGuard::install(self.sql_tx_conn_id);
                if self.runtime.connection_in_transaction(self.sql_tx_conn_id) {
                    let _ = self.runtime.execute_query("ROLLBACK");
                }
            }
        }
        if let Ok(mut pool) = self.session_pool.lock() {
            pool.clear();
        }
        let result = if self.is_persistent && self.needs_checkpoint.swap(false, Ordering::AcqRel) {
            let runtime = Arc::clone(&self.runtime);
            #[cfg(not(target_family = "wasm"))]
            let ckpt_result = stack::run_with_lifecycle_stack(move || {
                runtime
                    .checkpoint()
                    .map_err(|error| format!("checkpoint embedded database: {error}"))
            })?;
            #[cfg(target_family = "wasm")]
            let ckpt_result = runtime
                .checkpoint()
                .map_err(|error| format!("checkpoint embedded database: {error}"));
            if ckpt_result.is_ok() {
                self.runtime.db().mark_embedded_snapshot_clean_for_close();
            }
            ckpt_result
        } else {
            if self.is_persistent {
                self.runtime.db().mark_embedded_snapshot_clean_for_close();
            }
            Ok(())
        };
        #[cfg(not(target_family = "wasm"))]
        self.stack_pool.shutdown();
        result
    }
}

#[repr(C)]
pub struct ReddbHandle {
    engine: RwLock<Option<Arc<OpenEngine>>>,
}

impl ReddbHandle {
    pub(crate) fn get_engine(&self) -> Result<Arc<OpenEngine>, (ReddbStatus, String)> {
        let slot = self.engine.read().map_err(|_| {
            (
                ReddbStatus::InternalError,
                "embedded session lock is poisoned".to_string(),
            )
        })?;
        let engine = slot.as_ref().ok_or_else(|| {
            (
                ReddbStatus::CallError,
                "embedded database is closed".to_string(),
            )
        })?;
        if engine.is_closed() {
            return Err((
                ReddbStatus::CallError,
                "embedded database is closed".to_string(),
            ));
        }
        Ok(Arc::clone(engine))
    }
    fn shutdown(&self) -> Result<(), String> {
        let engine = {
            let mut slot = self
                .engine
                .write()
                .map_err(|_| "embedded session lock is poisoned".to_string())?;
            slot.take()
        };
        match engine {
            Some(engine) => engine.shutdown(),
            None => Ok(()),
        }
    }
}

impl Drop for ReddbHandle {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

pub(crate) fn write_error(out_error: *mut *mut c_char, message: impl AsRef<str>) {
    if out_error.is_null() {
        return;
    }
    let sanitized = message.as_ref().replace('\0', "");
    let value = CString::new(sanitized).expect("NUL bytes were replaced");
    unsafe { ptr::write(out_error, value.into_raw()) };
}

pub(crate) fn clear_output<T>(output: *mut *mut T) {
    if !output.is_null() {
        unsafe { ptr::write(output, ptr::null_mut()) };
    }
}

pub(crate) fn ffi_status(
    out_error: *mut *mut c_char,
    operation: impl FnOnce() -> Result<(), (ReddbStatus, String)>,
) -> ReddbStatus {
    clear_output(out_error);
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(())) => ReddbStatus::Ok,
        Ok(Err((status, message))) => {
            write_error(out_error, message);
            status
        }
        Err(_) => {
            write_error(out_error, "panic inside the embedded RedDB ABI");
            ReddbStatus::InternalError
        }
    }
}

fn write_string_output(
    output: *mut *mut c_char,
    value: String,
) -> Result<(), (ReddbStatus, String)> {
    let value = CString::new(value).map_err(|_| {
        (
            ReddbStatus::InternalError,
            "engine returned a string containing a NUL byte".to_string(),
        )
    })?;
    unsafe { ptr::write(output, value.into_raw()) };
    Ok(())
}

fn dispatch_rpc_call(handle: &ReddbHandle, request: &str) -> Result<String, (ReddbStatus, String)> {
    let engine = handle.get_engine()?;
    #[cfg(not(target_family = "wasm"))]
    if !(engine.fits_callers_stack(request)
        && stack::has_sufficient_stack(engine.rpc_prepared_stack_bytes.load(Ordering::Relaxed)))
    {
        let engine_cloned = Arc::clone(&engine);
        let request_owned = request.to_string();
        let (response, closed) = engine
            .stack_pool
            .run(stack::MAX_STATEMENT_STACK_BYTES, move || {
                dispatch_rpc_on_engine(&engine_cloned, &request_owned)
            })
            .map_err(|err| (ReddbStatus::InternalError, err))??;
        if closed {
            handle
                .shutdown()
                .map_err(|error| (ReddbStatus::CallError, error))?;
        }
        return Ok(response);
    }
    let (response, closed) = dispatch_rpc_on_engine(&engine, request)?;
    if closed {
        handle
            .shutdown()
            .map_err(|error| (ReddbStatus::CallError, error))?;
    }
    Ok(response)
}

fn dispatch_rpc_on_engine(
    engine: &Arc<OpenEngine>,
    request: &str,
) -> Result<(String, bool), (ReddbStatus, String)> {
    let Ok(parsed) = json::from_str::<JsonValue>(request) else {
        return run_on_primary_session(engine, request, true);
    };
    let id = parsed.get("id").cloned().unwrap_or(JsonValue::Null);
    let Some(method) = parsed.get("method").and_then(JsonValue::as_str) else {
        return run_on_primary_session(engine, request, false);
    };
    let params = parsed.get("params");
    match method {
        "prepare" => Ok((handle_rpc_prepare(engine, &id, params), false)),
        "execute_prepared" => Ok((handle_rpc_execute_prepared(engine, &id, params), false)),
        "version" | "health" => run_on_pooled_session(engine, request, false),
        "get" => {
            if engine.tx_active() {
                run_on_primary_session(engine, request, false)
            } else {
                run_on_pooled_session(engine, request, false)
            }
        }
        "query" => dispatch_rpc_query(engine, request, params),
        "insert" | "bulk_insert" | "delete" => {
            if engine.tx_active() {
                run_on_primary_session(engine, request, true)
            } else {
                run_on_pooled_session(engine, request, true)
            }
        }
        "checkpoint" => {
            let out = run_on_primary_session(engine, request, false)?;
            if !out.0.contains("\"error\"") {
                engine.needs_checkpoint.store(false, Ordering::Release);
            }
            Ok(out)
        }
        "tx.begin" => {
            let out = run_on_primary_session(engine, request, false)?;
            if !out.0.contains("\"error\"") {
                engine.rpc_tx_active.store(true, Ordering::Release);
            }
            Ok(out)
        }
        "tx.commit" => {
            let out = run_on_primary_session(engine, request, true)?;
            if !out.0.contains("\"error\"") {
                engine.rpc_tx_active.store(false, Ordering::Release);
            }
            Ok(out)
        }
        "tx.rollback" => {
            let out = run_on_primary_session(engine, request, false)?;
            if !out.0.contains("\"error\"") {
                engine.rpc_tx_active.store(false, Ordering::Release);
            }
            Ok(out)
        }
        "close" => run_on_primary_session(engine, request, false),
        "query.open" | "query.next" | "query.close" => {
            run_on_primary_session(engine, request, false)
        }
        _ => run_on_primary_session(engine, request, true),
    }
}

fn dispatch_rpc_query(
    engine: &Arc<OpenEngine>,
    request: &str,
    params: Option<&JsonValue>,
) -> Result<(String, bool), (ReddbStatus, String)> {
    let sql = params
        .and_then(|p| p.get("sql"))
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    let may_mutate = !sql_is_definitely_read_only(sql);
    let session_scoped = sql_is_session_scoped(sql);
    if engine.rpc_tx_active() {
        return run_on_primary_session(engine, request, may_mutate);
    }
    if session_scoped || engine.sql_tx_active() {
        let parsed_req = json::from_str::<JsonValue>(request).ok();
        let id = parsed_req
            .as_ref()
            .and_then(|v| v.get("id"))
            .cloned()
            .unwrap_or(JsonValue::Null);
        let result_format = params
            .and_then(|p| p.get("result_format"))
            .and_then(JsonValue::as_str);
        if result_format.is_none() && !sql.trim_start().to_ascii_uppercase().starts_with("ASK") {
            let response = engine.with_sql_tx_connection(|| {
                let bind_values = match decode_optional_params(params, "params") {
                    Ok(v) => v,
                    Err(msg) => return Ok(error_rpc_response(&id, "INVALID_PARAMS", &msg)),
                };
                let qr = QueryRequestExecutor::new(&engine.runtime, &engine.prepared)
                    .execute(QueryRequest::sql(sql, bind_values));
                Ok(match qr {
                    Ok(owned) => {
                        if statement_type_may_mutate(owned.statement_type) {
                            engine.mark_dirty();
                        }
                        ok_rpc_response(&id, tagged_summary_json(&owned))
                    }
                    Err(err) => {
                        let code =
                            if matches!(err, reddb_server::api::RedDBError::Validation { .. }) {
                                "INVALID_PARAMS"
                            } else {
                                "QUERY_ERROR"
                            };
                        error_rpc_response(&id, code, &err.to_string())
                    }
                })
            })?;
            return Ok((response, false));
        }
        return run_on_primary_session(engine, request, may_mutate);
    }
    run_on_pooled_session(engine, request, may_mutate)
}

fn handle_rpc_prepare(engine: &OpenEngine, id: &JsonValue, params: Option<&JsonValue>) -> String {
    let Some(sql) = params
        .and_then(|p| p.get("sql"))
        .and_then(JsonValue::as_str)
    else {
        return error_rpc_response(id, "INVALID_PARAMS", "missing 'sql' string");
    };
    let uses_user_placeholders = sql_has_user_placeholder(sql);
    let prepared = if uses_user_placeholders {
        engine.prepared.prepare(&engine.runtime, sql)
    } else {
        engine
            .prepared
            .prepare_auto_parameterized(&engine.runtime, sql)
    };
    let prepared = match prepared {
        Ok(p) => p,
        Err(error) => return error_rpc_response(id, "QUERY_ERROR", &error.to_string()),
    };
    let raw_id = prepared.id.into_raw();
    #[cfg(not(target_family = "wasm"))]
    engine
        .rpc_prepared_stack_bytes
        .fetch_max(stack::statement_stack_bytes(sql), Ordering::Relaxed);
    if let Ok(mut table) = engine.rpc_prepared.write() {
        table.insert(
            raw_id,
            RpcPreparedMeta {
                sql: sql.to_string(),
                parameter_count: prepared.parameter_count,
                uses_user_placeholders,
                session_scoped_sql: sql_is_session_scoped(sql),
            },
        );
    }
    let mut out = JsonMap::new();
    out.insert("prepared_id".to_string(), JsonValue::Number(raw_id as f64));
    out.insert(
        "parameter_count".to_string(),
        JsonValue::Number(prepared.parameter_count as f64),
    );
    ok_rpc_response(id, JsonValue::Object(out))
}

fn handle_rpc_execute_prepared(
    engine: &OpenEngine,
    id: &JsonValue,
    params: Option<&JsonValue>,
) -> String {
    let Some(raw_id) = params
        .and_then(|p| p.get("prepared_id"))
        .and_then(JsonValue::as_f64)
        .filter(|n| n.is_finite() && *n >= 0.0)
        .map(|n| {
            #[allow(clippy::cast_possible_truncation)]
            {
                n as u64
            }
        })
    else {
        return error_rpc_response(id, "INVALID_PARAMS", "missing 'prepared_id'");
    };
    let binds = match decode_optional_params(params, "binds") {
        Ok(v) => v,
        Err(msg) => return error_rpc_response(id, "INVALID_PARAMS", &msg),
    };
    let meta = engine
        .rpc_prepared
        .read()
        .ok()
        .and_then(|table| table.get(&raw_id).cloned());
    let Some(meta) = meta else {
        return error_rpc_response(id, "QUERY_ERROR", "prepared statement not found or expired");
    };
    enum RpcPreparedResult {
        Direct(Box<reddb_server::runtime::RuntimeQueryResult>),
        Owned(reddb_server::runtime::OwnedQueryResult),
    }
    let run = || {
        if meta.uses_user_placeholders && binds.len() == meta.parameter_count {
            let values: Vec<Value> = binds.into_iter().map(Value::from).collect();
            engine
                .runtime
                .execute_query_with_params(&meta.sql, &values)
                .map(|r| RpcPreparedResult::Direct(Box::new(r)))
        } else {
            QueryRequestExecutor::new(&engine.runtime, &engine.prepared)
                .execute(QueryRequest::prepared(PreparedId::from_raw(raw_id), binds))
                .map(RpcPreparedResult::Owned)
        }
    };
    let qr = if meta.session_scoped_sql || engine.tx_active() {
        match engine.with_sql_tx_connection(|| Ok(run())) {
            Ok(res) => res,
            Err((_, msg)) => return error_rpc_response(id, "INTERNAL_ERROR", &msg),
        }
    } else {
        run()
    };
    match qr {
        Ok(result) => {
            let result_ref: &reddb_server::runtime::RuntimeQueryResult = match &result {
                RpcPreparedResult::Direct(r) => r.as_ref(),
                RpcPreparedResult::Owned(r) => r,
            };
            if statement_type_may_mutate(result_ref.statement_type) {
                engine.mark_dirty();
            }
            ok_rpc_response(id, tagged_summary_json(result_ref))
        }
        Err(error) => {
            let code = if matches!(error, reddb_server::api::RedDBError::Validation { .. }) {
                "INVALID_PARAMS"
            } else {
                "QUERY_ERROR"
            };
            error_rpc_response(id, code, &error.to_string())
        }
    }
}

fn decode_optional_params(
    params: Option<&JsonValue>,
    field: &str,
) -> Result<Vec<ParamValue>, String> {
    let Some(raw) = params.and_then(|p| p.get(field)) else {
        return Ok(Vec::new());
    };
    let arr = raw
        .as_array()
        .ok_or_else(|| format!("'{field}' must be an array"))?;
    arr.iter().map(ParamValue::decode_json).collect()
}

fn run_on_pooled_session(
    engine: &OpenEngine,
    request: &str,
    may_mutate: bool,
) -> Result<(String, bool), (ReddbStatus, String)> {
    let mut session = engine.take_pooled_session();
    let (response, closed) = session.handle(request);
    engine.return_pooled_session(session);
    if may_mutate && !response.contains("\"error\"") {
        engine.mark_dirty();
    }
    Ok((response, closed))
}

fn run_on_primary_session(
    engine: &OpenEngine,
    request: &str,
    may_mutate: bool,
) -> Result<(String, bool), (ReddbStatus, String)> {
    let mut session = engine.primary_session.lock().map_err(|_| {
        (
            ReddbStatus::InternalError,
            "embedded session lock is poisoned".to_string(),
        )
    })?;
    let (response, closed) = session.handle(request);
    let active = engine
        .runtime
        .connection_in_transaction(engine.sql_tx_conn_id);
    engine.sql_tx_active.store(active, Ordering::Release);
    if may_mutate && !response.contains("\"error\"") {
        engine.mark_dirty();
    }
    Ok((response, closed))
}

#[no_mangle]
pub extern "C" fn reddb_abi_version() -> u32 {
    ABI_VERSION
}

#[no_mangle]
pub unsafe extern "C" fn reddb_open(
    path: *const c_char,
    out_handle: *mut *mut ReddbHandle,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_output(out_handle);
    ffi_status(out_error, || {
        if out_handle.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "out_handle must not be NULL".to_string(),
            ));
        }
        let path = if path.is_null() {
            None
        } else {
            let value = unsafe { CStr::from_ptr(path) }.to_str().map_err(|_| {
                (
                    ReddbStatus::InvalidArgument,
                    "database path must be valid UTF-8".to_string(),
                )
            })?;
            (!value.is_empty()).then_some(value.to_owned())
        };
        #[cfg(not(target_family = "wasm"))]
        let engine = stack::run_with_lifecycle_stack(move || OpenEngine::open(path.as_deref()))
            .map_err(|error| (ReddbStatus::OpenError, error))?
            .map_err(|error| (ReddbStatus::OpenError, error))?;
        #[cfg(target_family = "wasm")]
        let engine =
            OpenEngine::open(path.as_deref()).map_err(|error| (ReddbStatus::OpenError, error))?;
        let handle = Box::new(ReddbHandle {
            engine: RwLock::new(Some(Arc::new(engine))),
        });
        unsafe { ptr::write(out_handle, Box::into_raw(handle)) };
        Ok(())
    }) as c_int
}

#[no_mangle]
pub unsafe extern "C" fn reddb_call(
    handle: *mut ReddbHandle,
    request: *const c_char,
    out_response: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_output(out_response);
    ffi_status(out_error, || {
        if handle.is_null() || request.is_null() || out_response.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "handle, request, and out_response must not be NULL".to_string(),
            ));
        }
        let handle = unsafe { &*handle };
        let request = unsafe { CStr::from_ptr(request) }.to_str().map_err(|_| {
            (
                ReddbStatus::InvalidArgument,
                "request must be valid UTF-8".to_string(),
            )
        })?;
        let response = dispatch_rpc_call(handle, request)?;
        write_string_output(out_response, response)
    }) as c_int
}

#[no_mangle]
pub unsafe extern "C" fn reddb_invoke(
    handle: *mut ReddbHandle,
    method: *const c_char,
    params_json: *const c_char,
    out_result: *mut *mut c_char,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_output(out_result);
    ffi_status(out_error, || {
        if handle.is_null() || method.is_null() || params_json.is_null() || out_result.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "handle, method, params_json, and out_result must not be NULL".to_string(),
            ));
        }
        let handle = unsafe { &*handle };
        let method = unsafe { CStr::from_ptr(method) }.to_str().map_err(|_| {
            (
                ReddbStatus::InvalidArgument,
                "method must be valid UTF-8".to_string(),
            )
        })?;
        if method.is_empty() {
            return Err((
                ReddbStatus::InvalidArgument,
                "method must not be empty".to_string(),
            ));
        }
        let params_json = unsafe { CStr::from_ptr(params_json) }
            .to_str()
            .map_err(|_| {
                (
                    ReddbStatus::InvalidArgument,
                    "params_json must be valid UTF-8".to_string(),
                )
            })?;
        let params = json::from_str::<JsonValue>(params_json).map_err(|error| {
            (
                ReddbStatus::InvalidArgument,
                format!("params_json is not valid JSON: {error}"),
            )
        })?;
        let mut request = JsonMap::new();
        request.insert("jsonrpc".to_string(), JsonValue::String("2.0".into()));
        request.insert("id".to_string(), JsonValue::Integer(1));
        request.insert("method".to_string(), JsonValue::String(method.to_string()));
        request.insert("params".to_string(), params);
        let response = dispatch_rpc_call(handle, &JsonValue::Object(request).to_string_compact())?;
        let envelope = json::from_str::<JsonValue>(&response).map_err(|error| {
            (
                ReddbStatus::InternalError,
                format!("engine returned invalid JSON-RPC: {error}"),
            )
        })?;
        if let Some(error) = envelope.get("error") {
            if !matches!(error, JsonValue::Null) {
                return Err((ReddbStatus::CallError, error.to_string_compact()));
            }
        }
        let result = envelope.get("result").ok_or_else(|| {
            (
                ReddbStatus::InternalError,
                "engine JSON-RPC response has no result or error".to_string(),
            )
        })?;
        write_string_output(out_result, result.to_string_compact())
    }) as c_int
}

#[no_mangle]
pub unsafe extern "C" fn reddb_exec(
    handle: *mut ReddbHandle,
    sql: *const c_char,
    out_affected_rows: *mut u64,
    out_error: *mut *mut c_char,
) -> c_int {
    if !out_affected_rows.is_null() {
        unsafe { ptr::write(out_affected_rows, 0) };
    }
    ffi_status(out_error, || {
        if handle.is_null() || sql.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "handle and sql must not be NULL".to_string(),
            ));
        }
        let handle = unsafe { &*handle };
        let sql = unsafe { CStr::from_ptr(sql) }.to_str().map_err(|_| {
            (
                ReddbStatus::InvalidArgument,
                "sql must be valid UTF-8".to_string(),
            )
        })?;
        let engine = handle.get_engine()?;
        let exec_core = |eng: &OpenEngine, query: &str| -> Result<u64, (ReddbStatus, String)> {
            let run = || {
                eng.runtime
                    .execute_query(query)
                    .map_err(|error| (ReddbStatus::CallError, error.to_string()))
            };
            let qr = if sql_is_session_scoped(query) || eng.tx_active() {
                eng.with_sql_tx_connection(run)?
            } else {
                run()?
            };
            if statement_type_may_mutate(qr.statement_type) {
                eng.mark_dirty();
            }
            Ok(qr.affected_rows)
        };
        #[cfg(not(target_family = "wasm"))]
        let affected = if !engine.fits_callers_stack(sql) {
            let engine_cloned = Arc::clone(&engine);
            let sql_owned = sql.to_string();
            engine
                .stack_pool
                .run(stack::MAX_STATEMENT_STACK_BYTES, move || {
                    exec_core(&engine_cloned, &sql_owned)
                })
                .map_err(|err| (ReddbStatus::InternalError, err))??
        } else {
            exec_core(&engine, sql)?
        };
        #[cfg(target_family = "wasm")]
        let affected = exec_core(&engine, sql)?;
        if !out_affected_rows.is_null() {
            unsafe { ptr::write(out_affected_rows, affected) };
        }
        Ok(())
    }) as c_int
}

#[no_mangle]
pub unsafe extern "C" fn reddb_close(
    handle: *mut ReddbHandle,
    out_error: *mut *mut c_char,
) -> c_int {
    ffi_status(out_error, || {
        if handle.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "handle must not be NULL".to_string(),
            ));
        }
        let handle = unsafe { Box::from_raw(handle) };
        handle
            .shutdown()
            .map_err(|error| (ReddbStatus::CallError, error))
    }) as c_int
}

#[no_mangle]
pub unsafe extern "C" fn reddb_string_free(value: *mut c_char) {
    if !value.is_null() {
        drop(unsafe { CString::from_raw(value) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    unsafe fn call(handle: *mut ReddbHandle, request: &str) -> String {
        let request = CString::new(request).expect("");
        let mut response = ptr::null_mut();
        let mut error = ptr::null_mut();
        let status = unsafe { reddb_call(handle, request.as_ptr(), &mut response, &mut error) };
        assert_eq!(status, ReddbStatus::Ok as c_int, "{}", take(error));
        take(response)
    }
    unsafe fn invoke(handle: *mut ReddbHandle, method: &str, params: &str) -> String {
        let method = CString::new(method).expect("");
        let params = CString::new(params).expect("");
        let mut result = ptr::null_mut();
        let mut error = ptr::null_mut();
        let status = unsafe {
            reddb_invoke(
                handle,
                method.as_ptr(),
                params.as_ptr(),
                &mut result,
                &mut error,
            )
        };
        assert_eq!(status, ReddbStatus::Ok as c_int, "{}", take(error));
        take(result)
    }
    unsafe fn exec_sql(handle: *mut ReddbHandle, sql: &str) -> u64 {
        let sql = CString::new(sql).expect("");
        let mut affected = 0u64;
        let mut error = ptr::null_mut();
        let status = unsafe { reddb_exec(handle, sql.as_ptr(), &mut affected, &mut error) };
        assert_eq!(status, ReddbStatus::Ok as c_int, "{}", take(error));
        affected
    }
    unsafe fn prepare_sql(handle: *mut ReddbHandle, sql: &str) -> *mut ReddbStmt {
        let sql = CString::new(sql).expect("");
        let mut stmt = ptr::null_mut();
        let mut error = ptr::null_mut();
        let status = unsafe { reddb_prepare(handle, sql.as_ptr(), &mut stmt, &mut error) };
        assert_eq!(status, ReddbStatus::Ok as c_int, "{}", take(error));
        assert!(!stmt.is_null());
        stmt
    }
    fn take(value: *mut c_char) -> String {
        if value.is_null() {
            return String::new();
        }
        let result = unsafe { CStr::from_ptr(value) }
            .to_string_lossy()
            .into_owned();
        unsafe { reddb_string_free(value) };
        result
    }
    unsafe fn open(path: Option<&str>) -> *mut ReddbHandle {
        let path = path.map(|value| CString::new(value).expect(""));
        let mut handle = ptr::null_mut();
        let mut error = ptr::null_mut();
        let status = unsafe {
            reddb_open(
                path.as_ref().map_or(ptr::null(), |value| value.as_ptr()),
                &mut handle,
                &mut error,
            )
        };
        assert_eq!(status, ReddbStatus::Ok as c_int, "{}", take(error));
        handle
    }
    unsafe fn close(handle: *mut ReddbHandle) {
        let mut error = ptr::null_mut();
        let status = unsafe { reddb_close(handle, &mut error) };
        assert_eq!(status, ReddbStatus::Ok as c_int, "{}", take(error));
    }
    #[test]
    fn memory_session_uses_the_canonical_rpc_dispatcher() {
        unsafe {
            let handle = open(None);
            let created = call(
                handle,
                r#"{"jsonrpc":"2.0","id":1,"method":"query","params":{"sql":"CREATE TABLE ffi_items (id INTEGER, name TEXT)"}}"#,
            );
            assert!(created.contains(r#""id":1"#));
            let inserted = call(
                handle,
                r#"{"jsonrpc":"2.0","id":2,"method":"query","params":{"sql":"INSERT INTO ffi_items (id, name) VALUES (1, 'shared')"}}"#,
            );
            assert!(inserted.contains(r#""id":2"#));
            let selected = call(
                handle,
                r#"{"jsonrpc":"2.0","id":3,"method":"query","params":{"sql":"SELECT id, name FROM ffi_items"}}"#,
            );
            assert!(selected.contains("shared"));
            close(handle);
        }
    }
    #[test]
    fn small_stack_foreign_caller_dispatches_to_the_rust_worker() {
        let caller = thread::Builder::new()
            .name("foreign-runtime".to_string())
            .stack_size(256 * 1024)
            .spawn(|| unsafe {
                let handle = open(None);
                let result = invoke(handle, "query", r#"{"sql":"SELECT 1 AS one"}"#);
                assert!(result.contains(r#""one":1"#));
                close(handle);
            })
            .expect("");
        caller.join().expect("");
    }
    #[test]
    fn a_statement_that_needs_more_stack_leaves_the_callers_thread() {
        let engine = stack::run_with_lifecycle_stack(|| OpenEngine::open(None))
            .expect("")
            .expect("");
        let engine = Arc::new(engine);
        fn fits_below_4_mib(engine: &OpenEngine, text: &str) -> bool {
            if !stack::has_sufficient_stack(4 * 1024 * 1024) {
                return engine.fits_callers_stack(text);
            }
            let used = std::hint::black_box([0u8; 64 * 1024]);
            let fits = fits_below_4_mib(engine, text);
            std::hint::black_box(&used);
            fits
        }
        let fits = |text: String| {
            let engine = Arc::clone(&engine);
            thread::Builder::new()
                .stack_size(4 * 1024 * 1024)
                .spawn(move || fits_below_4_mib(&engine, &text))
                .expect("")
                .join()
                .expect("")
        };
        assert!(fits("SELECT id FROM t JOIN u ON t.id = u.id".into()));
        assert!(!fits(format!(
            "SELECT 1 FROM t{}",
            " Cross Join t".repeat(256)
        )));
        let runtime = Arc::clone(&engine.runtime);
        stack::run_with_lifecycle_stack(move || {
            for sql in [
                "CREATE TABLE t (id INTEGER)",
                "CREATE VIEW v AS SELECT id FROM t",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
        })
        .expect("");
        assert!(!fits("SELECT id FROM v".into()));
    }
    #[test]
    fn invoke_returns_the_unwrapped_result_and_structured_error() {
        unsafe {
            let handle = open(None);
            let result = invoke(handle, "query", r#"{"sql":"SELECT 1 AS one"}"#);
            assert!(result.contains(r#""one":1"#));
            let method = CString::new("query").expect("");
            let params = CString::new(r#"{"sql":"SELEKT invalid"}"#).expect("");
            let mut result = ptr::null_mut();
            let mut error = ptr::null_mut();
            let status = reddb_invoke(
                handle,
                method.as_ptr(),
                params.as_ptr(),
                &mut result,
                &mut error,
            );
            assert_eq!(status, ReddbStatus::CallError as c_int);
            assert!(result.is_null());
            let error = take(error);
            assert!(error.contains("QUERY_ERROR"));
            close(handle);
        }
    }
    #[test]
    fn opens_an_existing_paged_database() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("paged.rdb");
        let options = RedDBOptions::persistent(&path).with_bounded_disk_residency(true);
        drop(RedDBRuntime::with_options(options).expect(""));
        unsafe {
            let handle = open(Some(path.to_str().expect("")));
            close(handle);
        }
    }
    #[test]
    fn single_file_survives_close_and_reopen() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("ffi-contract.rdb");
        let path_text = path.to_string_lossy().into_owned();
        unsafe {
            let first = open(Some(&path_text));
            call(
                first,
                r#"{"jsonrpc":"2.0","id":1,"method":"query","params":{"sql":"CREATE TABLE ffi_persist (id INTEGER, name TEXT)"}}"#,
            );
            call(
                first,
                r#"{"jsonrpc":"2.0","id":2,"method":"query","params":{"sql":"INSERT INTO ffi_persist (id, name) VALUES (7, 'persisted')"}}"#,
            );
            close(first);
            let second = open(Some(&path_text));
            let selected = call(
                second,
                r#"{"jsonrpc":"2.0","id":3,"method":"query","params":{"sql":"SELECT id, name FROM ffi_persist"}}"#,
            );
            assert!(selected.contains("persisted"));
            close(second);
        }
        let artifacts = std::fs::read_dir(directory.path())
            .expect("")
            .map(|entry| entry.expect("").path())
            .collect::<Vec<_>>();
        assert_eq!(artifacts, [path]);
    }
    #[test]
    fn binary_prepared_statement_round_trips_all_types_and_transactions() {
        unsafe {
            let handle = open(None);
            exec_sql(
                handle,
                "CREATE TABLE typed_rows (id INTEGER PRIMARY KEY, ok BOOLEAN, score DOUBLE, label TEXT, raw BLOB)",
            );
            let st_ins = prepare_sql(
                handle,
                "INSERT INTO typed_rows (id, ok, score, label, raw) VALUES ($1, $2, $3, $4, $5)",
            );
            assert_eq!(reddb_stmt_param_count(st_ins), 5);
            exec_sql(handle, "BEGIN");
            let label = "hello-binary";
            let blob = [0xDEu8, 0xAD, 0xBE, 0xEF];
            assert_eq!(
                reddb_stmt_bind_int64(st_ins, 1, 42),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_bind_bool(st_ins, 2, 1), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_double(st_ins, 3, 3.25),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_bind_text(st_ins, 4, label.as_ptr().cast(), label.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_bind_blob(st_ins, 5, blob.as_ptr(), blob.len()),
                ReddbStatus::Ok as c_int
            );
            let mut err = ptr::null_mut();
            assert_eq!(
                reddb_stmt_step(st_ins, &mut err),
                REDDB_DONE,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_affected_rows(st_ins), 1);
            assert_eq!(reddb_stmt_reset(st_ins), ReddbStatus::Ok as c_int);
            assert_eq!(reddb_stmt_clear_bindings(st_ins), ReddbStatus::Ok as c_int);
            let label2 = CString::new("second-row").expect("");
            assert_eq!(
                reddb_stmt_bind_int64(st_ins, 1, 99),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_bind_bool(st_ins, 2, 0), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_double(st_ins, 3, -1.5),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_bind_text(st_ins, 4, label2.as_ptr(), usize::MAX),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_bind_null(st_ins, 5), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_step(st_ins, &mut err),
                REDDB_DONE,
                "{}",
                take(err)
            );
            exec_sql(handle, "COMMIT");
            reddb_stmt_finalize(st_ins);
            let st_sel = prepare_sql(
                handle,
                "SELECT id, ok, score, label, raw FROM typed_rows WHERE id = $1",
            );
            assert_eq!(reddb_stmt_param_count(st_sel), 1);
            assert_eq!(
                reddb_stmt_bind_int64(st_sel, 1, 42),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(st_sel, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_column_count(st_sel), 5);
            assert_eq!(
                reddb_stmt_column_type(st_sel, 0),
                ReddbValueType::Int64 as c_int
            );
            assert_eq!(reddb_stmt_column_int64(st_sel, 0), 42);
            assert_eq!(reddb_stmt_column_bool(st_sel, 1), 1);
            assert!((reddb_stmt_column_double(st_sel, 2) - 3.25).abs() < 1e-9);
            let mut text_len = 0usize;
            let text_ptr = reddb_stmt_column_text(st_sel, 3, &mut text_len);
            assert!(!text_ptr.is_null());
            let borrowed_text =
                std::str::from_utf8(std::slice::from_raw_parts(text_ptr.cast::<u8>(), text_len))
                    .expect("");
            assert_eq!(borrowed_text, "hello-binary");
            let mut blob_len = 0usize;
            let blob_ptr = reddb_stmt_column_blob(st_sel, 4, &mut blob_len);
            assert!(!blob_ptr.is_null());
            assert_eq!(std::slice::from_raw_parts(blob_ptr, blob_len), &blob);
            assert_eq!(
                reddb_stmt_step(st_sel, &mut err),
                REDDB_DONE,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_reset(st_sel), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_int64(st_sel, 1, 99),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(st_sel, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_column_int64(st_sel, 0), 99);
            assert_eq!(reddb_stmt_column_bool(st_sel, 1), 0);
            assert_eq!(
                reddb_stmt_column_type(st_sel, 4),
                ReddbValueType::Null as c_int
            );
            assert!(reddb_stmt_column_blob(st_sel, 4, &mut blob_len).is_null());
            assert_eq!(blob_len, 0);
            reddb_stmt_finalize(st_sel);
            close(handle);
        }
    }
    #[test]
    fn concurrent_threads_share_one_handle_for_binary_prepared_and_rpc_calls() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("concurrent.rdb");
        let path_text = path.to_string_lossy().into_owned();
        unsafe {
            let handle = open(Some(&path_text));
            exec_sql(
                handle,
                "CREATE TABLE conc_bench (id INTEGER PRIMARY KEY, val INTEGER, payload TEXT)",
            );
            let handle_addr = handle as usize;
            let writers: Vec<_> = (0..8usize)
                .map(|tid| {
                    thread::spawn(move || {
                        let h = handle_addr as *mut ReddbHandle;
                        let st = prepare_sql(
                            h,
                            "INSERT INTO conc_bench (id, val, payload) VALUES ($1, $2, $3)",
                        );
                        let payload = format!("worker-{tid}-payload");
                        for i in 0..25i64 {
                            let id = (tid as i64) * 100 + i + 1;
                            assert_eq!(reddb_stmt_reset(st), ReddbStatus::Ok as c_int);
                            assert_eq!(reddb_stmt_bind_int64(st, 1, id), ReddbStatus::Ok as c_int);
                            assert_eq!(
                                reddb_stmt_bind_int64(st, 2, id * 3),
                                ReddbStatus::Ok as c_int
                            );
                            assert_eq!(
                                reddb_stmt_bind_text(st, 3, payload.as_ptr().cast(), payload.len()),
                                ReddbStatus::Ok as c_int
                            );
                            let mut err = ptr::null_mut();
                            assert_eq!(reddb_stmt_step(st, &mut err), REDDB_DONE, "{}", take(err));
                        }
                        reddb_stmt_finalize(st);
                    })
                })
                .collect();
            for w in writers {
                w.join().expect("");
            }
            let prep_resp = call(
                handle,
                r#"{"jsonrpc":"2.0","id":1,"method":"prepare","params":{"sql":"SELECT id, val, payload FROM conc_bench WHERE id = $1"}}"#,
            );
            let prep_json = json::from_str::<JsonValue>(&prep_resp).expect("");
            let rpc_prep_id = prep_json
                .get("result")
                .and_then(|r| r.get("prepared_id"))
                .and_then(JsonValue::as_f64)
                .map(|n| {
                    #[allow(clippy::cast_possible_truncation)]
                    {
                        n as u64
                    }
                })
                .expect("");
            assert!(rpc_prep_id >= 1);
            let readers: Vec<_> = (0..8usize)
                .map(|tid| {
                    thread::spawn(move || {
                        let h = handle_addr as *mut ReddbHandle;
                        if tid < 4 {
                            let st = prepare_sql(
                                h,
                                "SELECT id, val, payload FROM conc_bench WHERE id = $1",
                            );
                            for i in 0..25i64 {
                                let id = (tid as i64) * 100 + i + 1;
                                assert_eq!(reddb_stmt_reset(st), ReddbStatus::Ok as c_int);
                                assert_eq!(
                                    reddb_stmt_bind_int64(st, 1, id),
                                    ReddbStatus::Ok as c_int
                                );
                                let mut err = ptr::null_mut();
                                assert_eq!(
                                    reddb_stmt_step(st, &mut err),
                                    REDDB_ROW,
                                    "{}",
                                    take(err)
                                );
                                assert_eq!(reddb_stmt_column_int64(st, 0), id);
                                assert_eq!(reddb_stmt_column_int64(st, 1), id * 3);
                            }
                            reddb_stmt_finalize(st);
                        } else {
                            for i in 0..25i64 {
                                let id = (tid as i64) * 100 + i + 1;
                                let req = format!(
                                    r#"{{"jsonrpc":"2.0","id":1,"method":"execute_prepared","params":{{"prepared_id":{rpc_prep_id},"binds":[{id}]}}}}"#
                                );
                                let resp = call(h, &req);
                                assert!(resp.contains(&format!("worker-{tid}-payload")));
                            }
                        }
                    })
                })
                .collect();
            for r in readers {
                r.join().expect("");
            }
            let st_cnt = prepare_sql(handle, "SELECT COUNT(*) AS n FROM conc_bench");
            let mut err = ptr::null_mut();
            assert_eq!(
                reddb_stmt_step(st_cnt, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_column_int64(st_cnt, 0), 200);
            reddb_stmt_finalize(st_cnt);
            close(handle);
        }
    }
    #[test]
    fn clean_readonly_reopen_leaves_file_untouched_and_preserves_data() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("clean-reopen.rdb");
        let path_text = path.to_string_lossy().into_owned();
        unsafe {
            let h1 = open(Some(&path_text));
            exec_sql(
                h1,
                "CREATE TABLE ro_check (id INTEGER PRIMARY KEY, name TEXT)",
            );
            exec_sql(h1, "INSERT INTO ro_check (id, name) VALUES (1, 'alpha')");
            close(h1);
            let bytes_after_write = std::fs::read(&path).expect("");
            let h2 = open(Some(&path_text));
            let st = prepare_sql(h2, "SELECT COUNT(*) AS n FROM ro_check");
            let mut err = ptr::null_mut();
            assert_eq!(reddb_stmt_step(st, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(st, 0), 1);
            reddb_stmt_finalize(st);
            close(h2);
            let bytes_after_ro = std::fs::read(&path).expect("");
            assert_eq!(bytes_after_ro, bytes_after_write);
        }
    }
    #[test]
    fn concurrent_small_stack_callers_execute_in_parallel_without_overflow() {
        unsafe {
            let handle = open(None);
            exec_sql(
                handle,
                "CREATE TABLE tiny_stack (id INTEGER PRIMARY KEY, label TEXT)",
            );
            for i in 1..=20i64 {
                exec_sql(
                    handle,
                    &format!("INSERT INTO tiny_stack (id, label) VALUES ({i}, 'row-{i}')"),
                );
            }
            let handle_addr = handle as usize;
            let threads: Vec<_> = (0..4usize)
                .map(|tid| {
                    thread::Builder::new()
                        .name(format!("tiny-{tid}"))
                        .stack_size(256 * 1024)
                        .spawn(move || {
                            let h = handle_addr as *mut ReddbHandle;
                            let st =
                                prepare_sql(h, "SELECT id, label FROM tiny_stack WHERE id = $1");
                            for k in 1..=20i64 {
                                assert_eq!(reddb_stmt_reset(st), ReddbStatus::Ok as c_int);
                                assert_eq!(
                                    reddb_stmt_bind_int64(st, 1, k),
                                    ReddbStatus::Ok as c_int
                                );
                                let mut err = ptr::null_mut();
                                assert_eq!(
                                    reddb_stmt_step(st, &mut err),
                                    REDDB_ROW,
                                    "{}",
                                    take(err)
                                );
                                assert_eq!(reddb_stmt_column_int64(st, 0), k);
                            }
                            reddb_stmt_finalize(st);
                            let res = invoke(
                                h,
                                "query",
                                r#"{"sql":"SELECT COUNT(*) AS n FROM tiny_stack"}"#,
                            );
                            assert!(res.contains("20"));
                        })
                        .expect("")
                })
                .collect();
            for t in threads {
                t.join().expect("");
            }
            close(handle);
        }
    }
    #[test]
    fn rpc_transactions_cursors_close_and_ddl_reprepare_stay_intact() {
        unsafe {
            let handle = open(None);
            exec_sql(
                handle,
                "CREATE TABLE tx_cur (id INTEGER PRIMARY KEY, grp INTEGER, v INTEGER)",
            );
            let _ = invoke(handle, "tx.begin", "{}");
            let _ = invoke(
                handle,
                "insert",
                r#"{"collection":"tx_cur","payload":{"id":1,"grp":1,"v":10}}"#,
            );
            let _ = invoke(handle, "tx.rollback", "{}");
            let _ = invoke(handle, "tx.begin", "{}");
            let _ = invoke(
                handle,
                "insert",
                r#"{"collection":"tx_cur","payload":{"id":1,"grp":1,"v":10}}"#,
            );
            let _ = invoke(
                handle,
                "insert",
                r#"{"collection":"tx_cur","payload":{"id":2,"grp":1,"v":20}}"#,
            );
            let _ = invoke(
                handle,
                "insert",
                r#"{"collection":"tx_cur","payload":{"id":3,"grp":2,"v":30}}"#,
            );
            let _ = invoke(handle, "tx.commit", "{}");
            let opened = invoke(
                handle,
                "query.open",
                r#"{"sql":"SELECT id FROM tx_cur ORDER BY id"}"#,
            );
            let opened_json = json::from_str::<JsonValue>(&opened).expect("");
            #[allow(clippy::cast_possible_truncation)]
            let cid = opened_json["cursor_id"].as_f64().expect("") as u64;
            let page1 = invoke(
                handle,
                "query.next",
                &format!(r#"{{"cursor_id":{cid},"batch_size":2}}"#),
            );
            assert!(page1.contains(r#""done":false"#));
            let _ = invoke(handle, "query.close", &format!(r#"{{"cursor_id":{cid}}}"#));
            let st_grp = prepare_sql(
                handle,
                "SELECT grp, COUNT(*) AS n, SUM(v) AS total FROM tx_cur GROUP BY grp ORDER BY grp",
            );
            let mut err = ptr::null_mut();
            assert_eq!(
                reddb_stmt_step(st_grp, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_column_int64(st_grp, 0), 1);
            assert_eq!(reddb_stmt_column_int64(st_grp, 1), 2);
            assert_eq!(reddb_stmt_column_int64(st_grp, 2), 30);
            assert_eq!(
                reddb_stmt_step(st_grp, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_column_int64(st_grp, 0), 2);
            assert_eq!(reddb_stmt_column_int64(st_grp, 1), 1);
            assert_eq!(reddb_stmt_column_int64(st_grp, 2), 30);
            assert_eq!(
                reddb_stmt_step(st_grp, &mut err),
                REDDB_DONE,
                "{}",
                take(err)
            );
            exec_sql(handle, "CREATE TABLE other_tbl (x INTEGER)");
            assert_eq!(reddb_stmt_reset(st_grp), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_step(st_grp, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_column_int64(st_grp, 0), 1);
            let st_auto = prepare_sql(handle, "SELECT v FROM tx_cur WHERE id = 1");
            assert_eq!(reddb_stmt_param_count(st_auto), 1);
            assert_eq!(
                reddb_stmt_bind_int64(st_auto, 1, 3),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(st_auto, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_column_int64(st_auto, 0), 30);
            let closed = call(
                handle,
                r#"{"jsonrpc":"2.0","id":9,"method":"close","params":{}}"#,
            );
            assert!(closed.contains("__close__"));
            assert_eq!(reddb_stmt_reset(st_auto), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_step(st_auto, &mut err),
                ReddbStatus::CallError as c_int
            );
            assert!(take(err).contains("closed"));
            reddb_stmt_finalize(st_auto);
            reddb_stmt_finalize(st_grp);
            close(handle);
        }
    }
    #[test]
    fn sql_begin_unifies_with_sync_row_and_primary_session_methods() {
        unsafe {
            let handle = open(None);
            exec_sql(
                handle,
                "CREATE TABLE note_drafts (id TEXT PRIMARY KEY, base_rev TEXT, revision TEXT, body TEXT)",
            );
            let sync_req = r#"{"jsonrpc":"2.0","id":20,"method":"sync.row.v1","params":{"drafts":"note_drafts","id":"one","draft":null,"server":{"id":"one","revision":"v1","body":"original"}}}"#;
            let ok_sync = call(handle, sync_req);
            assert!(ok_sync.contains("\"synced\""));
            let begin_resp = call(
                handle,
                r#"{"jsonrpc":"2.0","id":21,"method":"query","params":{"sql":"BEGIN"}}"#,
            );
            assert!(!begin_resp.contains("\"error\""));
            let rejected = call(handle, sync_req);
            assert!(rejected.contains("\"error\"") && rejected.contains("autocommit"));
            exec_sql(
                handle,
                "UPDATE note_drafts SET body = 'uncommitted' WHERE id = 'one'",
            );
            let in_tx = call(
                handle,
                r#"{"jsonrpc":"2.0","id":22,"method":"query","params":{"sql":"SELECT body FROM note_drafts WHERE id = 'one'"}}"#,
            );
            assert!(in_tx.contains("uncommitted"));
            let rb_resp = call(
                handle,
                r#"{"jsonrpc":"2.0","id":23,"method":"query","params":{"sql":"ROLLBACK"}}"#,
            );
            assert!(!rb_resp.contains("\"error\""));
            let after_rb = call(
                handle,
                r#"{"jsonrpc":"2.0","id":24,"method":"query","params":{"sql":"SELECT body FROM note_drafts WHERE id = 'one'"}}"#,
            );
            assert!(after_rb.contains("original"));
            exec_sql(handle, "BEGIN");
            let rejected_exec = call(handle, sync_req);
            assert!(rejected_exec.contains("\"error\"") && rejected_exec.contains("autocommit"));
            exec_sql(handle, "ROLLBACK");
            let after_sync = call(
                handle,
                r#"{"jsonrpc":"2.0","id":25,"method":"sync.row.v1","params":{"drafts":"note_drafts","id":"one","draft":{"id":"one","base_rev":"v1","revision":"v1","body":"original"},"server":{"id":"one","revision":"v1","body":"original"}}}"#,
            );
            assert!(after_sync.contains("\"synced\""));
            close(handle);
        }
    }
    #[test]
    fn b72a_ffi_txn_100x_prepared_insert_hits_fast_path_and_persists() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("b72a-ffi-txn.rdb");
        let path_text = path.to_string_lossy().into_owned();
        unsafe {
            let h1 = open(Some(&path_text));
            exec_sql(
                h1,
                "CREATE TABLE bench_tx (id INTEGER PRIMARY KEY, tag TEXT NOT NULL, val TEXT, n INTEGER NOT NULL)",
            );
            let stmt = prepare_sql(
                h1,
                "INSERT INTO bench_tx (id, tag, val, n) VALUES ($1, $2, $3, $4)",
            );
            assert_eq!(reddb_stmt_param_count(stmt), 4);
            exec_sql(h1, "BEGIN");
            for i in 1..=100i64 {
                let k = format!("key-{i:03}");
                let v = format!("val-{i:03}");
                assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
                assert_eq!(reddb_stmt_bind_int64(stmt, 1, i), ReddbStatus::Ok as c_int);
                assert_eq!(
                    reddb_stmt_bind_text(stmt, 2, k.as_ptr().cast::<c_char>(), k.len()),
                    ReddbStatus::Ok as c_int
                );
                assert_eq!(
                    reddb_stmt_bind_text(stmt, 3, v.as_ptr().cast::<c_char>(), v.len()),
                    ReddbStatus::Ok as c_int
                );
                assert_eq!(
                    reddb_stmt_bind_int64(stmt, 4, i * 7),
                    ReddbStatus::Ok as c_int
                );
                let mut err = ptr::null_mut();
                assert_eq!(
                    reddb_stmt_step(stmt, &mut err),
                    REDDB_DONE,
                    "{i} {}",
                    take(err)
                );
                assert_eq!(reddb_stmt_affected_rows(stmt), 1);
            }
            assert_eq!((&*stmt).fast_insert_hit_counts(), (100, 100));
            let ryw = prepare_sql(h1, "SELECT tag, n FROM bench_tx WHERE id = $1");
            assert_eq!(reddb_stmt_bind_int64(ryw, 1, 73), ReddbStatus::Ok as c_int);
            let mut err = ptr::null_mut();
            assert_eq!(reddb_stmt_step(ryw, &mut err), REDDB_ROW, "{}", take(err));
            let mut k_len = 0usize;
            let k_ptr = reddb_stmt_column_text(ryw, 0, &mut k_len);
            let k_str = std::str::from_utf8(std::slice::from_raw_parts(k_ptr.cast::<u8>(), k_len))
                .expect("");
            assert_eq!(k_str, "key-073");
            assert_eq!(reddb_stmt_column_int64(ryw, 1), 73 * 7);
            reddb_stmt_finalize(ryw);
            exec_sql(h1, "COMMIT");
            reddb_stmt_finalize(stmt);
            close(h1);
            let h2 = open(Some(&path_text));
            let cnt = prepare_sql(h2, "SELECT COUNT(*) AS c, SUM(n) AS s FROM bench_tx");
            assert_eq!(reddb_stmt_step(cnt, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(cnt, 0), 100);
            assert_eq!(reddb_stmt_column_int64(cnt, 1), 5050 * 7);
            reddb_stmt_finalize(cnt);
            let stmt2 = prepare_sql(
                h2,
                "INSERT INTO bench_tx (id, tag, val, n) VALUES ($1, $2, $3, $4)",
            );
            exec_sql(h2, "BEGIN");
            for i in 101..=150i64 {
                let k = format!("reopen-{i}");
                let v = format!("v-{i}");
                assert_eq!(reddb_stmt_reset(stmt2), ReddbStatus::Ok as c_int);
                assert_eq!(reddb_stmt_bind_int64(stmt2, 1, i), ReddbStatus::Ok as c_int);
                assert_eq!(
                    reddb_stmt_bind_text(stmt2, 2, k.as_ptr().cast::<c_char>(), k.len()),
                    ReddbStatus::Ok as c_int
                );
                assert_eq!(
                    reddb_stmt_bind_text(stmt2, 3, v.as_ptr().cast::<c_char>(), v.len()),
                    ReddbStatus::Ok as c_int
                );
                assert_eq!(reddb_stmt_bind_int64(stmt2, 4, i), ReddbStatus::Ok as c_int);
                assert_eq!(
                    reddb_stmt_step(stmt2, &mut err),
                    REDDB_DONE,
                    "{}",
                    take(err)
                );
            }
            assert_eq!((&*stmt2).fast_insert_hit_counts(), (50, 50));
            exec_sql(h2, "COMMIT");
            let cnt2 = prepare_sql(h2, "SELECT COUNT(*) AS c FROM bench_tx");
            assert_eq!(reddb_stmt_step(cnt2, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(cnt2, 0), 150);
            reddb_stmt_finalize(cnt2);
            reddb_stmt_finalize(stmt2);
            close(h2);
        }
    }
    #[test]
    fn b72a_ffi_txn_conflict_rollback_schema_invalidation_and_readonly() {
        unsafe {
            let handle = open(None);
            exec_sql(
                handle,
                "CREATE TABLE guard_tx (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
            );
            let stmt = prepare_sql(handle, "INSERT INTO guard_tx (id, label) VALUES ($1, $2)");
            exec_sql(handle, "BEGIN");
            let mut err = ptr::null_mut();
            for i in 1..=49i64 {
                let label = format!("lbl-{i}");
                assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
                assert_eq!(reddb_stmt_bind_int64(stmt, 1, i), ReddbStatus::Ok as c_int);
                assert_eq!(
                    reddb_stmt_bind_text(stmt, 2, label.as_ptr().cast::<c_char>(), label.len()),
                    ReddbStatus::Ok as c_int
                );
                assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_DONE, "{}", take(err));
            }
            let dup = "dup-10";
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(reddb_stmt_bind_int64(stmt, 1, 10), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 2, dup.as_ptr().cast::<c_char>(), dup.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(stmt, &mut err),
                ReddbStatus::CallError as c_int
            );
            let err_msg = take(err);
            assert!(
                err_msg.to_ascii_lowercase().contains("unique")
                    || err_msg.to_ascii_lowercase().contains("primary")
                    || err_msg.to_ascii_lowercase().contains("duplicate")
            );
            assert_eq!((&*stmt).fast_insert_hit_counts(), (49, 49));
            let mid = prepare_sql(handle, "SELECT COUNT(*) AS n FROM guard_tx");
            assert_eq!(reddb_stmt_step(mid, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(mid, 0), 49);
            reddb_stmt_finalize(mid);
            exec_sql(handle, "ROLLBACK");
            let after_rb = prepare_sql(handle, "SELECT COUNT(*) AS n FROM guard_tx");
            assert_eq!(
                reddb_stmt_step(after_rb, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_column_int64(after_rb, 0), 0);
            reddb_stmt_finalize(after_rb);
            exec_sql(handle, "BEGIN READ ONLY");
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(reddb_stmt_bind_int64(stmt, 1, 1), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 2, dup.as_ptr().cast::<c_char>(), dup.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(stmt, &mut err),
                ReddbStatus::CallError as c_int
            );
            let ro_msg = take(err);
            assert!(ro_msg.to_ascii_lowercase().contains("read-only"));
            exec_sql(handle, "ROLLBACK");
            exec_sql(
                handle,
                "ALTER TABLE guard_tx ADD COLUMN extra INTEGER DEFAULT 77",
            );
            exec_sql(handle, "BEGIN");
            let after_alter = "after-alter";
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(reddb_stmt_bind_int64(stmt, 1, 1), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(
                    stmt,
                    2,
                    after_alter.as_ptr().cast::<c_char>(),
                    after_alter.len()
                ),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_DONE, "{}", take(err));
            assert_eq!((&*stmt).fast_insert_hit_counts(), (50, 50));
            exec_sql(handle, "COMMIT");
            let check_extra = prepare_sql(handle, "SELECT extra FROM guard_tx WHERE id = $1");
            assert_eq!(
                reddb_stmt_bind_int64(check_extra, 1, 1),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(check_extra, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_column_int64(check_extra, 0), 77);
            reddb_stmt_finalize(check_extra);
            exec_sql(handle, "DROP TABLE guard_tx");
            exec_sql(
                handle,
                "CREATE TABLE guard_tx (id INTEGER PRIMARY KEY, label INTEGER NOT NULL)",
            );
            exec_sql(handle, "BEGIN");
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(reddb_stmt_bind_int64(stmt, 1, 5), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(
                    stmt,
                    2,
                    after_alter.as_ptr().cast::<c_char>(),
                    after_alter.len()
                ),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(stmt, &mut err),
                ReddbStatus::CallError as c_int
            );
            let _ = take(err);
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(reddb_stmt_bind_int64(stmt, 1, 5), ReddbStatus::Ok as c_int);
            assert_eq!(reddb_stmt_bind_int64(stmt, 2, 99), ReddbStatus::Ok as c_int);
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_DONE, "{}", take(err));
            assert_eq!((&*stmt).fast_insert_hit_counts(), (51, 51));
            exec_sql(handle, "COMMIT");
            let check = prepare_sql(handle, "SELECT label FROM guard_tx WHERE id = $1");
            assert_eq!(reddb_stmt_bind_int64(check, 1, 5), ReddbStatus::Ok as c_int);
            assert_eq!(reddb_stmt_step(check, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(check, 0), 99);
            reddb_stmt_finalize(check);
            reddb_stmt_finalize(stmt);
            close(handle);
        }
    }
    unsafe fn stmt_col_text(stmt: *const ReddbStmt, col: u32) -> String {
        let mut len = 0usize;
        let ptr = reddb_stmt_column_text(stmt, col, &mut len);
        assert!(!ptr.is_null());
        std::str::from_utf8(std::slice::from_raw_parts(ptr.cast::<u8>(), len))
            .expect("")
            .to_string()
    }
    unsafe fn stmt_col_name(stmt: *const ReddbStmt, col: u32) -> String {
        let mut len = 0usize;
        let ptr = reddb_stmt_column_name(stmt, col, &mut len);
        assert!(!ptr.is_null());
        std::str::from_utf8(std::slice::from_raw_parts(ptr.cast::<u8>(), len))
            .expect("")
            .to_string()
    }
    #[test]
    #[allow(clippy::too_many_lines)]
    fn b80a_embedded_doc_prepared_select_hits_fast_path_and_matches_full_sql() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("b80a-doc-fast-select.rdb");
        let path_text = path.to_string_lossy().into_owned();
        unsafe {
            let h1 = open(Some(&path_text));
            exec_sql(h1, "CREATE DOCUMENT docs");
            exec_sql(
                h1,
                "CREATE INDEX idx_docs_doc_id ON docs (doc_id) USING HASH",
            );
            let pre_stmt = prepare_sql(
                h1,
                "SELECT doc_id, region, score, amount, meta.tier, note FROM docs WHERE doc_id = $1",
            );
            assert_eq!(reddb_stmt_param_count(pre_stmt), 1);
            let regions = ["us-east", "eu-west", "ap-south", "sa-east"];
            let tiers = ["gold", "silver", "bronze"];
            exec_sql(h1, "BEGIN");
            for i in 1..=200i64 {
                let doc_id = format!("doc-{i:04}");
                let idx = usize::try_from(i).expect("");
                let region = regions[idx % regions.len()];
                let tier = tiers[idx % tiers.len()];
                let score = i * 3;
                let amount = (i as f64) * 1.25;
                let note_part = if i % 2 == 0 {
                    format!(r#","note":"memo-{i}""#)
                } else {
                    String::new()
                };
                let sql = format!(
                    r#"INSERT INTO docs DOCUMENT VALUES ({{"doc_id":"{doc_id}","region":"{region}","score":{score},"amount":{amount:.2},"active":true,"meta":{{"tier":"{tier}"}}{note_part}}})"#
                );
                exec_sql(h1, &sql);
            }
            exec_sql(h1, "COMMIT");
            let mut err = ptr::null_mut();
            for i in [1i64, 2, 42, 99, 200] {
                let key = format!("doc-{i:04}");
                assert_eq!(reddb_stmt_reset(pre_stmt), ReddbStatus::Ok as c_int);
                assert_eq!(
                    reddb_stmt_bind_text(pre_stmt, 1, key.as_ptr().cast::<c_char>(), key.len()),
                    ReddbStatus::Ok as c_int
                );
                assert_eq!(
                    reddb_stmt_step(pre_stmt, &mut err),
                    REDDB_ROW,
                    "{key} {}",
                    take(err)
                );
                assert_eq!(reddb_stmt_column_count(pre_stmt), 6);
                assert_eq!(stmt_col_name(pre_stmt, 0), "doc_id");
                assert_eq!(stmt_col_name(pre_stmt, 1), "region");
                assert_eq!(stmt_col_name(pre_stmt, 2), "score");
                assert_eq!(stmt_col_name(pre_stmt, 3), "amount");
                assert_eq!(stmt_col_name(pre_stmt, 4), "meta.tier");
                assert_eq!(stmt_col_name(pre_stmt, 5), "note");
                assert_eq!(stmt_col_text(pre_stmt, 0), key);
                assert_eq!(
                    stmt_col_text(pre_stmt, 1),
                    regions[usize::try_from(i).expect("") % regions.len()]
                );
                assert_eq!(reddb_stmt_column_int64(pre_stmt, 2), i * 3);
                assert!((reddb_stmt_column_double(pre_stmt, 3) - (i as f64) * 1.25).abs() < 1e-6);
                assert_eq!(
                    stmt_col_text(pre_stmt, 4),
                    tiers[usize::try_from(i).expect("") % tiers.len()]
                );
                if i % 2 == 0 {
                    assert_eq!(
                        reddb_stmt_column_type(pre_stmt, 5),
                        ReddbValueType::Text as c_int
                    );
                    assert_eq!(stmt_col_text(pre_stmt, 5), format!("memo-{i}"));
                } else {
                    assert_eq!(
                        reddb_stmt_column_type(pre_stmt, 5),
                        ReddbValueType::Null as c_int
                    );
                }
                assert_eq!(reddb_stmt_step(pre_stmt, &mut err), REDDB_DONE);
                let full_stmt = prepare_sql(
                    h1,
                    "SELECT doc_id, region, score, amount, meta.tier, note FROM docs WHERE doc_id = $1 AND score >= 0",
                );
                assert_eq!(
                    reddb_stmt_bind_text(full_stmt, 1, key.as_ptr().cast::<c_char>(), key.len()),
                    ReddbStatus::Ok as c_int
                );
                assert_eq!(
                    reddb_stmt_step(full_stmt, &mut err),
                    REDDB_ROW,
                    "{}",
                    take(err)
                );
                assert_eq!((&*full_stmt).fast_select_hit_counts(), (0, 0));
                assert_eq!(reddb_stmt_column_count(full_stmt), 6);
                for c in 0..6u32 {
                    assert_eq!(stmt_col_name(pre_stmt, c), stmt_col_name(full_stmt, c));
                }
                assert_eq!(stmt_col_text(full_stmt, 0), key);
                assert_eq!(
                    stmt_col_text(full_stmt, 1),
                    regions[usize::try_from(i).expect("") % regions.len()]
                );
                assert_eq!(reddb_stmt_column_int64(full_stmt, 2), i * 3);
                assert!((reddb_stmt_column_double(full_stmt, 3) - (i as f64) * 1.25).abs() < 1e-6);
                assert_eq!(
                    stmt_col_text(full_stmt, 4),
                    tiers[usize::try_from(i).expect("") % tiers.len()]
                );
                assert_eq!(
                    reddb_stmt_column_type(full_stmt, 5),
                    if i % 2 == 0 {
                        ReddbValueType::Text as c_int
                    } else {
                        ReddbValueType::Null as c_int
                    }
                );
                reddb_stmt_finalize(full_stmt);
            }
            for missing in ["doc-9999", "doc-0000", ""] {
                assert_eq!(reddb_stmt_reset(pre_stmt), ReddbStatus::Ok as c_int);
                assert_eq!(
                    reddb_stmt_bind_text(
                        pre_stmt,
                        1,
                        missing.as_ptr().cast::<c_char>(),
                        missing.len()
                    ),
                    ReddbStatus::Ok as c_int
                );
                assert_eq!(reddb_stmt_step(pre_stmt, &mut err), REDDB_DONE);
                assert_eq!(reddb_stmt_column_count(pre_stmt), 0);
            }
            for &(key, expected_id) in &[
                ("doc-0001", Some(1i64)),
                ("doc-9999", None),
                ("doc-0200", Some(200i64)),
                ("doc-0001", Some(1i64)),
            ] {
                assert_eq!(reddb_stmt_reset(pre_stmt), ReddbStatus::Ok as c_int);
                assert_eq!(
                    reddb_stmt_bind_text(pre_stmt, 1, key.as_ptr().cast::<c_char>(), key.len()),
                    ReddbStatus::Ok as c_int
                );
                match expected_id {
                    Some(i) => {
                        assert_eq!(
                            reddb_stmt_step(pre_stmt, &mut err),
                            REDDB_ROW,
                            "{key} {}",
                            take(err)
                        );
                        assert_eq!(stmt_col_text(pre_stmt, 0), key);
                        assert_eq!(
                            stmt_col_text(pre_stmt, 1),
                            regions[usize::try_from(i).expect("") % regions.len()]
                        );
                        assert_eq!(reddb_stmt_column_int64(pre_stmt, 2), i * 3);
                        assert_eq!(reddb_stmt_step(pre_stmt, &mut err), REDDB_DONE);
                    }
                    None => {
                        assert_eq!(reddb_stmt_step(pre_stmt, &mut err), REDDB_DONE);
                        assert_eq!(reddb_stmt_column_count(pre_stmt), 0);
                    }
                }
            }
            assert_eq!((&*pre_stmt).fast_select_hit_counts(), (12, 12));
            let alias_stmt = prepare_sql(
                h1,
                "SELECT doc_id AS doc_key, meta.tier AS tier_label, score AS pts FROM docs WHERE doc_id = $1",
            );
            let k42 = "doc-0042";
            assert_eq!(
                reddb_stmt_bind_text(alias_stmt, 1, k42.as_ptr().cast::<c_char>(), k42.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(alias_stmt, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(stmt_col_name(alias_stmt, 0), "doc_key");
            assert_eq!(stmt_col_name(alias_stmt, 1), "tier_label");
            assert_eq!(stmt_col_name(alias_stmt, 2), "pts");
            assert_eq!(stmt_col_text(alias_stmt, 0), k42);
            assert_eq!(stmt_col_text(alias_stmt, 1), tiers[42 % tiers.len()]);
            assert_eq!(reddb_stmt_column_int64(alias_stmt, 2), 42 * 3);
            assert_eq!((&*alias_stmt).fast_select_hit_counts(), (1, 1));
            reddb_stmt_finalize(alias_stmt);
            let bench_full = prepare_sql(
                h1,
                "SELECT doc_id, region, score, amount, meta.tier, note FROM docs WHERE doc_id = $1 AND score >= 0",
            );
            let n_iters = 100usize;
            let t_fast = std::time::Instant::now();
            for iter in 0..n_iters {
                let key = format!("doc-{:04}", (iter % 200) + 1);
                assert_eq!(reddb_stmt_reset(pre_stmt), ReddbStatus::Ok as c_int);
                assert_eq!(
                    reddb_stmt_bind_text(pre_stmt, 1, key.as_ptr().cast::<c_char>(), key.len()),
                    ReddbStatus::Ok as c_int
                );
                assert_eq!(
                    reddb_stmt_step(pre_stmt, &mut err),
                    REDDB_ROW,
                    "{}",
                    take(err)
                );
                let _ = reddb_stmt_column_int64(pre_stmt, 2);
            }
            let fast_us = t_fast.elapsed().as_secs_f64() * 1e6 / (n_iters as f64);
            let t_full = std::time::Instant::now();
            for iter in 0..n_iters {
                let key = format!("doc-{:04}", (iter % 200) + 1);
                assert_eq!(reddb_stmt_reset(bench_full), ReddbStatus::Ok as c_int);
                assert_eq!(
                    reddb_stmt_bind_text(bench_full, 1, key.as_ptr().cast::<c_char>(), key.len()),
                    ReddbStatus::Ok as c_int
                );
                assert_eq!(
                    reddb_stmt_step(bench_full, &mut err),
                    REDDB_ROW,
                    "{}",
                    take(err)
                );
                let _ = reddb_stmt_column_int64(bench_full, 2);
            }
            let full_us = t_full.elapsed().as_secs_f64() * 1e6 / (n_iters as f64);
            let t_rpc = std::time::Instant::now();
            for iter in 0..n_iters {
                let key = format!("doc-{:04}", (iter % 200) + 1);
                let req = format!(
                    r#"{{"jsonrpc":"2.0","id":1,"method":"query","params":{{"sql":"SELECT doc_id, region, score, amount, meta.tier, note FROM docs WHERE doc_id = '{key}'"}}}}"#
                );
                let resp = call(h1, &req);
                assert!(resp.contains(&key));
            }
            let rpc_us = t_rpc.elapsed().as_secs_f64() * 1e6 / (n_iters as f64);
            eprintln!(
                "b80a_doc_lookup_us: fast_prepared={fast_us:.2}us full_sql_prepared={full_us:.2}us json_rpc={rpc_us:.2}us speedup_vs_full={:.2}x speedup_vs_rpc={:.2}x",
                full_us / fast_us.max(0.001),
                rpc_us / fast_us.max(0.001)
            );
            assert_eq!(
                (&*pre_stmt).fast_select_hit_counts(),
                (12 + n_iters as u64, 12 + n_iters as u64)
            );
            assert_eq!((&*bench_full).fast_select_hit_counts(), (0, 0));
            reddb_stmt_finalize(bench_full);
            exec_sql(
                h1,
                "CREATE TABLE tbl_fast (id INTEGER PRIMARY KEY, label TEXT NOT NULL, score INTEGER NOT NULL)",
            );
            exec_sql(
                h1,
                "INSERT INTO tbl_fast (id, label, score) VALUES (7, 'seven', 70)",
            );
            let tbl_stmt = prepare_sql(h1, "SELECT id, label, score FROM tbl_fast WHERE id = $1");
            assert_eq!(
                reddb_stmt_bind_int64(tbl_stmt, 1, 7),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(tbl_stmt, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(reddb_stmt_column_count(tbl_stmt), 3);
            assert_eq!(reddb_stmt_column_int64(tbl_stmt, 0), 7);
            assert_eq!(stmt_col_text(tbl_stmt, 1), "seven");
            assert_eq!(reddb_stmt_column_int64(tbl_stmt, 2), 70);
            assert_eq!((&*tbl_stmt).fast_select_hit_counts(), (1, 0));
            reddb_stmt_finalize(tbl_stmt);
            reddb_stmt_finalize(pre_stmt);
            close(h1);
            let h2 = open(Some(&path_text));
            let reopen_stmt = prepare_sql(
                h2,
                "SELECT doc_id, region, score, amount, meta.tier, note FROM docs WHERE doc_id = $1",
            );
            for &(key, expected_id) in &[
                ("doc-0001", Some(1i64)),
                ("doc-9999", None),
                ("doc-0200", Some(200i64)),
                ("doc-0001", Some(1i64)),
            ] {
                assert_eq!(reddb_stmt_reset(reopen_stmt), ReddbStatus::Ok as c_int);
                assert_eq!(
                    reddb_stmt_bind_text(reopen_stmt, 1, key.as_ptr().cast::<c_char>(), key.len()),
                    ReddbStatus::Ok as c_int
                );
                match expected_id {
                    Some(i) => {
                        assert_eq!(
                            reddb_stmt_step(reopen_stmt, &mut err),
                            REDDB_ROW,
                            "{key} {}",
                            take(err)
                        );
                        assert_eq!(stmt_col_text(reopen_stmt, 0), key);
                        assert_eq!(
                            stmt_col_text(reopen_stmt, 1),
                            regions[usize::try_from(i).expect("") % regions.len()]
                        );
                        assert_eq!(reddb_stmt_column_int64(reopen_stmt, 2), i * 3);
                        assert_eq!(
                            stmt_col_text(reopen_stmt, 4),
                            tiers[usize::try_from(i).expect("") % tiers.len()]
                        );
                        assert_eq!(reddb_stmt_step(reopen_stmt, &mut err), REDDB_DONE);
                    }
                    None => {
                        assert_eq!(reddb_stmt_step(reopen_stmt, &mut err), REDDB_DONE);
                        assert_eq!(reddb_stmt_column_count(reopen_stmt), 0);
                    }
                }
            }
            assert_eq!((&*reopen_stmt).fast_select_hit_counts(), (4, 4));
            reddb_stmt_finalize(reopen_stmt);
            close(h2);
        }
    }
    #[test]
    #[allow(clippy::too_many_lines)]
    fn b80a_embedded_doc_prepared_select_mvcc_txn_rollback_and_ddl_invalidation() {
        unsafe {
            let handle = open(None);
            exec_sql(handle, "CREATE DOCUMENT tx_docs");
            exec_sql(
                handle,
                r#"INSERT INTO tx_docs DOCUMENT VALUES ({"doc_id":"d_1","region":"us","score":10})"#,
            );
            exec_sql(
                handle,
                r#"INSERT INTO tx_docs DOCUMENT VALUES ({"doc_id":"d_2","region":"eu","score":20})"#,
            );
            exec_sql(
                handle,
                "CREATE INDEX idx_tx_docs_id ON tx_docs (doc_id) USING HASH",
            );
            let stmt = prepare_sql(
                handle,
                "SELECT doc_id, region, score FROM tx_docs WHERE doc_id = $1",
            );
            let mut err = ptr::null_mut();
            let d1 = "d_1";
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d1.as_ptr().cast::<c_char>(), d1.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(stmt, 2), 10);
            assert_eq!((&*stmt).fast_select_hit_counts(), (1, 1));
            exec_sql(handle, "BEGIN");
            exec_sql(
                handle,
                r#"INSERT INTO tx_docs DOCUMENT VALUES ({"doc_id":"d_3","region":"ap","score":30})"#,
            );
            exec_sql(
                handle,
                "UPDATE tx_docs SET score = 999 WHERE doc_id = 'd_1'",
            );
            exec_sql(handle, "DELETE FROM tx_docs WHERE doc_id = 'd_2'");
            let d3 = "d_3";
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d3.as_ptr().cast::<c_char>(), d3.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(stmt_col_text(stmt, 0), "d_3");
            assert_eq!(reddb_stmt_column_int64(stmt, 2), 30);
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d1.as_ptr().cast::<c_char>(), d1.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(stmt, 2), 999);
            let d2 = "d_2";
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d2.as_ptr().cast::<c_char>(), d2.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_DONE);
            assert_eq!((&*stmt).fast_select_hit_counts(), (1, 1));
            exec_sql(handle, "ROLLBACK");
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d3.as_ptr().cast::<c_char>(), d3.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_DONE);
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d1.as_ptr().cast::<c_char>(), d1.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(stmt, 2), 10);
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d2.as_ptr().cast::<c_char>(), d2.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(stmt, 2), 20);
            assert_eq!((&*stmt).fast_select_hit_counts(), (4, 4));
            exec_sql(handle, "BEGIN");
            exec_sql(
                handle,
                r#"INSERT INTO tx_docs DOCUMENT VALUES ({"doc_id":"d_4","region":"sa","score":40})"#,
            );
            exec_sql(handle, "COMMIT");
            let d4 = "d_4";
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d4.as_ptr().cast::<c_char>(), d4.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(stmt, 2), 40);
            assert_eq!((&*stmt).fast_select_hit_counts(), (5, 5));
            exec_sql(handle, "DROP INDEX idx_tx_docs_id ON tx_docs");
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d1.as_ptr().cast::<c_char>(), d1.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(stmt, 2), 10);
            assert_eq!((&*stmt).fast_select_hit_counts(), (5, 5));
            exec_sql(
                handle,
                "CREATE INDEX idx_tx_docs_id ON tx_docs (doc_id) USING HASH",
            );
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d1.as_ptr().cast::<c_char>(), d1.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(reddb_stmt_step(stmt, &mut err), REDDB_ROW, "{}", take(err));
            assert_eq!(reddb_stmt_column_int64(stmt, 2), 10);
            assert_eq!((&*stmt).fast_select_hit_counts(), (6, 6));
            let star_stmt = prepare_sql(handle, "SELECT * FROM tx_docs WHERE doc_id = $1");
            assert_eq!(
                reddb_stmt_bind_text(star_stmt, 1, d1.as_ptr().cast::<c_char>(), d1.len()),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(star_stmt, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!((&*star_stmt).fast_select_hit_counts(), (0, 0));
            reddb_stmt_finalize(star_stmt);
            exec_sql(
                handle,
                "CREATE TABLE masked_users (id INTEGER PRIMARY KEY, email TEXT MASKED WITH EMAIL)",
            );
            exec_sql(
                handle,
                "INSERT INTO masked_users (id, email) VALUES (1, 'alice@example.com')",
            );
            let mask_stmt = prepare_sql(handle, "SELECT id, email FROM masked_users WHERE id = $1");
            assert_eq!(
                reddb_stmt_bind_int64(mask_stmt, 1, 1),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(mask_stmt, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!((&*mask_stmt).fast_select_hit_counts(), (0, 0));
            assert_eq!(stmt_col_text(mask_stmt, 1), "alice@example.com");
            exec_sql(
                handle,
                "ALTER TABLE masked_users ALTER COLUMN email DROP MASKED",
            );
            assert_eq!(reddb_stmt_reset(mask_stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_int64(mask_stmt, 1, 1),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_stmt_step(mask_stmt, &mut err),
                REDDB_ROW,
                "{}",
                take(err)
            );
            assert_eq!(stmt_col_text(mask_stmt, 1), "alice@example.com");
            assert_eq!((&*mask_stmt).fast_select_hit_counts(), (1, 0));
            reddb_stmt_finalize(mask_stmt);
            exec_sql(handle, "ALTER TABLE tx_docs ENABLE ROW LEVEL SECURITY");
            assert_eq!(reddb_stmt_reset(stmt), ReddbStatus::Ok as c_int);
            assert_eq!(
                reddb_stmt_bind_text(stmt, 1, d1.as_ptr().cast::<c_char>(), d1.len()),
                ReddbStatus::Ok as c_int
            );
            let _ = reddb_stmt_step(stmt, &mut err);
            if !err.is_null() {
                let _ = take(err);
            }
            assert_eq!((&*stmt).fast_select_hit_counts(), (6, 6));
            reddb_stmt_finalize(stmt);
            close(handle);
        }
    }
    unsafe fn open_kv_slot(handle: *mut ReddbHandle, collection: &str) -> *mut ReddbKvSlot {
        let col = CString::new(collection).expect("");
        let mut slot = ptr::null_mut();
        let mut error = ptr::null_mut();
        let status = reddb_kv_open(handle, col.as_ptr(), &mut slot, &mut error);
        assert_eq!(
            status,
            ReddbStatus::Ok as c_int,
            "{collection} {}",
            take(error)
        );
        assert!(!slot.is_null());
        slot
    }
    unsafe fn kv_put_str(slot: *mut ReddbKvSlot, key: &str, val: &str, ttl_ms: u64) {
        let mut error = ptr::null_mut();
        let status = reddb_kv_put_text(
            slot,
            key.as_ptr().cast::<c_char>(),
            key.len(),
            val.as_ptr().cast::<c_char>(),
            val.len(),
            ttl_ms,
            &mut error,
        );
        assert_eq!(status, ReddbStatus::Ok as c_int, "{key} {}", take(error));
    }
    unsafe fn kv_get_opt_str(slot: *mut ReddbKvSlot, key: &str) -> Option<String> {
        let mut error = ptr::null_mut();
        let code = reddb_kv_get(slot, key.as_ptr().cast::<c_char>(), key.len(), &mut error);
        if code == REDDB_DONE {
            assert!(error.is_null());
            return None;
        }
        assert_eq!(code, REDDB_ROW, "{key} {code} {}", take(error));
        let mut len = 0usize;
        let ptr = reddb_kv_value_text(slot, &mut len);
        assert!(!ptr.is_null());
        let text = std::str::from_utf8(std::slice::from_raw_parts(ptr.cast::<u8>(), len))
            .expect("")
            .to_string();
        Some(text)
    }
    unsafe fn assert_kv_open_rejected(handle: *mut ReddbHandle, collection: &str, needle: &str) {
        let col = CString::new(collection).expect("");
        let mut slot = ptr::null_mut();
        let mut error = ptr::null_mut();
        let status = reddb_kv_open(handle, col.as_ptr(), &mut slot, &mut error);
        assert_eq!(status, ReddbStatus::CallError as c_int);
        assert!(slot.is_null());
        let msg = take(error).to_ascii_lowercase();
        assert!(msg.contains(needle));
    }
    #[test]
    #[allow(clippy::too_many_lines)]
    fn b80b_typed_kv_get_put_hit_miss_ttl_and_reopen_parity() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("b80b-typed-kv.rdb");
        let path_text = path.to_string_lossy().into_owned();
        unsafe {
            let h1 = open(Some(&path_text));
            exec_sql(h1, "CREATE KV bench_kv");
            exec_sql(h1, "CREATE TABLE not_kv_tbl (id INTEGER PRIMARY KEY)");
            exec_sql(h1, "CREATE DOCUMENT not_kv_doc");
            {
                let engine = (&*h1).get_engine().expect("");
                let mut vault_contract = engine
                    .runtime
                    .db()
                    .collection_contract("bench_kv")
                    .expect("");
                vault_contract.name = "sec_vault".to_string();
                vault_contract.declared_model = reddb_server::catalog::CollectionModel::VAULT;
                engine
                    .runtime
                    .db()
                    .save_collection_contract(vault_contract)
                    .expect("");
            }
            assert_kv_open_rejected(h1, "sec_vault", "vault");
            assert_kv_open_rejected(h1, "red.vault", "reserved");
            assert_kv_open_rejected(h1, "red.config", "red.config");
            assert_kv_open_rejected(h1, "not_kv_tbl", "not allow");
            assert_kv_open_rejected(h1, "not_kv_doc", "not allow");
            let slot = open_kv_slot(h1, "bench_kv");
            let mut err = ptr::null_mut();
            assert_eq!(
                reddb_kv_get(slot, ptr::null(), 0, &mut err),
                ReddbStatus::CallError as c_int
            );
            assert!(!take(err).is_empty());
            kv_put_str(slot, "k_text", "hello-typed-kv", 0);
            let raw_blob: &[u8] = b"\x00\xffreddb\x01binary\x7f";
            assert_eq!(
                reddb_kv_put_blob(
                    slot,
                    b"k_blob".as_ptr().cast::<c_char>(),
                    6,
                    raw_blob.as_ptr(),
                    raw_blob.len(),
                    0,
                    &mut err
                ),
                ReddbStatus::Ok as c_int,
                "{}",
                take(err)
            );
            assert_eq!(
                reddb_kv_put_int64(
                    slot,
                    b"k_int".as_ptr().cast::<c_char>(),
                    5,
                    -4242,
                    0,
                    &mut err
                ),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_kv_put_double(
                    slot,
                    b"k_dbl".as_ptr().cast::<c_char>(),
                    5,
                    3.25,
                    0,
                    &mut err
                ),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_kv_put_bool(slot, b"k_bool".as_ptr().cast::<c_char>(), 6, 1, 0, &mut err),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                reddb_kv_put_null(slot, b"k_null".as_ptr().cast::<c_char>(), 6, 0, &mut err),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(
                kv_get_opt_str(slot, "k_text").as_deref(),
                Some("hello-typed-kv")
            );
            assert_eq!(
                reddb_kv_get(slot, b"k_blob".as_ptr().cast::<c_char>(), 6, &mut err),
                REDDB_ROW
            );
            assert_eq!(reddb_kv_value_type(slot), ReddbValueType::Blob as c_int);
            let mut blen = 0usize;
            let bptr = reddb_kv_value_blob(slot, &mut blen);
            assert_eq!(std::slice::from_raw_parts(bptr, blen), raw_blob);
            assert_eq!(
                reddb_kv_get(slot, b"k_int".as_ptr().cast::<c_char>(), 5, &mut err),
                REDDB_ROW
            );
            assert_eq!(reddb_kv_value_int64(slot), -4242);
            assert_eq!(
                reddb_kv_get(slot, b"k_dbl".as_ptr().cast::<c_char>(), 5, &mut err),
                REDDB_ROW
            );
            assert!((reddb_kv_value_double(slot) - 3.25).abs() < 1e-9);
            assert_eq!(
                reddb_kv_get(slot, b"k_bool".as_ptr().cast::<c_char>(), 6, &mut err),
                REDDB_ROW
            );
            assert_eq!(reddb_kv_value_bool(slot), 1);
            assert_eq!(
                reddb_kv_get(slot, b"k_null".as_ptr().cast::<c_char>(), 6, &mut err),
                REDDB_ROW
            );
            assert_eq!(reddb_kv_value_type(slot), ReddbValueType::Null as c_int);
            assert_eq!(kv_get_opt_str(slot, "k_absent"), None);
            kv_put_str(slot, "k_temp", "bye", 0);
            let mut deleted = -1i32;
            assert_eq!(
                reddb_kv_delete(
                    slot,
                    b"k_temp".as_ptr().cast::<c_char>(),
                    6,
                    &mut deleted,
                    &mut err
                ),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(deleted, 1);
            assert_eq!(kv_get_opt_str(slot, "k_temp"), None);
            assert_eq!(
                reddb_kv_delete(
                    slot,
                    b"k_temp".as_ptr().cast::<c_char>(),
                    6,
                    &mut deleted,
                    &mut err
                ),
                ReddbStatus::Ok as c_int
            );
            assert_eq!(deleted, 0);
            kv_put_str(slot, "ttl_long", "durable_ttl", 60_000);
            kv_put_str(slot, "ttl_short", "ephemeral", 2_000);
            assert_eq!(
                kv_get_opt_str(slot, "ttl_short").as_deref(),
                Some("ephemeral")
            );
            std::thread::sleep(std::time::Duration::from_millis(2_080));
            assert_eq!(kv_get_opt_str(slot, "ttl_short"), None);
            assert_eq!(
                kv_get_opt_str(slot, "ttl_long").as_deref(),
                Some("durable_ttl")
            );
            let drift_slot = open_kv_slot(h1, "drift_kv");
            kv_put_str(drift_slot, "x", "1", 0);
            exec_sql(h1, "DROP COLLECTION drift_kv");
            {
                let engine = (&*h1).get_engine().expect("");
                let mut vault_contract = engine
                    .runtime
                    .db()
                    .collection_contract("bench_kv")
                    .expect("");
                vault_contract.name = "drift_kv".to_string();
                vault_contract.declared_model = reddb_server::catalog::CollectionModel::VAULT;
                engine
                    .runtime
                    .db()
                    .save_collection_contract(vault_contract)
                    .expect("");
            }
            assert_eq!(
                reddb_kv_get(drift_slot, b"x".as_ptr().cast::<c_char>(), 1, &mut err),
                ReddbStatus::CallError as c_int
            );
            let drift_err = take(err).to_ascii_lowercase();
            assert!(drift_err.contains("vault"));
            reddb_kv_close(drift_slot);
            reddb_kv_close(slot);
            close(h1);
            let h2 = open(Some(&path_text));
            let slot2 = open_kv_slot(h2, "bench_kv");
            assert_eq!(
                kv_get_opt_str(slot2, "k_text").as_deref(),
                Some("hello-typed-kv")
            );
            assert_eq!(
                kv_get_opt_str(slot2, "ttl_long").as_deref(),
                Some("durable_ttl")
            );
            assert_eq!(kv_get_opt_str(slot2, "ttl_short"), None);
            assert_eq!(kv_get_opt_str(slot2, "k_temp"), None);
            let kv_get_rpc = call(
                h2,
                r#"{"jsonrpc":"2.0","id":1,"method":"query","params":{"sql":"KV GET bench_kv.k_text"}}"#,
            );
            assert!(kv_get_rpc.contains("hello-typed-kv"));
            let kv_list_rpc = call(
                h2,
                r#"{"jsonrpc":"2.0","id":2,"method":"query","params":{"sql":"KV LIST bench_kv"}}"#,
            );
            assert!(kv_list_rpc.contains("hello-typed-kv"));
            assert!(!kv_list_rpc.contains("ephemeral"));
            let select_rpc = call(
                h2,
                r#"{"jsonrpc":"2.0","id":3,"method":"query","params":{"sql":"SELECT key, value FROM bench_kv WHERE key = 'k_text'"}}"#,
            );
            assert!(select_rpc.contains("hello-typed-kv"));
            reddb_kv_close(slot2);
            close(h2);
        }
    }
    #[test]
    #[allow(clippy::too_many_lines)]
    fn b80b_typed_kv_txn_rollback_savepoint_and_commit_acid() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("b80b-typed-kv-acid.rdb");
        let path_text = path.to_string_lossy().into_owned();
        unsafe {
            let h1 = open(Some(&path_text));
            exec_sql(h1, "CREATE KV acid_kv");
            let slot = open_kv_slot(h1, "acid_kv");
            kv_put_str(slot, "k_a", "orig_a", 60_000);
            kv_put_str(slot, "k_del", "keep_me", 0);
            exec_sql(h1, "BEGIN");
            kv_put_str(slot, "k_a", "overwritten_a", 0);
            kv_put_str(slot, "k_new", "uncommitted_new", 0);
            let mut deleted = 0i32;
            let mut err = ptr::null_mut();
            assert_eq!(
                reddb_kv_delete(
                    slot,
                    b"k_del".as_ptr().cast::<c_char>(),
                    5,
                    &mut deleted,
                    &mut err
                ),
                ReddbStatus::Ok as c_int,
                "{}",
                take(err)
            );
            assert_eq!(deleted, 1);
            assert_eq!(
                kv_get_opt_str(slot, "k_a").as_deref(),
                Some("overwritten_a")
            );
            assert_eq!(
                kv_get_opt_str(slot, "k_new").as_deref(),
                Some("uncommitted_new")
            );
            assert_eq!(kv_get_opt_str(slot, "k_del"), None);
            exec_sql(h1, "ROLLBACK");
            assert_eq!(kv_get_opt_str(slot, "k_a").as_deref(), Some("orig_a"));
            assert_eq!(kv_get_opt_str(slot, "k_del").as_deref(), Some("keep_me"));
            assert_eq!(kv_get_opt_str(slot, "k_new"), None);
            exec_sql(h1, "BEGIN");
            kv_put_str(slot, "k_sp", "val_a", 0);
            exec_sql(h1, "SAVEPOINT sp_b");
            kv_put_str(slot, "k_sp", "val_b", 0);
            exec_sql(h1, "SAVEPOINT sp_c");
            kv_put_str(slot, "k_sp", "val_c", 0);
            assert_eq!(kv_get_opt_str(slot, "k_sp").as_deref(), Some("val_c"));
            exec_sql(h1, "ROLLBACK TO SAVEPOINT sp_b");
            assert_eq!(kv_get_opt_str(slot, "k_sp").as_deref(), Some("val_a"));
            kv_put_str(slot, "k_keep", "committed_ok", 0);
            exec_sql(h1, "COMMIT");
            exec_sql(h1, "BEGIN READ ONLY");
            assert_eq!(kv_get_opt_str(slot, "k_a").as_deref(), Some("orig_a"));
            assert_eq!(
                reddb_kv_put_text(
                    slot,
                    b"k_ro".as_ptr().cast::<c_char>(),
                    4,
                    b"no".as_ptr().cast::<c_char>(),
                    2,
                    0,
                    &mut err
                ),
                ReddbStatus::CallError as c_int
            );
            assert!(take(err).to_ascii_lowercase().contains("read-only"));
            exec_sql(h1, "ROLLBACK");
            reddb_kv_close(slot);
            close(h1);
            let h2 = open(Some(&path_text));
            let slot2 = open_kv_slot(h2, "acid_kv");
            assert_eq!(kv_get_opt_str(slot2, "k_a").as_deref(), Some("orig_a"));
            assert_eq!(kv_get_opt_str(slot2, "k_del").as_deref(), Some("keep_me"));
            assert_eq!(kv_get_opt_str(slot2, "k_new"), None);
            assert_eq!(kv_get_opt_str(slot2, "k_sp").as_deref(), Some("val_a"));
            assert_eq!(
                kv_get_opt_str(slot2, "k_keep").as_deref(),
                Some("committed_ok")
            );
            for (sql, expected) in [
                ("KV GET acid_kv.k_a", "orig_a"),
                ("KV GET acid_kv.k_sp", "val_a"),
                ("KV LIST acid_kv", "keep_me"),
                (
                    "SELECT key, value FROM acid_kv WHERE key = 'k_keep'",
                    "committed_ok",
                ),
            ] {
                let req = format!(
                    r#"{{"jsonrpc":"2.0","id":9,"method":"query","params":{{"sql":"{sql}"}}}}"#
                );
                let resp = call(h2, &req);
                assert!(resp.contains(expected));
            }
            let absent_resp = call(
                h2,
                r#"{"jsonrpc":"2.0","id":10,"method":"query","params":{"sql":"KV LIST acid_kv"}}"#,
            );
            assert!(!absent_resp.contains("uncommitted_new"));
            assert!(!absent_resp.contains("overwritten_a"));
            assert!(!absent_resp.contains("val_b"));
            assert!(!absent_resp.contains("val_c"));
            reddb_kv_close(slot2);
            close(h2);
        }
    }
    #[test]
    fn b80b_typed_kv_concurrent_8t_and_paired_latency_sanity() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("b80b-typed-kv-8t.rdb");
        let path_text = path.to_string_lossy().into_owned();
        unsafe {
            let handle = open(Some(&path_text));
            exec_sql(handle, "CREATE KV conc_kv");
            let seed_slot = open_kv_slot(handle, "conc_kv");
            let pad = "x".repeat(240);
            for i in 1..=256usize {
                let k = format!("k_{i:04}");
                let v = format!("v_{i:04}_{pad}");
                kv_put_str(seed_slot, &k, &v, 0);
            }
            let n_iters = 200usize;
            let t_typed = std::time::Instant::now();
            for iter in 0..n_iters {
                let k = format!("k_{:04}", (iter % 256) + 1);
                let got = kv_get_opt_str(seed_slot, &k).expect("");
                assert!(got.starts_with(&format!("v_{:04}_", (iter % 256) + 1)));
            }
            let typed_us = t_typed.elapsed().as_secs_f64() * 1e6 / (n_iters as f64);
            let t_rpc = std::time::Instant::now();
            for iter in 0..n_iters {
                let k = format!("k_{:04}", (iter % 256) + 1);
                let req = format!(
                    r#"{{"jsonrpc":"2.0","id":1,"method":"query","params":{{"sql":"KV GET conc_kv.{k}"}}}}"#
                );
                let resp = call(handle, &req);
                assert!(resp.contains(&format!("v_{:04}_", (iter % 256) + 1)));
            }
            let rpc_us = t_rpc.elapsed().as_secs_f64() * 1e6 / (n_iters as f64);
            eprintln!(
                "b80b_kv_get_us: typed_kv={typed_us:.2}us json_rpc={rpc_us:.2}us speedup_vs_rpc={:.2}x",
                rpc_us / typed_us.max(0.001)
            );
            reddb_kv_close(seed_slot);
            let handle_addr = handle as usize;
            let mut threads = Vec::with_capacity(8);
            for tid in 0..8usize {
                threads.push(std::thread::spawn(move || {
                    let h = handle_addr as *mut ReddbHandle;
                    let slot = open_kv_slot(h, "conc_kv");
                    if tid < 6 {
                        for iter in 0..200usize {
                            let idx = ((tid * 37 + iter) % 256) + 1;
                            let k = format!("k_{idx:04}");
                            let got = kv_get_opt_str(slot, &k).expect("");
                            assert!(got.starts_with(&format!("v_{idx:04}_")));
                            if iter % 25 == 0 {
                                assert_eq!(kv_get_opt_str(slot, "k_missing_9999"), None);
                            }
                        }
                    } else {
                        for iter in 0..40usize {
                            let k = format!("w_{tid}_{iter:03}");
                            let v = format!("payload_{tid}_{iter:03}");
                            kv_put_str(slot, &k, &v, 0);
                            assert_eq!(kv_get_opt_str(slot, &k).as_deref(), Some(v.as_str()));
                        }
                    }
                    reddb_kv_close(slot);
                }));
            }
            for t in threads {
                t.join().expect("");
            }
            close(handle);
            let h2 = open(Some(&path_text));
            let verify_slot = open_kv_slot(h2, "conc_kv");
            for tid in 6..8usize {
                for iter in [0usize, 19, 39] {
                    let k = format!("w_{tid}_{iter:03}");
                    let expected = format!("payload_{tid}_{iter:03}");
                    assert_eq!(
                        kv_get_opt_str(verify_slot, &k).as_deref(),
                        Some(expected.as_str())
                    );
                }
            }
            reddb_kv_close(verify_slot);
            close(h2);
        }
    }
    #[test]
    fn b88d_ffi_fresh_embedded_timeseries_fields_without_close() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("b88d-ffi-fresh.rdb");
        let path_text = path.to_string_lossy().into_owned();
        unsafe {
            let handle = open(Some(&path_text));
            let _ = exec_sql(handle, "CREATE TIMESERIES ticks");
            let affected = exec_sql(
                handle,
                "INSERT INTO ticks (metric, value, timestamp, region, units) VALUES ('cpu', 1.0, 1700000000000000000, 'a', 40)",
            );
            assert_eq!(affected, 1);
            let inserted = call(
                handle,
                r#"{"jsonrpc":"2.0","id":1,"method":"query","params":{"sql":"INSERT INTO ticks (metric, value, timestamp, region, units) VALUES ('cpu', 2.0, 1700000000000000001, 'b', 80)"}}"#,
            );
            assert!(inserted.contains(r#""id":1"#));
            assert!(!inserted.contains(r#""error""#));
            let selected = call(
                handle,
                r#"{"jsonrpc":"2.0","id":2,"method":"query","params":{"sql":"SELECT region, units FROM ticks ORDER BY units"}}"#,
            );
            assert!(selected.contains(r#""region":"a""#));
            assert!(selected.contains(r#""units":40"#));
            assert!(selected.contains(r#""region":"b""#));
            assert!(selected.contains(r#""units":80"#));
            close(handle);
            let reopened = open(Some(&path_text));
            let after = call(
                reopened,
                r#"{"jsonrpc":"2.0","id":3,"method":"query","params":{"sql":"SELECT region, units FROM ticks ORDER BY units"}}"#,
            );
            assert!(after.contains(r#""region":"a""#));
            assert!(after.contains(r#""units":40"#));
            assert!(after.contains(r#""region":"b""#));
            assert!(after.contains(r#""units":80"#));
            close(reopened);
        }
    }
    #[test]
    fn embedded_slim_build_keeps_system_time_and_rejects_server_or_ai_only_clauses() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("slim-contract.rdb");
        let path_text = path.to_string_lossy().into_owned();
        unsafe {
            let handle = open(Some(&path_text));
            let _ = exec_sql(
                handle,
                "CREATE TABLE slim_items (id INT PRIMARY KEY, body TEXT)",
            );
            assert_eq!(
                exec_sql(handle, "INSERT INTO slim_items (id, body) VALUES (1, 'ok')"),
                1
            );
            let as_of = call(
                handle,
                r#"{"jsonrpc":"2.0","id":1,"method":"query","params":{"sql":"SELECT id, body FROM slim_items AS OF SYSTEM TIME '-1ms'"}}"#,
            );
            assert!(!as_of.contains(r#""error""#), "unexpected error: {as_of}");
            let ask_reply = call(
                handle,
                r#"{"jsonrpc":"2.0","id":2,"method":"query","params":{"sql":"ASK 'how many rows?'"}}"#,
            );
            assert!(
                ask_reply.contains(r#""error""#),
                "ASK should fail cleanly without ai feature: {ask_reply}"
            );
            let embed_reply = call(
                handle,
                r#"{"jsonrpc":"2.0","id":3,"method":"query","params":{"sql":"SELECT EMBED('hello')"}}"#,
            );
            assert!(
                embed_reply.contains(r#""error""#),
                "EMBED should fail cleanly without ai feature: {embed_reply}"
            );
            let placement_reply = call(
                handle,
                r#"{"jsonrpc":"2.0","id":4,"method":"query","params":{"sql":"CREATE TABLE placed (id INT PRIMARY KEY) WITH (PLACEMENT (SURVIVE = 'zone'))"}}"#,
            );
            assert!(
                placement_reply.contains(r#""error""#),
                "PLACEMENT should fail cleanly without server feature: {placement_reply}"
            );
            let _ = exec_sql(
                handle,
                "CREATE TABLE geo_pts (id INT PRIMARY KEY, loc JSON)",
            );
            assert_eq!(
                exec_sql(
                    handle,
                    r#"INSERT INTO geo_pts (id, loc) VALUES (1, {"lat": 0.0, "lon": 0.0})"#,
                ),
                1
            );
            let geo_dist = call(
                handle,
                r#"{"jsonrpc":"2.0","id":7,"method":"query","params":{"sql":"SELECT GEO_DISTANCE(loc, 0.0, 1.0) AS km FROM geo_pts WHERE id = 1"}}"#,
            );
            assert!(
                !geo_dist.contains(r#""error""#) && geo_dist.contains("111."),
                "pure GEO_DISTANCE should always work: {geo_dist}"
            );
            let h3_fn_reply = call(
                handle,
                r#"{"jsonrpc":"2.0","id":5,"method":"query","params":{"sql":"SELECT H3_INDEX(-23.55, -46.63, 7)"}}"#,
            );
            let h3_idx_reply = call(
                handle,
                r#"{"jsonrpc":"2.0","id":6,"method":"query","params":{"sql":"CREATE INDEX idx_h3 ON geo_pts (loc) USING H3"}}"#,
            );
            if !reddb_server::HAS_GEO_H3 {
                assert!(
                    h3_fn_reply.contains(r#""error""#) && h3_fn_reply.contains("geo-h3"),
                    "H3_INDEX should fail cleanly without geo-h3 feature: {h3_fn_reply}"
                );
                assert!(
                    h3_idx_reply.contains(r#""error""#) && h3_idx_reply.contains("geo-h3"),
                    "USING H3 index should fail cleanly without geo-h3 feature: {h3_idx_reply}"
                );
            } else {
                assert!(
                    !h3_fn_reply.contains(r#""error""#),
                    "H3_INDEX should succeed when geo-h3 is enabled: {h3_fn_reply}"
                );
                assert!(
                    !h3_idx_reply.contains(r#""error""#),
                    "USING H3 index should succeed when geo-h3 is enabled: {h3_idx_reply}"
                );
            }
            let signed_ddl_reply = call(
                handle,
                r#"{"jsonrpc":"2.0","id":8,"method":"query","params":{"sql":"CREATE COLLECTION signed_tbl KIND blockchain SIGNED_BY ('abababababababababababababababababababababababababababababababab')"}}"#,
            );
            if !reddb_server::HAS_SIGNED_WRITES {
                assert!(
                    signed_ddl_reply.contains(r#""error""#)
                        && signed_ddl_reply.contains("signed-writes"),
                    "SIGNED_BY DDL should fail cleanly without signed-writes feature: {signed_ddl_reply}"
                );
            } else {
                assert!(
                    !signed_ddl_reply.contains(r#""error""#),
                    "SIGNED_BY DDL should succeed when signed-writes is enabled: {signed_ddl_reply}"
                );
            }
            let _ = exec_sql(
                handle,
                "CREATE TABLE pre_signed (id INT PRIMARY KEY, body TEXT)",
            );
            close(handle);
            {
                let engine = OpenEngine::open(Some(&path_text)).expect("reopen to seed metadata");
                engine
                    .runtime
                    .db()
                    .store()
                    .try_set_config_tree(
                        "collection.pre_signed.signed_writes.enabled",
                        &reddb_server::serde_json::Value::Bool(true),
                    )
                    .expect("seed pre-existing signed_writes marker");
                engine.mark_dirty();
                engine.shutdown().expect("checkpoint seeded metadata");
            }
            let reopened = open(Some(&path_text));
            let signed_insert_reply = call(
                reopened,
                r#"{"jsonrpc":"2.0","id":9,"method":"query","params":{"sql":"INSERT INTO pre_signed (id, body) VALUES (1, 'unsigned')"}}"#,
            );
            if !reddb_server::HAS_SIGNED_WRITES {
                assert!(
                    signed_insert_reply.contains(r#""error""#)
                        && signed_insert_reply.contains("signed-writes"),
                    "INSERT into a pre-existing SIGNED_BY collection must fail closed without signed-writes: {signed_insert_reply}"
                );
            } else {
                assert!(
                    signed_insert_reply.contains(r#""error""#),
                    "unsigned INSERT into a pre-existing SIGNED_BY collection must fail closed: {signed_insert_reply}"
                );
            }
            close(reopened);
        }
    }
}
