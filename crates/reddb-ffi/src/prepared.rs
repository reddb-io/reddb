//! Direct binary prepared-statement C ABI (`reddb_prepare` / `reddb_stmt_*`).
//!
//! Bypasses JSON-RPC parsing and response serialization completely:
//! - Parameters are bound as typed Rust [`Value`]s directly into a reusable
//!   per-statement `Vec<Value>`.
//! - Autocommit execution dispatches directly onto
//!   [`RedDBRuntime::execute_query_with_params`] with zero mutex acquisition in
//!   `reddb-ffi`, hitting RedDB's lock-free thread-local fast-path plan caches
//!   (`try_fast_param_indexed_lookup`, `try_fast_param_insert`,
//!   `try_fast_param_update`) and concurrent WAL group commit.
//! - Result columns borrow directly from the executed [`RuntimeQueryResult`]
//!   with zero allocations and zero `CString` copies.

use std::ffi::{c_char, c_int, CStr};
use std::ptr;
use std::sync::{Arc, Weak};

use reddb_server::runtime::query_request::{
    ParamValue, PreparedId, QueryRequest, QueryRequestExecutor,
};
use reddb_server::runtime::{OwnedQueryResult, RuntimeQueryResult};
use reddb_server::storage::query::unified::UnifiedRecord;
use reddb_types::Value;

use crate::json_rpc::{sql_has_user_placeholder, sql_is_session_scoped, statement_type_may_mutate};
use crate::{clear_output, ffi_status, OpenEngine, ReddbHandle, ReddbStatus};

pub const REDDB_ROW: c_int = 100;
pub const REDDB_DONE: c_int = 101;

#[repr(i32)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReddbValueType {
    Null = 0,
    Bool = 1,
    Int64 = 2,
    Uint64 = 3,
    Float64 = 4,
    Text = 5,
    Blob = 6,
}

enum StmtResult {
    Direct(Box<RuntimeQueryResult>),
    Owned(OwnedQueryResult),
    FastRows {
        columns: Arc<[Arc<str>]>,
        rows: Vec<Vec<Value>>,
    },
}

enum StmtOutcome {
    FastInsertDml {
        affected_rows: u64,
        in_tx: bool,
    },
    FastSelect {
        columns: Arc<[Arc<str>]>,
        rows: Vec<Vec<Value>>,
        is_document: bool,
    },
    Result(StmtResult),
}

#[derive(Clone)]
enum FastInsertPlanCache {
    /// Statement is not a user-parameterized `INSERT`.
    NotInsert,
    /// Parameterized `INSERT` that could not be resolved yet (or raced DDL).
    Unresolved,
    /// Resolved at the current `ddl_epoch` as ineligible; re-checked on
    /// `reprepare` whenever `ddl_epoch` advances.
    Ineligible,
    /// DDL-epoch-pinned `FastParamInsertPlan` token ready for direct typed
    /// execution with zero SQL lookup or `RuntimeQueryResult` allocation.
    Compiled {
        epoch: u64,
        token: Arc<dyn std::any::Any + Send + Sync>,
    },
}

#[derive(Clone)]
enum FastSelectPlanCache {
    /// Statement is not a user-parameterized `SELECT`.
    NotSelect,
    /// Parameterized `SELECT` that could not be resolved yet (e.g. empty
    /// collection before first insert or raced DDL).
    Unresolved,
    /// Resolved at the current `ddl_epoch` as ineligible; re-checked on
    /// `reprepare` whenever `ddl_epoch` advances.
    Ineligible,
    /// DDL-epoch-pinned `FastPointLookupPlan` token (`TABLE` or `DOCUMENT`)
    /// ready for direct typed execution with zero SQL parsing, zero plan-cache
    /// lookup, and zero `RuntimeQueryResult` / `UnifiedRecord` allocation.
    Compiled {
        epoch: u64,
        token: Arc<dyn std::any::Any + Send + Sync>,
    },
}

fn resolve_fast_select_cache(
    engine: &OpenEngine,
    sql: &str,
    uses_user_placeholders: bool,
    ddl_epoch: u64,
) -> FastSelectPlanCache {
    if !uses_user_placeholders {
        return FastSelectPlanCache::NotSelect;
    }
    let trimmed = sql.trim_start();
    if trimmed.len() < 16 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"SELECT") {
        return FastSelectPlanCache::NotSelect;
    }
    match engine.runtime.resolve_prepared_fast_select_token(sql) {
        Ok(Some((plan_epoch, token))) if plan_epoch == ddl_epoch => FastSelectPlanCache::Compiled {
            epoch: plan_epoch,
            token,
        },
        Ok(Some(_)) | Err(()) => FastSelectPlanCache::Unresolved,
        Ok(None) => {
            if engine.runtime.ddl_epoch() == ddl_epoch {
                FastSelectPlanCache::Ineligible
            } else {
                FastSelectPlanCache::Unresolved
            }
        }
    }
}

fn resolve_fast_insert_cache(
    engine: &OpenEngine,
    sql: &str,
    uses_user_placeholders: bool,
    ddl_epoch: u64,
) -> FastInsertPlanCache {
    if !uses_user_placeholders {
        return FastInsertPlanCache::NotInsert;
    }
    let trimmed = sql.trim_start();
    if trimmed.len() < 12 || !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"INSERT") {
        return FastInsertPlanCache::NotInsert;
    }
    match engine.runtime.resolve_prepared_fast_insert_token(sql) {
        Some((plan_epoch, token)) if plan_epoch == ddl_epoch => FastInsertPlanCache::Compiled {
            epoch: plan_epoch,
            token,
        },
        Some(_) => FastInsertPlanCache::Unresolved,
        None => {
            if engine.runtime.ddl_epoch() == ddl_epoch {
                FastInsertPlanCache::Ineligible
            } else {
                FastInsertPlanCache::Unresolved
            }
        }
    }
}

impl StmtResult {
    fn as_runtime_result(&self) -> Option<&RuntimeQueryResult> {
        match self {
            Self::Direct(r) => Some(r.as_ref()),
            Self::Owned(r) => Some(r),
            Self::FastRows { .. } => None,
        }
    }

    fn row_count(&self) -> usize {
        match self {
            Self::Direct(r) => r.result.records.len(),
            Self::Owned(r) => r.result.records.len(),
            Self::FastRows { rows, .. } => rows.len(),
        }
    }
}

/// Opaque prepared-statement handle owned by one thread/caller at a time.
/// Multiple threads may hold distinct `ReddbStmt` handles against the same
/// `ReddbHandle` and execute concurrently with zero shared locks.
#[repr(C)]
pub struct ReddbStmt {
    engine: Weak<OpenEngine>,
    sql: String,
    prepared_id: PreparedId,
    ddl_epoch: u64,
    uses_user_placeholders: bool,
    session_scoped_sql: bool,
    fast_insert_cache: FastInsertPlanCache,
    fast_select_cache: FastSelectPlanCache,
    params: Vec<Value>,
    result: Option<StmtResult>,
    /// Next row index to hand out on `step`. `None` means the statement has
    /// not yet been executed since `prepare` or `reset`.
    next_row: Option<usize>,
    /// Materialized column projection used only when a row carries overflow
    /// fields or its schema order differs from `result.result.columns`.
    overflow_row: Vec<(Arc<str>, Value)>,
    uses_overflow_row: bool,
    affected_rows: u64,
    #[cfg(test)]
    fast_insert_hits: u64,
    #[cfg(test)]
    fast_insert_tx_hits: u64,
    #[cfg(test)]
    fast_select_hits: u64,
    #[cfg(test)]
    fast_select_doc_hits: u64,
}

impl ReddbStmt {
    fn prepare(engine: &Arc<OpenEngine>, sql: &str) -> Result<Self, (ReddbStatus, String)> {
        #[cfg(not(target_family = "wasm"))]
        if !crate::stack::has_sufficient_stack(crate::stack::MIN_QUERY_INLINE_STACK_BYTES) {
            let engine_cloned = Arc::clone(engine);
            let sql_owned = sql.to_string();
            return engine
                .stack_pool
                .run(crate::stack::MIN_QUERY_INLINE_STACK_BYTES, move || {
                    Self::prepare_inline(&engine_cloned, &sql_owned)
                })
                .map_err(|err| (ReddbStatus::InternalError, err))?;
        }
        Self::prepare_inline(engine, sql)
    }

    fn prepare_inline(engine: &Arc<OpenEngine>, sql: &str) -> Result<Self, (ReddbStatus, String)> {
        let uses_user_placeholders = sql_has_user_placeholder(sql);
        let prepared = if uses_user_placeholders {
            engine.prepared.prepare(&engine.runtime, sql)
        } else {
            engine
                .prepared
                .prepare_auto_parameterized(&engine.runtime, sql)
        }
        .map_err(|error| (ReddbStatus::CallError, error.to_string()))?;

        let ddl_epoch = engine
            .prepared
            .ddl_epoch(prepared.id)
            .unwrap_or_else(|| engine.runtime.ddl_epoch());
        let fast_insert_cache =
            resolve_fast_insert_cache(engine, sql, uses_user_placeholders, ddl_epoch);
        let fast_select_cache =
            resolve_fast_select_cache(engine, sql, uses_user_placeholders, ddl_epoch);

        Ok(Self {
            engine: Arc::downgrade(engine),
            sql: sql.to_string(),
            prepared_id: prepared.id,
            ddl_epoch,
            uses_user_placeholders,
            session_scoped_sql: sql_is_session_scoped(sql),
            fast_insert_cache,
            fast_select_cache,
            params: vec![Value::Null; prepared.parameter_count],
            result: None,
            next_row: None,
            overflow_row: Vec::new(),
            uses_overflow_row: false,
            affected_rows: 0,
            #[cfg(test)]
            fast_insert_hits: 0,
            #[cfg(test)]
            fast_insert_tx_hits: 0,
            #[cfg(test)]
            fast_select_hits: 0,
            #[cfg(test)]
            fast_select_doc_hits: 0,
        })
    }

    fn reset(&mut self) {
        self.result = None;
        self.next_row = None;
        self.overflow_row.clear();
        self.uses_overflow_row = false;
        self.affected_rows = 0;
    }

    fn clear_bindings(&mut self) {
        for slot in &mut self.params {
            *slot = Value::Null;
        }
    }

    fn bind_slot(&mut self, index_1based: u32, value: Value) -> Result<(), (ReddbStatus, String)> {
        let idx = index_1based
            .checked_sub(1)
            .and_then(|v| usize::try_from(v).ok())
            .ok_or_else(|| {
                (
                    ReddbStatus::InvalidArgument,
                    "parameter index is 1-based and must be >= 1".to_string(),
                )
            })?;
        let expected = self.params.len();
        let slot = self.params.get_mut(idx).ok_or_else(|| {
            (
                ReddbStatus::InvalidArgument,
                format!(
                    "parameter index {index_1based} out of range (statement expects {expected})"
                ),
            )
        })?;
        *slot = value;
        Ok(())
    }

    fn step(&mut self) -> Result<c_int, (ReddbStatus, String)> {
        if let Some(next_idx) = self.next_row {
            let has_row = self
                .result
                .as_ref()
                .is_some_and(|r| next_idx < r.row_count());
            if has_row {
                self.next_row = Some(next_idx + 1);
                if !matches!(self.result, Some(StmtResult::FastRows { .. })) {
                    self.prepare_current_row_view();
                }
                return Ok(REDDB_ROW);
            }
            self.uses_overflow_row = false;
            self.overflow_row.clear();
            return Ok(REDDB_DONE);
        }

        let engine = self.engine.upgrade().ok_or_else(|| {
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

        // Refresh prepared entry automatically if DDL epoch advanced after
        // prepare, matching SQLite's transparent statement re-prepare.
        let current_epoch = engine.runtime.ddl_epoch();
        if self.ddl_epoch != current_epoch {
            self.reprepare(&engine)?;
        } else {
            if matches!(self.fast_insert_cache, FastInsertPlanCache::Unresolved) {
                self.fast_insert_cache = resolve_fast_insert_cache(
                    &engine,
                    &self.sql,
                    self.uses_user_placeholders,
                    self.ddl_epoch,
                );
            }
            if matches!(self.fast_select_cache, FastSelectPlanCache::Unresolved) {
                self.fast_select_cache = resolve_fast_select_cache(
                    &engine,
                    &self.sql,
                    self.uses_user_placeholders,
                    self.ddl_epoch,
                );
            }
        }

        match self.execute_on_engine(&engine)? {
            StmtOutcome::FastInsertDml {
                affected_rows,
                in_tx,
            } => {
                #[cfg(test)]
                {
                    self.fast_insert_hits += 1;
                    if in_tx {
                        self.fast_insert_tx_hits += 1;
                    }
                }
                let _ = in_tx;
                engine.mark_dirty();
                self.affected_rows = affected_rows;
                self.result = None;
                self.next_row = Some(0);
                self.uses_overflow_row = false;
                self.overflow_row.clear();
                Ok(REDDB_DONE)
            }
            StmtOutcome::FastSelect {
                columns,
                rows,
                is_document,
            } => {
                #[cfg(test)]
                {
                    self.fast_select_hits += 1;
                    if is_document {
                        self.fast_select_doc_hits += 1;
                    }
                }
                let _ = is_document;
                self.affected_rows = 0;
                self.uses_overflow_row = false;
                self.overflow_row.clear();
                let has_rows = !rows.is_empty();
                self.result = Some(StmtResult::FastRows { columns, rows });
                if has_rows {
                    self.next_row = Some(1);
                    Ok(REDDB_ROW)
                } else {
                    self.next_row = Some(0);
                    Ok(REDDB_DONE)
                }
            }
            StmtOutcome::Result(qr) => {
                let Some(qr_ref) = qr.as_runtime_result() else {
                    self.next_row = Some(0);
                    return Ok(REDDB_DONE);
                };
                if statement_type_may_mutate(qr_ref.statement_type) {
                    engine.mark_dirty();
                }
                self.affected_rows = qr_ref.affected_rows;
                let has_rows = !qr_ref.result.records.is_empty();
                self.result = Some(qr);
                if has_rows {
                    self.next_row = Some(1);
                    self.prepare_current_row_view();
                    Ok(REDDB_ROW)
                } else {
                    self.next_row = Some(0);
                    self.uses_overflow_row = false;
                    self.overflow_row.clear();
                    Ok(REDDB_DONE)
                }
            }
        }
    }

    fn reprepare(&mut self, engine: &Arc<OpenEngine>) -> Result<(), (ReddbStatus, String)> {
        engine.prepared.release(self.prepared_id);
        let uses_user = self.uses_user_placeholders;
        let prepared = {
            #[cfg(not(target_family = "wasm"))]
            {
                if !crate::stack::has_sufficient_stack(crate::stack::MIN_QUERY_INLINE_STACK_BYTES) {
                    let engine_cloned = Arc::clone(engine);
                    let sql_owned = self.sql.clone();
                    engine
                        .stack_pool
                        .run(crate::stack::MIN_QUERY_INLINE_STACK_BYTES, move || {
                            if uses_user {
                                engine_cloned
                                    .prepared
                                    .prepare(&engine_cloned.runtime, &sql_owned)
                            } else {
                                engine_cloned
                                    .prepared
                                    .prepare_auto_parameterized(&engine_cloned.runtime, &sql_owned)
                            }
                        })
                        .map_err(|err| (ReddbStatus::InternalError, err))?
                        .map_err(|error| (ReddbStatus::CallError, error.to_string()))?
                } else if uses_user {
                    engine
                        .prepared
                        .prepare(&engine.runtime, &self.sql)
                        .map_err(|error| (ReddbStatus::CallError, error.to_string()))?
                } else {
                    engine
                        .prepared
                        .prepare_auto_parameterized(&engine.runtime, &self.sql)
                        .map_err(|error| (ReddbStatus::CallError, error.to_string()))?
                }
            }
            #[cfg(target_family = "wasm")]
            {
                if uses_user {
                    engine
                        .prepared
                        .prepare(&engine.runtime, &self.sql)
                        .map_err(|error| (ReddbStatus::CallError, error.to_string()))?
                } else {
                    engine
                        .prepared
                        .prepare_auto_parameterized(&engine.runtime, &self.sql)
                        .map_err(|error| (ReddbStatus::CallError, error.to_string()))?
                }
            }
        };
        self.prepared_id = prepared.id;
        self.ddl_epoch = engine
            .prepared
            .ddl_epoch(prepared.id)
            .unwrap_or_else(|| engine.runtime.ddl_epoch());
        self.fast_insert_cache = resolve_fast_insert_cache(
            engine,
            &self.sql,
            self.uses_user_placeholders,
            self.ddl_epoch,
        );
        self.fast_select_cache = resolve_fast_select_cache(
            engine,
            &self.sql,
            self.uses_user_placeholders,
            self.ddl_epoch,
        );
        if self.params.len() != prepared.parameter_count {
            self.params.resize(prepared.parameter_count, Value::Null);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn fast_insert_hit_counts(&self) -> (u64, u64) {
        (self.fast_insert_hits, self.fast_insert_tx_hits)
    }

    #[cfg(test)]
    pub(crate) fn fast_select_hit_counts(&self) -> (u64, u64) {
        (self.fast_select_hits, self.fast_select_doc_hits)
    }

    fn execute_on_engine(
        &mut self,
        engine: &Arc<OpenEngine>,
    ) -> Result<StmtOutcome, (ReddbStatus, String)> {
        let fast_insert_token = match &self.fast_insert_cache {
            FastInsertPlanCache::Compiled { epoch, token } if *epoch == self.ddl_epoch => {
                Some(token)
            }
            _ => None,
        };
        let fast_select_token = match &self.fast_select_cache {
            FastSelectPlanCache::Compiled { epoch, token } if *epoch == self.ddl_epoch => {
                Some(token)
            }
            _ => None,
        };
        #[cfg(not(target_family = "wasm"))]
        if !crate::stack::has_sufficient_stack(crate::stack::MIN_QUERY_INLINE_STACK_BYTES) {
            let engine_cloned = Arc::clone(engine);
            let sql = self.sql.clone();
            let prepared_id = self.prepared_id;
            let uses_user = self.uses_user_placeholders;
            let session_scoped = self.session_scoped_sql;
            let fast_insert_token = fast_insert_token.map(Arc::clone);
            let fast_select_token = fast_select_token.map(Arc::clone);
            let params = std::mem::take(&mut self.params);
            let (params, outcome) = engine
                .stack_pool
                .run(crate::stack::MIN_QUERY_INLINE_STACK_BYTES, move || {
                    let res = execute_prepared_core(
                        &engine_cloned,
                        &sql,
                        prepared_id,
                        uses_user,
                        session_scoped,
                        fast_insert_token.as_deref(),
                        fast_select_token.as_deref(),
                        &params,
                    );
                    (params, res)
                })
                .map_err(|err| (ReddbStatus::InternalError, err))?;
            self.params = params;
            return outcome;
        }
        execute_prepared_core(
            engine,
            &self.sql,
            self.prepared_id,
            self.uses_user_placeholders,
            self.session_scoped_sql,
            fast_insert_token.map(Arc::as_ref),
            fast_select_token.map(Arc::as_ref),
            &self.params,
        )
    }

    fn current_record(&self) -> Option<&UnifiedRecord> {
        let current_idx = self.next_row?.checked_sub(1)?;
        self.result
            .as_ref()?
            .as_runtime_result()?
            .result
            .records
            .get(current_idx)
    }

    fn prepare_current_row_view(&mut self) {
        self.overflow_row.clear();
        self.uses_overflow_row = false;
        let Some(result) = self.result.as_ref().and_then(StmtResult::as_runtime_result) else {
            return;
        };
        let Some(current_idx) = self.next_row.and_then(|idx| idx.checked_sub(1)) else {
            return;
        };
        let Some(record) = result.result.records.get(current_idx) else {
            return;
        };
        // Fast path (99.9% of SQL queries): columnar record with no overflow
        // and columns already matching the SQL projection order -> O(1) slice
        // indexing with zero heap allocations!
        let proj = &result.result.columns;
        let fast_aligned = record.overflow().is_none()
            && (proj.is_empty()
                || (record.columns().len() == proj.len()
                    && record
                        .columns()
                        .iter()
                        .zip(proj.iter())
                        .all(|(col, expected)| col.as_ref() == expected.as_str())));
        if fast_aligned {
            return;
        }
        self.uses_overflow_row = true;
        if !proj.is_empty() {
            for col in proj {
                let value = record.get(col).cloned().unwrap_or(Value::Null);
                self.overflow_row.push((Arc::from(col.as_str()), value));
            }
        } else {
            let mut entries: Vec<(Arc<str>, Value)> = record
                .iter_fields()
                .map(|(k, v)| (Arc::clone(k), v.clone()))
                .collect();
            entries.sort_by(|a, b| a.0.as_ref().cmp(b.0.as_ref()));
            self.overflow_row = entries;
        }
    }

    fn column_count(&self) -> usize {
        if let Some(StmtResult::FastRows { columns, rows }) = self.result.as_ref() {
            return self
                .next_row
                .and_then(|idx| idx.checked_sub(1))
                .and_then(|idx| rows.get(idx))
                .map_or(0, |_| columns.len());
        }
        if self.uses_overflow_row {
            self.overflow_row.len()
        } else {
            self.current_record()
                .map_or(0, |record| record.schema_values().len())
        }
    }

    fn column_name_at(&self, col_index: usize) -> Option<&str> {
        if let Some(StmtResult::FastRows { columns, rows }) = self.result.as_ref() {
            let current_idx = self.next_row?.checked_sub(1)?;
            rows.get(current_idx)?;
            return columns.get(col_index).map(AsRef::as_ref);
        }
        if self.uses_overflow_row {
            self.overflow_row.get(col_index).map(|(k, _)| k.as_ref())
        } else {
            self.current_record()?
                .columns()
                .get(col_index)
                .map(AsRef::as_ref)
        }
    }

    fn column_value_at(&self, col_index: usize) -> Option<&Value> {
        if let Some(StmtResult::FastRows { rows, .. }) = self.result.as_ref() {
            let current_idx = self.next_row?.checked_sub(1)?;
            return rows.get(current_idx)?.get(col_index);
        }
        if self.uses_overflow_row {
            self.overflow_row.get(col_index).map(|(_, v)| v)
        } else {
            self.current_record()?.schema_values().get(col_index)
        }
    }
}

impl Drop for ReddbStmt {
    fn drop(&mut self) {
        if let Some(engine) = self.engine.upgrade() {
            engine.prepared.release(self.prepared_id);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_prepared_core(
    engine: &OpenEngine,
    sql: &str,
    prepared_id: PreparedId,
    uses_user_placeholders: bool,
    session_scoped_sql: bool,
    fast_insert_token: Option<&(dyn std::any::Any + Send + Sync)>,
    fast_select_token: Option<&(dyn std::any::Any + Send + Sync)>,
    params: &[Value],
) -> Result<StmtOutcome, (ReddbStatus, String)> {
    let run_direct = |in_tx: bool| -> Result<StmtOutcome, (ReddbStatus, String)> {
        if let Some(token) = fast_insert_token {
            if let Some(res) = engine
                .runtime
                .try_execute_prepared_fast_insert_token(token, params)
            {
                return res
                    .map(|affected_rows| StmtOutcome::FastInsertDml {
                        affected_rows,
                        in_tx,
                    })
                    .map_err(|error| (ReddbStatus::CallError, error.to_string()));
            }
        }
        if !in_tx {
            if let Some(token) = fast_select_token {
                if let Some(res) = engine
                    .runtime
                    .try_execute_prepared_fast_select_token(token, params)
                {
                    return res
                        .map(|(columns, rows, is_document)| StmtOutcome::FastSelect {
                            columns,
                            rows,
                            is_document,
                        })
                        .map_err(|error| (ReddbStatus::CallError, error.to_string()));
                }
            }
        }
        if uses_user_placeholders || params.is_empty() {
            engine
                .runtime
                .execute_query_with_params(sql, params)
                .map(|r| StmtOutcome::Result(StmtResult::Direct(Box::new(r))))
                .map_err(|error| (ReddbStatus::CallError, error.to_string()))
        } else {
            let param_values = params.iter().map(value_to_param_value).collect();
            QueryRequestExecutor::new(&engine.runtime, &engine.prepared)
                .execute(QueryRequest::prepared(prepared_id, param_values))
                .map(|r| StmtOutcome::Result(StmtResult::Owned(r)))
                .map_err(|error| (ReddbStatus::CallError, error.to_string()))
        }
    };

    let tx_active = engine.tx_active();
    if session_scoped_sql || tx_active {
        engine.with_sql_tx_connection(|| run_direct(tx_active))
    } else {
        run_direct(false)
    }
}

fn value_to_param_value(value: &Value) -> ParamValue {
    match value {
        Value::Null => ParamValue::Null,
        Value::Boolean(b) => ParamValue::Bool(*b),
        Value::Integer(n) | Value::BigInt(n) => ParamValue::Int64(*n),
        Value::UnsignedInteger(n) => ParamValue::UInt64(*n),
        Value::Float(f) => ParamValue::Float64(*f),
        Value::Decimal(d) => ParamValue::DecimalText(Value::Decimal(*d).display_string()),
        Value::DecimalText(s) => ParamValue::DecimalText(s.clone()),
        Value::Text(s) => ParamValue::Text(s.to_string()),
        Value::Blob(b) => ParamValue::Bytes(b.clone()),
        Value::Vector(v) => ParamValue::Vector(v.clone()),
        Value::Array(a) => ParamValue::Array(a.clone()),
        Value::Json(j) => ParamValue::Json(j.clone()),
        Value::Timestamp(t) => ParamValue::Timestamp(*t),
        Value::TimestampMs(t) => ParamValue::TimestampMs(*t),
        Value::Uuid(u) => ParamValue::Uuid(*u),
        other => ParamValue::Text(other.to_string()),
    }
}

pub(crate) fn value_type_code(value: &Value) -> ReddbValueType {
    match value {
        Value::Null => ReddbValueType::Null,
        Value::Boolean(_) => ReddbValueType::Bool,
        Value::Integer(_)
        | Value::BigInt(_)
        | Value::Timestamp(_)
        | Value::TimestampMs(_)
        | Value::Duration(_) => ReddbValueType::Int64,
        Value::UnsignedInteger(_) => ReddbValueType::Uint64,
        Value::Float(_) => ReddbValueType::Float64,
        Value::Blob(_) | Value::Json(_) | Value::Uuid(_) => ReddbValueType::Blob,
        _ => ReddbValueType::Text,
    }
}

pub(crate) fn value_borrowed_str(value: &Value) -> Option<&str> {
    match value {
        Value::Text(s) => Some(s.as_ref()),
        Value::Email(s)
        | Value::Url(s)
        | Value::NodeRef(s)
        | Value::EdgeRef(s)
        | Value::DecimalText(s) => Some(s.as_str()),
        _ => None,
    }
}

pub(crate) fn value_borrowed_bytes(value: &Value) -> Option<&[u8]> {
    match value {
        Value::Blob(bytes) | Value::Json(bytes) => Some(bytes.as_slice()),
        Value::Uuid(bytes) => Some(bytes.as_slice()),
        _ => value_borrowed_str(value).map(str::as_bytes),
    }
}

pub(crate) fn value_as_bool(value: &Value) -> i32 {
    match value {
        Value::Boolean(b) => i32::from(*b),
        Value::Integer(n) | Value::BigInt(n) => i32::from(*n != 0),
        Value::UnsignedInteger(n) => i32::from(*n != 0),
        _ => 0,
    }
}

pub(crate) fn value_as_int64(value: &Value) -> i64 {
    match value {
        Value::Integer(n)
        | Value::BigInt(n)
        | Value::Timestamp(n)
        | Value::TimestampMs(n)
        | Value::Duration(n) => *n,
        Value::UnsignedInteger(n) => i64::try_from(*n).unwrap_or(i64::MAX),
        Value::Boolean(b) => i64::from(*b),
        #[allow(clippy::cast_possible_truncation)]
        Value::Float(f) if f.is_finite() => *f as i64,
        _ => 0,
    }
}

pub(crate) fn value_as_uint64(value: &Value) -> u64 {
    match value {
        Value::UnsignedInteger(n) => *n,
        Value::Integer(n) | Value::BigInt(n) => u64::try_from(*n).unwrap_or(0),
        Value::Boolean(b) => u64::from(*b),
        _ => 0,
    }
}

pub(crate) fn value_as_double(value: &Value) -> f64 {
    match value {
        Value::Float(f) => *f,
        #[allow(clippy::cast_precision_loss)]
        Value::Integer(n) | Value::BigInt(n) => *n as f64,
        #[allow(clippy::cast_precision_loss)]
        Value::UnsignedInteger(n) => *n as f64,
        Value::Boolean(true) => 1.0,
        _ => 0.0,
    }
}

// ---------------------------------------------------------------------------
// Additive C ABI Exports (100% backward-compatible with REDDB_ABI_VERSION 1)
// ---------------------------------------------------------------------------

/// Prepare a SQL statement for direct binary parameter binding and execution.
///
/// # Safety
///
/// `handle` must be a live handle from `reddb_open`, `sql` a NUL-terminated
/// UTF-8 string, `out_stmt` writable storage, and `out_error` NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_prepare(
    handle: *mut ReddbHandle,
    sql: *const c_char,
    out_stmt: *mut *mut ReddbStmt,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_output(out_stmt);
    ffi_status(out_error, || {
        if handle.is_null() || sql.is_null() || out_stmt.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "handle, sql, and out_stmt must not be NULL".to_string(),
            ));
        }
        // SAFETY: guaranteed by C ABI contract.
        let handle = unsafe { &*handle };
        // SAFETY: guaranteed by C ABI contract.
        let sql = unsafe { CStr::from_ptr(sql) }.to_str().map_err(|_| {
            (
                ReddbStatus::InvalidArgument,
                "sql must be valid UTF-8".to_string(),
            )
        })?;
        let engine = handle.get_engine()?;
        let stmt = ReddbStmt::prepare(&engine, sql)?;
        // SAFETY: `out_stmt` was validated non-null above.
        unsafe { ptr::write(out_stmt, Box::into_raw(Box::new(stmt))) };
        Ok(())
    }) as c_int
}

/// Return the number of positional parameters expected by `stmt`.
///
/// # Safety
///
/// `stmt` must be NULL or a live pointer returned by `reddb_prepare`.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_param_count(stmt: *const ReddbStmt) -> u32 {
    if stmt.is_null() {
        return 0;
    }
    // SAFETY: guaranteed by C ABI contract.
    let stmt = unsafe { &*stmt };
    u32::try_from(stmt.params.len()).unwrap_or(u32::MAX)
}

/// Reset the row cursor of `stmt` for re-execution (retaining parameter bindings).
///
/// # Safety
///
/// `stmt` must be a live pointer returned by `reddb_prepare`.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_reset(stmt: *mut ReddbStmt) -> c_int {
    if stmt.is_null() {
        return ReddbStatus::InvalidArgument as c_int;
    }
    // SAFETY: guaranteed by C ABI contract.
    unsafe { (&mut *stmt).reset() };
    ReddbStatus::Ok as c_int
}

/// Reset all bound parameter slots back to `NULL`.
///
/// # Safety
///
/// `stmt` must be a live pointer returned by `reddb_prepare`.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_clear_bindings(stmt: *mut ReddbStmt) -> c_int {
    if stmt.is_null() {
        return ReddbStatus::InvalidArgument as c_int;
    }
    // SAFETY: guaranteed by C ABI contract.
    unsafe { (&mut *stmt).clear_bindings() };
    ReddbStatus::Ok as c_int
}

/// Bind `NULL` to 1-based parameter `index`.
///
/// # Safety
///
/// `stmt` must be a live pointer returned by `reddb_prepare`.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_bind_null(stmt: *mut ReddbStmt, index: u32) -> c_int {
    if stmt.is_null() {
        return ReddbStatus::InvalidArgument as c_int;
    }
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&mut *stmt).bind_slot(index, Value::Null) } {
        Ok(()) => ReddbStatus::Ok as c_int,
        Err((status, _)) => status as c_int,
    }
}

/// Bind a boolean (`0` = false, non-zero = true) to 1-based parameter `index`.
///
/// # Safety
///
/// `stmt` must be a live pointer returned by `reddb_prepare`.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_bind_bool(
    stmt: *mut ReddbStmt,
    index: u32,
    value: i32,
) -> c_int {
    if stmt.is_null() {
        return ReddbStatus::InvalidArgument as c_int;
    }
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&mut *stmt).bind_slot(index, Value::Boolean(value != 0)) } {
        Ok(()) => ReddbStatus::Ok as c_int,
        Err((status, _)) => status as c_int,
    }
}

/// Bind a signed 64-bit integer to 1-based parameter `index`.
///
/// # Safety
///
/// `stmt` must be a live pointer returned by `reddb_prepare`.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_bind_int64(
    stmt: *mut ReddbStmt,
    index: u32,
    value: i64,
) -> c_int {
    if stmt.is_null() {
        return ReddbStatus::InvalidArgument as c_int;
    }
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&mut *stmt).bind_slot(index, Value::Integer(value)) } {
        Ok(()) => ReddbStatus::Ok as c_int,
        Err((status, _)) => status as c_int,
    }
}

/// Bind an unsigned 64-bit integer to 1-based parameter `index`.
///
/// # Safety
///
/// `stmt` must be a live pointer returned by `reddb_prepare`.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_bind_uint64(
    stmt: *mut ReddbStmt,
    index: u32,
    value: u64,
) -> c_int {
    if stmt.is_null() {
        return ReddbStatus::InvalidArgument as c_int;
    }
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&mut *stmt).bind_slot(index, Value::UnsignedInteger(value)) } {
        Ok(()) => ReddbStatus::Ok as c_int,
        Err((status, _)) => status as c_int,
    }
}

/// Bind an IEEE-754 `f64` to 1-based parameter `index`.
///
/// # Safety
///
/// `stmt` must be a live pointer returned by `reddb_prepare`.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_bind_double(
    stmt: *mut ReddbStmt,
    index: u32,
    value: f64,
) -> c_int {
    if stmt.is_null() {
        return ReddbStatus::InvalidArgument as c_int;
    }
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&mut *stmt).bind_slot(index, Value::Float(value)) } {
        Ok(()) => ReddbStatus::Ok as c_int,
        Err((status, _)) => status as c_int,
    }
}

/// Bind UTF-8 text to 1-based parameter `index`.
///
/// When `len == usize::MAX`, `utf8` is treated as a NUL-terminated C string.
///
/// # Safety
///
/// `stmt` must be live; when `len == usize::MAX`, `utf8` must be NUL-terminated;
/// otherwise `utf8` must point to `len` readable bytes (or be NULL if `len == 0`).
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_bind_text(
    stmt: *mut ReddbStmt,
    index: u32,
    utf8: *const c_char,
    len: usize,
) -> c_int {
    if stmt.is_null() {
        return ReddbStatus::InvalidArgument as c_int;
    }
    let text = if utf8.is_null() {
        if len == 0 {
            ""
        } else {
            return ReddbStatus::InvalidArgument as c_int;
        }
    } else if len == usize::MAX {
        // SAFETY: caller passed `SIZE_MAX`, guaranteeing NUL termination.
        match unsafe { CStr::from_ptr(utf8) }.to_str() {
            Ok(s) => s,
            Err(_) => return ReddbStatus::InvalidArgument as c_int,
        }
    } else {
        // SAFETY: caller guaranteed `len` readable bytes at `utf8`.
        let bytes = unsafe { std::slice::from_raw_parts(utf8.cast::<u8>(), len) };
        match std::str::from_utf8(bytes) {
            Ok(s) => s,
            Err(_) => return ReddbStatus::InvalidArgument as c_int,
        }
    };
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&mut *stmt).bind_slot(index, Value::text(text)) } {
        Ok(()) => ReddbStatus::Ok as c_int,
        Err((status, _)) => status as c_int,
    }
}

/// Bind raw bytes (`BLOB`) to 1-based parameter `index`.
///
/// # Safety
///
/// `stmt` must be live; `bytes` must point to `len` readable bytes (or be NULL
/// when `len == 0`).
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_bind_blob(
    stmt: *mut ReddbStmt,
    index: u32,
    bytes: *const u8,
    len: usize,
) -> c_int {
    if stmt.is_null() {
        return ReddbStatus::InvalidArgument as c_int;
    }
    let payload = if bytes.is_null() {
        if len == 0 {
            Vec::new()
        } else {
            return ReddbStatus::InvalidArgument as c_int;
        }
    } else {
        // SAFETY: caller guaranteed `len` readable bytes at `bytes`.
        unsafe { std::slice::from_raw_parts(bytes, len) }.to_vec()
    };
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&mut *stmt).bind_slot(index, Value::Blob(payload)) } {
        Ok(()) => ReddbStatus::Ok as c_int,
        Err((status, _)) => status as c_int,
    }
}

/// Execute `stmt` (on first call after `prepare`/`reset`) or advance to the
/// next result row. Returns `REDDB_ROW` (`100`), `REDDB_DONE` (`101`), or a
/// `ReddbStatus` error code (`1..4`).
///
/// # Safety
///
/// `stmt` must be live; `out_error` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_step(
    stmt: *mut ReddbStmt,
    out_error: *mut *mut c_char,
) -> c_int {
    clear_output(out_error);
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if stmt.is_null() {
            return Err((
                ReddbStatus::InvalidArgument,
                "stmt must not be NULL".to_string(),
            ));
        }
        // SAFETY: guaranteed by C ABI contract.
        unsafe { (&mut *stmt).step() }
    })) {
        Ok(Ok(code)) => code,
        Ok(Err((status, message))) => {
            crate::write_error(out_error, message);
            status as c_int
        }
        Err(_) => {
            crate::write_error(out_error, "panic inside the embedded RedDB ABI");
            ReddbStatus::InternalError as c_int
        }
    }
}

/// Return the number of affected rows from the most recent execution of `stmt`.
///
/// # Safety
///
/// `stmt` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_affected_rows(stmt: *const ReddbStmt) -> u64 {
    if stmt.is_null() {
        return 0;
    }
    // SAFETY: guaranteed by C ABI contract.
    unsafe { (&*stmt).affected_rows }
}

/// Return the number of columns in the current row of `stmt`.
///
/// # Safety
///
/// `stmt` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_column_count(stmt: *const ReddbStmt) -> u32 {
    if stmt.is_null() {
        return 0;
    }
    // SAFETY: guaranteed by C ABI contract.
    let count = unsafe { (&*stmt).column_count() };
    u32::try_from(count).unwrap_or(u32::MAX)
}

/// Borrow the UTF-8 column name bytes for 0-based `col_index`.
///
/// # Safety
///
/// `stmt` must be NULL or live; `out_len` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_column_name(
    stmt: *const ReddbStmt,
    col_index: u32,
    out_len: *mut usize,
) -> *const c_char {
    if !out_len.is_null() {
        // SAFETY: caller supplied writable `out_len`.
        unsafe { ptr::write(out_len, 0) };
    }
    if stmt.is_null() {
        return ptr::null();
    }
    let Some(idx) = usize::try_from(col_index).ok() else {
        return ptr::null();
    };
    // SAFETY: guaranteed by C ABI contract.
    let Some(name) = (unsafe { (&*stmt).column_name_at(idx) }) else {
        return ptr::null();
    };
    if !out_len.is_null() {
        // SAFETY: caller supplied writable `out_len`.
        unsafe { ptr::write(out_len, name.len()) };
    }
    name.as_ptr().cast::<c_char>()
}

/// Return the `ReddbValueType` of column `col_index` in the current row.
///
/// # Safety
///
/// `stmt` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_column_type(stmt: *const ReddbStmt, col_index: u32) -> c_int {
    if stmt.is_null() {
        return ReddbValueType::Null as c_int;
    }
    let Some(idx) = usize::try_from(col_index).ok() else {
        return ReddbValueType::Null as c_int;
    };
    // SAFETY: guaranteed by C ABI contract.
    let kind =
        unsafe { (&*stmt).column_value_at(idx) }.map_or(ReddbValueType::Null, value_type_code);
    kind as c_int
}

/// Read column `col_index` as a boolean (`0` or `1`).
///
/// # Safety
///
/// `stmt` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_column_bool(stmt: *const ReddbStmt, col_index: u32) -> i32 {
    if stmt.is_null() {
        return 0;
    }
    let Some(idx) = usize::try_from(col_index).ok() else {
        return 0;
    };
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&*stmt).column_value_at(idx) } {
        Some(Value::Boolean(b)) => i32::from(*b),
        Some(Value::Integer(n) | Value::BigInt(n)) => i32::from(*n != 0),
        Some(Value::UnsignedInteger(n)) => i32::from(*n != 0),
        _ => 0,
    }
}

/// Read column `col_index` as a signed 64-bit integer.
///
/// # Safety
///
/// `stmt` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_column_int64(stmt: *const ReddbStmt, col_index: u32) -> i64 {
    if stmt.is_null() {
        return 0;
    }
    let Some(idx) = usize::try_from(col_index).ok() else {
        return 0;
    };
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&*stmt).column_value_at(idx) } {
        Some(
            Value::Integer(n)
            | Value::BigInt(n)
            | Value::Timestamp(n)
            | Value::TimestampMs(n)
            | Value::Duration(n),
        ) => *n,
        Some(Value::UnsignedInteger(n)) => i64::try_from(*n).unwrap_or(i64::MAX),
        Some(Value::Boolean(b)) => i64::from(*b),
        #[allow(clippy::cast_possible_truncation)]
        Some(Value::Float(f)) if f.is_finite() => *f as i64,
        _ => 0,
    }
}

/// Read column `col_index` as an unsigned 64-bit integer.
///
/// # Safety
///
/// `stmt` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_column_uint64(stmt: *const ReddbStmt, col_index: u32) -> u64 {
    if stmt.is_null() {
        return 0;
    }
    let Some(idx) = usize::try_from(col_index).ok() else {
        return 0;
    };
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&*stmt).column_value_at(idx) } {
        Some(Value::UnsignedInteger(n)) => *n,
        Some(Value::Integer(n) | Value::BigInt(n)) => u64::try_from(*n).unwrap_or(0),
        Some(Value::Boolean(b)) => u64::from(*b),
        _ => 0,
    }
}

/// Read column `col_index` as an IEEE-754 `f64`.
///
/// # Safety
///
/// `stmt` must be NULL or live.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_column_double(stmt: *const ReddbStmt, col_index: u32) -> f64 {
    if stmt.is_null() {
        return 0.0;
    }
    let Some(idx) = usize::try_from(col_index).ok() else {
        return 0.0;
    };
    // SAFETY: guaranteed by C ABI contract.
    match unsafe { (&*stmt).column_value_at(idx) } {
        Some(Value::Float(f)) => *f,
        Some(Value::Integer(n) | Value::BigInt(n)) => *n as f64,
        Some(Value::UnsignedInteger(n)) => *n as f64,
        Some(Value::Boolean(true)) => 1.0,
        _ => 0.0,
    }
}

/// Borrow UTF-8 bytes directly from column `col_index` with zero allocations.
///
/// # Safety
///
/// `stmt` must be NULL or live; `out_len` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_column_text(
    stmt: *const ReddbStmt,
    col_index: u32,
    out_len: *mut usize,
) -> *const c_char {
    if !out_len.is_null() {
        // SAFETY: caller supplied writable `out_len`.
        unsafe { ptr::write(out_len, 0) };
    }
    if stmt.is_null() {
        return ptr::null();
    }
    let Some(idx) = usize::try_from(col_index).ok() else {
        return ptr::null();
    };
    // SAFETY: guaranteed by C ABI contract.
    let Some(text) = unsafe { (&*stmt).column_value_at(idx) }.and_then(value_borrowed_str) else {
        return ptr::null();
    };
    if !out_len.is_null() {
        // SAFETY: caller supplied writable `out_len`.
        unsafe { ptr::write(out_len, text.len()) };
    }
    text.as_ptr().cast::<c_char>()
}

/// Borrow raw bytes directly from column `col_index` with zero allocations.
///
/// # Safety
///
/// `stmt` must be NULL or live; `out_len` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_column_blob(
    stmt: *const ReddbStmt,
    col_index: u32,
    out_len: *mut usize,
) -> *const u8 {
    if !out_len.is_null() {
        // SAFETY: caller supplied writable `out_len`.
        unsafe { ptr::write(out_len, 0) };
    }
    if stmt.is_null() {
        return ptr::null();
    }
    let Some(idx) = usize::try_from(col_index).ok() else {
        return ptr::null();
    };
    // SAFETY: guaranteed by C ABI contract.
    let Some(bytes) = unsafe { (&*stmt).column_value_at(idx) }.and_then(value_borrowed_bytes)
    else {
        return ptr::null();
    };
    if !out_len.is_null() {
        // SAFETY: caller supplied writable `out_len`.
        unsafe { ptr::write(out_len, bytes.len()) };
    }
    bytes.as_ptr()
}

/// Destroy a prepared statement. Passing NULL is safe.
///
/// # Safety
///
/// `stmt` must be NULL or a live pointer returned by `reddb_prepare`, passed at
/// most once.
#[no_mangle]
pub unsafe extern "C" fn reddb_stmt_finalize(stmt: *mut ReddbStmt) {
    if !stmt.is_null() {
        // SAFETY: ownership transfers back to Rust for destruction.
        drop(unsafe { Box::from_raw(stmt) });
    }
}
