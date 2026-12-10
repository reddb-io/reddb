//! Fast-path entity lookup, compiled indexed point lookup, plan-cache invalidation, and DDL epoch.
//!
//! Extracted verbatim from `impl_core.rs` (impl_core slice 9/10, issue #1630).
//! Houses the string-pattern `try_fast_entity_lookup`, the compiled
//! `try_fast_param_indexed_lookup` / `try_fast_literal_indexed_lookup`,
//! `invalidate_plan_cache`, the monotonic `ddl_epoch` reader, and
//! `clear_table_planner_stats`.
use super::execution_context::{
    current_auth_identity, current_tenant, entity_visible_under_current_snapshot,
};
use super::impl_core::has_scope_override_active;
use super::mvcc::current_connection_id;
use super::*;
use reddb_rql::ast::{
    BinOp, CompareOp, Expr, FieldRef, Filter, Projection, QueryExpr, TableSource,
};
use reddb_rql::sql_lowering::{effective_table_filter, effective_table_projections};
use reddb_types::{DataType, Value};

const FAST_POINT_LOOKUP_CACHE_MAX: usize = 512;

#[derive(Clone)]
pub(super) struct FastPointLookupCacheEntry {
    epoch: u64,
    plan: Option<Arc<FastPointLookupPlan>>,
}

pub(super) struct FastPointLookupPlan {
    table: String,
    hash_index_name: Arc<str>,
    is_unique_index: bool,
    filter_col_idx: usize,
    filter_col_type: Option<DataType>,
    out_columns: Vec<String>,
    out_schema: Arc<Vec<Arc<str>>>,
    out_col_indices: Vec<usize>,
    expected_row_schema: Arc<Vec<String>>,
    limit: Option<usize>,
}

enum StackHashKey<'a> {
    Bytes8([u8; 8]),
    Bytes16([u8; 16]),
    Byte1([u8; 1]),
    Slice(&'a [u8]),
}

impl<'a> StackHashKey<'a> {
    #[inline]
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Bytes8(b) => b,
            Self::Bytes16(b) => b,
            Self::Byte1(b) => b,
            Self::Slice(s) => s,
        }
    }
}

/// Split an autocommit SQL literal point lookup of the form
/// `SELECT ... FROM ... WHERE <col> = <integer>[;]` into `(template_with_$1, Value::Integer(n))`
/// without parsing the whole query. The resulting template is validated by the real
/// RQL parser once when compiled into `fast_point_lookup_cache`.
fn split_trailing_int_eq_literal(query: &str) -> Option<(String, Value)> {
    let trimmed = query.trim().trim_end_matches(';').trim_end();
    if trimmed.len() < 16 {
        return None;
    }
    let bytes = trimmed.as_bytes();
    let mut i = bytes.len();
    while i > 0 && bytes[i - 1].is_ascii_digit() {
        i -= 1;
    }
    if i == bytes.len() {
        return None;
    }
    if i > 0 && bytes[i - 1] == b'-' {
        i -= 1;
    }
    let num_str = &trimmed[i..];
    let n: i64 = num_str.parse().ok()?;
    let before_num = trimmed[..i].trim_end();
    if !before_num.ends_with('=') {
        return None;
    }
    // Reject `!=`, `<=`, `>=`, `<>`
    let before_eq = before_num[..before_num.len() - 1].as_bytes();
    if matches!(before_eq.last(), Some(b'!' | b'<' | b'>' | b'=')) {
        return None;
    }
    let mut template = String::with_capacity(before_num.len() + 3);
    template.push_str(before_num);
    template.push_str(" $1");
    Some((template, Value::Integer(n)))
}

fn coerce_point_param<'a>(
    param: &'a Value,
    col_type: Option<DataType>,
) -> Option<std::borrow::Cow<'a, Value>> {
    use std::borrow::Cow;
    if param.is_null() {
        return None;
    }
    match (col_type, param) {
        (Some(DataType::BigInt), Value::Integer(n)) => Some(Cow::Owned(Value::BigInt(*n))),
        (Some(DataType::BigInt), Value::BigInt(_)) => Some(Cow::Borrowed(param)),
        (Some(DataType::BigInt), Value::UnsignedInteger(u)) => {
            i64::try_from(*u).ok().map(|n| Cow::Owned(Value::BigInt(n)))
        }
        (Some(DataType::Integer), Value::Integer(_)) => Some(Cow::Borrowed(param)),
        (Some(DataType::Integer), Value::BigInt(n)) => Some(Cow::Owned(Value::Integer(*n))),
        (Some(DataType::UnsignedInteger), Value::UnsignedInteger(_)) => Some(Cow::Borrowed(param)),
        (Some(DataType::UnsignedInteger), Value::Integer(n)) if *n >= 0 => {
            Some(Cow::Owned(Value::UnsignedInteger(*n as u64)))
        }
        (Some(DataType::Uuid), Value::Uuid(_)) => Some(Cow::Borrowed(param)),
        (Some(DataType::Uuid), Value::Text(text)) => {
            reddb_types::coerce::coerce(text, DataType::Uuid, None)
                .ok()
                .map(Cow::Owned)
        }
        (Some(DataType::Text), Value::Text(_)) => Some(Cow::Borrowed(param)),
        (Some(DataType::Boolean), Value::Boolean(_)) => Some(Cow::Borrowed(param)),
        (
            None,
            Value::Integer(_)
            | Value::BigInt(_)
            | Value::UnsignedInteger(_)
            | Value::Text(_)
            | Value::Uuid(_)
            | Value::Boolean(_),
        ) => Some(Cow::Borrowed(param)),
        _ => None,
    }
}

fn encode_stack_hash_key(val: &Value) -> Option<StackHashKey<'_>> {
    match val {
        Value::Integer(n) | Value::BigInt(n) => Some(StackHashKey::Bytes8(n.to_le_bytes())),
        Value::UnsignedInteger(n) => Some(StackHashKey::Bytes8(n.to_le_bytes())),
        Value::Uuid(bytes) => Some(StackHashKey::Bytes16(*bytes)),
        Value::Boolean(b) => Some(StackHashKey::Byte1([u8::from(*b)])),
        Value::Text(s) => Some(StackHashKey::Slice(s.as_bytes())),
        _ => None,
    }
}

impl RedDBRuntime {
    /// Compiled zero-AST-clone fast path for single-equality hash-indexed point lookups:
    /// `SELECT <cols> FROM <table> WHERE <indexed_col> = $1 [LIMIT N]`.
    ///
    /// Bypasses per-call AST cloning, `StatementExecutionFrame` allocation, and
    /// `SnapshotManager::state.write()` horizon locks while preserving MVCC visibility,
    /// schema/DDL invalidation, cancellation, RLS, IAM/auth, tenant isolation, and
    /// exact hash-collision verification.
    pub(crate) fn try_fast_param_indexed_lookup(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if params.len() != 1 {
            return None;
        }
        if !self.fast_point_lookup_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        let plan = self.resolve_fast_point_lookup_plan(query)?;
        self.execute_fast_point_lookup_plan(query, &plan, &params[0])
    }

    /// Ad-hoc SQL companion to [`Self::try_fast_param_indexed_lookup`] for
    /// `SELECT <cols> FROM <table> WHERE <indexed_col> = <integer>`.
    pub(crate) fn try_fast_literal_indexed_lookup(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if !self.fast_point_lookup_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        let (template, literal_val) = split_trailing_int_eq_literal(query)?;
        let plan = self.resolve_fast_point_lookup_plan(&template)?;
        self.execute_fast_point_lookup_plan(query, &plan, &literal_val)
    }

    #[inline]
    fn fast_point_lookup_context_eligible(&self) -> bool {
        if has_scope_override_active()
            || self.inner.query_audit.has_rules()
            || self.resource_limits().read_execution_limits_enabled()
            || crate::runtime::function_budget::stored_function_active()
            || current_tenant().is_some()
            || current_auth_identity().is_some()
            || self.graph_insert_xid().is_some()
        {
            return false;
        }
        let conn_id = current_connection_id();
        if self.inner.transaction_state.in_transaction(conn_id)
            || self.inner.transaction_state.local_tenant(conn_id).is_some()
        {
            return false;
        }
        if self
            .inner
            .auth_store
            .read()
            .as_ref()
            .is_some_and(|auth| auth.iam_authorization_enabled())
        {
            return false;
        }
        true
    }

    fn resolve_fast_point_lookup_plan(&self, template: &str) -> Option<Arc<FastPointLookupPlan>> {
        let epoch = self.ddl_epoch();
        {
            let cache = self.inner.fast_point_lookup_cache.read();
            if let Some(entry) = cache.get(template) {
                if entry.epoch == epoch {
                    return entry.plan.clone();
                }
            }
        }
        enum CompileOutcome {
            Eligible(Arc<FastPointLookupPlan>),
            Ineligible,
            RetryLater,
        }
        let outcome = match self.compile_fast_point_lookup_plan(template) {
            Some(Ok(plan)) => CompileOutcome::Eligible(plan),
            Some(Err(())) => CompileOutcome::RetryLater,
            None => CompileOutcome::Ineligible,
        };
        match outcome {
            CompileOutcome::RetryLater => None,
            CompileOutcome::Eligible(plan) => {
                let mut cache = self.inner.fast_point_lookup_cache.write();
                if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(template) {
                    cache.clear();
                }
                cache.insert(
                    template.to_string(),
                    FastPointLookupCacheEntry {
                        epoch,
                        plan: Some(Arc::clone(&plan)),
                    },
                );
                Some(plan)
            }
            CompileOutcome::Ineligible => {
                let mut cache = self.inner.fast_point_lookup_cache.write();
                if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(template) {
                    cache.clear();
                }
                cache.insert(
                    template.to_string(),
                    FastPointLookupCacheEntry { epoch, plan: None },
                );
                None
            }
        }
    }

    /// Returns `Some(Ok(plan))` if eligible, `Some(Err(()))` if runtime state (e.g.
    /// empty table before first insert) is transient and should not be negatively
    /// cached, or `None` if the query shape is permanently ineligible for this DDL epoch.
    fn compile_fast_point_lookup_plan(
        &self,
        template: &str,
    ) -> Option<Result<Arc<FastPointLookupPlan>, ()>> {
        let trimmed = template.trim();
        let head = trimmed.get(..6)?;
        if !head.eq_ignore_ascii_case("SELECT") {
            return None;
        }
        let parsed = reddb_rql::modes::parse_multi(template).ok()?;
        let QueryExpr::Table(tq) = parsed else {
            return None;
        };
        if !matches!(tq.source, None | Some(TableSource::Name(_))) {
            return None;
        }
        if tq.table.is_empty()
            || tq.table.eq_ignore_ascii_case("any")
            || tq.table.starts_with("red.")
            || tq.table.starts_with("information_schema.")
            || tq.table.starts_with("pg_")
        {
            return None;
        }
        if !tq.group_by.is_empty()
            || !tq.group_by_exprs.is_empty()
            || tq.having.is_some()
            || tq.having_expr.is_some()
            || !tq.order_by.is_empty()
            || tq.offset.is_some()
            || tq.offset_param.is_some()
            || tq.limit_param.is_some()
            || tq.distinct
            || !tq.distinct_on.is_empty()
            || tq.expand.is_some()
            || tq.as_of.is_some()
            || tq.sessionize.is_some()
            || !tq.grouping_sets.is_empty()
        {
            return None;
        }
        if matches!(tq.limit, Some(0)) {
            return None;
        }
        if self.inner.views.read().contains_key(&tq.table)
            || self.inner.foreign_tables.is_foreign_table(&tq.table)
            || self.is_rls_enabled(&tq.table)
            || self.vcs_is_versioned(&tq.table).unwrap_or(true)
            || self.inner.db.collection_has_timed_visibility(&tq.table)
        {
            return None;
        }

        // Verify the WHERE clause is strictly `<col> = $1` (or `$1 = <col>`).
        let table_name = tq.table.as_str();
        let table_alias = tq.alias.as_deref();
        let matches_table = |qualifier: &str| -> bool {
            qualifier.is_empty() || qualifier == table_name || table_alias == Some(qualifier)
        };
        let filter_col = if let Some(expr) = tq.where_expr.as_ref() {
            match expr {
                Expr::BinaryOp {
                    op: BinOp::Eq,
                    lhs,
                    rhs,
                    ..
                } => match (lhs.as_ref(), rhs.as_ref()) {
                    (
                        Expr::Column {
                            field: FieldRef::TableColumn { table, column },
                            ..
                        },
                        Expr::Parameter { index: 0, .. },
                    )
                    | (
                        Expr::Parameter { index: 0, .. },
                        Expr::Column {
                            field: FieldRef::TableColumn { table, column },
                            ..
                        },
                    ) if matches_table(table)
                        && !column.contains('.')
                        && !column.starts_with('_') =>
                    {
                        column.clone()
                    }
                    _ => return None,
                },
                _ => return None,
            }
        } else if let Some(Filter::Compare { .. }) = effective_table_filter(&tq) {
            return None;
        } else {
            return None;
        };

        // Ensure no other parameters appear in SELECT items.
        if tq
            .select_items
            .iter()
            .any(|item| matches!(item, reddb_rql::ast::SelectItem::Expr { expr, .. } if reddb_rql::sql_lowering::expr_contains_parameter(expr)))
        {
            return None;
        }

        let contract = self.inner.db.collection_contract_arc(&tq.table)?;
        if contract.declared_model != crate::catalog::CollectionModel::Table
            || contract.declared_columns.is_empty()
            || contract
                .declared_columns
                .iter()
                .any(|c| c.data_type.eq_ignore_ascii_case("secret"))
        {
            return None;
        }
        let store = self.inner.db.store();
        let Some(manager) = store.get_collection(&tq.table) else {
            return Some(Err(()));
        };
        if manager.has_backing() {
            return None;
        }
        let Some(row_schema) = manager.column_schema() else {
            return Some(Err(()));
        };
        let filter_col_idx = row_schema.iter().position(|c| c == &filter_col)?;
        let filter_col_type = contract
            .declared_columns
            .iter()
            .find(|c| c.name == filter_col)
            .and_then(|c| {
                DataType::from_sql_name(&c.data_type)
                    .or_else(|| reddb_types::knowledge::resolve_type_name(&c.data_type))
            });

        let idx_store = self.index_store_ref();
        let idx = idx_store.find_hash_index_for_column(&tq.table, &filter_col)?;
        let hash_index_name: Arc<str> = Arc::from(idx.hash_lookup_name().as_ref());

        let projections = effective_table_projections(&tq);
        if projections.is_empty() {
            return None;
        }
        let mut out_columns = Vec::with_capacity(projections.len());
        let mut out_schema_names: Vec<Arc<str>> = Vec::with_capacity(projections.len());
        let mut out_col_indices = Vec::with_capacity(projections.len());
        for proj in &projections {
            match proj {
                Projection::All => {
                    for (si, col_name) in row_schema.iter().enumerate() {
                        out_columns.push(col_name.clone());
                        out_schema_names.push(Arc::from(col_name.as_str()));
                        out_col_indices.push(si);
                    }
                }
                Projection::Column(col)
                    if !col.contains('.') && !col.starts_with("LIT:") && !col.starts_with('_') =>
                {
                    let si = row_schema.iter().position(|c| c == col)?;
                    out_columns.push(col.clone());
                    out_schema_names.push(Arc::from(col.as_str()));
                    out_col_indices.push(si);
                }
                Projection::Alias(col, alias)
                    if !col.contains('.') && !col.starts_with("LIT:") && !col.starts_with('_') =>
                {
                    let si = row_schema.iter().position(|c| c == col)?;
                    out_columns.push(alias.clone());
                    out_schema_names.push(Arc::from(alias.as_str()));
                    out_col_indices.push(si);
                }
                Projection::Field(FieldRef::TableColumn { table, column }, alias)
                    if matches_table(table)
                        && !column.contains('.')
                        && !column.starts_with('_') =>
                {
                    let si = row_schema.iter().position(|c| c == column)?;
                    let label = alias
                        .clone()
                        .unwrap_or_else(|| reddb_engine::query::labels::projection_name(proj));
                    out_columns.push(label.clone());
                    out_schema_names.push(Arc::from(label.as_str()));
                    out_col_indices.push(si);
                }
                _ => return None,
            }
        }
        if out_columns.is_empty() {
            return None;
        }

        Some(Ok(Arc::new(FastPointLookupPlan {
            table: tq.table,
            hash_index_name,
            is_unique_index: idx.unique,
            filter_col_idx,
            filter_col_type,
            out_columns,
            out_schema: Arc::new(out_schema_names),
            out_col_indices,
            expected_row_schema: row_schema,
            limit: tq.limit.map(|l| l as usize),
        })))
    }

    fn execute_fast_point_lookup_plan(
        &self,
        query: &str,
        plan: &FastPointLookupPlan,
        raw_param: &Value,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if self.is_rls_enabled(&plan.table)
            || self.inner.db.collection_has_timed_visibility(&plan.table)
        {
            return None;
        }
        let idx_store = self.index_store_ref();
        if !idx_store.collection_indexes_queryable(&plan.table) {
            return None;
        }
        let coerced = coerce_point_param(raw_param, plan.filter_col_type)?;
        let key = encode_stack_hash_key(coerced.as_ref())?;

        let store = self.inner.db.store();
        let manager = store.get_collection(&plan.table)?;
        if manager.has_backing() {
            return None;
        }
        let current_schema = manager.column_schema()?;
        if !Arc::ptr_eq(&current_schema, &plan.expected_row_schema) {
            return None;
        }

        let snap_mgr = self.snapshot_manager();
        let gen_before = idx_store.indexed_mutation_generation_for(&plan.table);

        // Copy candidate EntityIds out under the hash-index read lock so we never
        // nest segment locks inside hash-index locks. Stack array handles up to 4
        // candidates (covers 99.99% of PK lookups with zero heap allocation).
        let mut stack_ids = [crate::storage::unified::EntityId::new(0); 4];
        let mut stack_len = 0usize;
        let mut spill_ids: Option<Vec<crate::storage::unified::EntityId>> = None;
        let resident_ok = idx_store
            .hash
            .lookup_resident_with(
                &plan.table,
                &plan.hash_index_name,
                key.as_bytes(),
                |slice| {
                    if slice.len() <= stack_ids.len() {
                        stack_ids[..slice.len()].copy_from_slice(slice);
                        stack_len = slice.len();
                    } else {
                        spill_ids = Some(slice.to_vec());
                    }
                },
            )
            .ok()?;
        resident_ok?;

        let candidates: &[crate::storage::unified::EntityId] = match spill_ids.as_deref() {
            Some(v) => v,
            None => &stack_ids[..stack_len],
        };

        let row_limit = plan.limit.unwrap_or(usize::MAX);
        let mut records: Vec<crate::storage::query::unified::UnifiedRecord> =
            Vec::with_capacity(candidates.len().min(row_limit).min(4));
        let mut fallback = false;
        let mut scanned = 0u64;

        for &id in candidates {
            if records.len() >= row_limit {
                break;
            }
            let Some(outcome) = manager.get_with(id, |entity| {
                scanned += 1;
                let Some(visible) = snap_mgr.try_autocommit_point_visible(entity.xmin, entity.xmax)
                else {
                    return Err(());
                };
                if !visible || !self.inner.db.entity_visible_at_read(&plan.table, entity) {
                    return Ok(None);
                }
                let Some(row) = entity.data.as_row() else {
                    return Err(());
                };
                if row.named.is_some()
                    || row.columns.len() != plan.expected_row_schema.len()
                    || !row
                        .schema
                        .as_ref()
                        .is_none_or(|s| Arc::ptr_eq(s, &plan.expected_row_schema))
                {
                    return Err(());
                }
                if !crate::runtime::join_filter::compare_runtime_values(
                    &row.columns[plan.filter_col_idx],
                    coerced.as_ref(),
                    CompareOp::Eq,
                ) {
                    return Ok(None);
                }
                let mut values = Vec::with_capacity(plan.out_col_indices.len());
                for &ci in &plan.out_col_indices {
                    values.push(row.columns[ci].clone());
                }
                Ok(Some(
                    crate::storage::query::unified::UnifiedRecord::with_schema(
                        Arc::clone(&plan.out_schema),
                        values,
                    ),
                ))
            }) else {
                continue;
            };
            match outcome {
                Ok(Some(rec)) => {
                    records.push(rec);
                    if plan.is_unique_index {
                        break;
                    }
                }
                Ok(None) => {}
                Err(()) => {
                    fallback = true;
                    break;
                }
            }
        }

        if fallback {
            return None;
        }
        if (!plan.is_unique_index || records.is_empty())
            && (!snap_mgr.is_idle_for_point_read()
                || idx_store.indexed_mutation_active_for(&plan.table))
        {
            return None;
        }
        if idx_store.indexed_mutation_generation_for(&plan.table) != gen_before {
            return None;
        }

        Some(Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "select",
            engine: "runtime-table",
            result: crate::storage::query::unified::UnifiedResult {
                columns: plan.out_columns.clone(),
                records,
                stats: crate::storage::query::unified::QueryStats {
                    rows_scanned: scanned,
                    ..Default::default()
                },
                pre_serialized_json: None,
            },
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }))
    }

    /// Ultra-fast path: detect `SELECT * FROM table WHERE _entity_id = N` by string pattern
    /// and execute it without SQL parsing or planning. Returns None if pattern doesn't match.
    pub(crate) fn try_fast_entity_lookup(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        // Budgeted reads use the normal typed execution path and checkpoints.
        if self.resource_limits().read_execution_limits_enabled() {
            return None;
        }
        // Pattern: "SELECT * FROM <table> WHERE _entity_id = <id>"
        // or "SELECT * FROM <table> WHERE _entity_id =<id>"
        let q = query.trim();
        if !q.starts_with("SELECT") && !q.starts_with("select") {
            return None;
        }

        // Find "WHERE _entity_id = " or "WHERE _entity_id ="
        let where_pos = q
            .find("WHERE _entity_id")
            .or_else(|| q.find("where _entity_id"))?;
        let after_field = &q[where_pos + 16..].trim_start(); // skip "WHERE _entity_id"
        let after_eq = after_field.strip_prefix('=')?.trim_start();

        // Parse the entity ID number
        let id_str = after_eq.trim();
        let entity_id: u64 = id_str.parse().ok()?;

        // Extract table name: between "FROM " and " WHERE"
        let from_pos = q.find("FROM ").or_else(|| q.find("from "))? + 5;
        let table = q[from_pos..where_pos].trim();
        if table.is_empty()
            || table.contains(' ') && !table.contains(" AS ") && !table.contains(" as ")
        {
            return None; // complex query, fall through
        }
        let table_name = table.split_whitespace().next()?;

        // Direct entity lookup — skips SQL parse, plan cache, result
        // cache, view rewriter, RLS gate. Safe because the gating in
        // `execute_query` guarantees no scope override / no
        // transaction context is active. MVCC visibility is still
        // honoured against the current snapshot.
        let store = self.inner.db.store();
        let entity = store
            .get(
                table_name,
                crate::storage::unified::EntityId::new(entity_id),
            )
            .filter(entity_visible_under_current_snapshot)
            .filter(|entity| self.inner.db.entity_visible_at_read(table_name, entity));

        let count = if entity.is_some() { 1u64 } else { 0 };

        // Materialize a record so downstream consumers that walk
        // `result.records` (embedded runtime API, decrypt pass, CLI)
        // see the row. Previously only `pre_serialized_json` was
        // filled, which caused those consumers to see zero rows and
        // skewed benchmarks.
        let records: Vec<crate::storage::query::unified::UnifiedRecord> = entity
            .as_ref()
            .and_then(|e| runtime_table_record_from_entity(e.clone()))
            .into_iter()
            .collect();

        let json = match entity {
            Some(ref e) => execute_runtime_serialize_single_entity(e),
            None => r#"{"columns":[],"record_count":0,"selection":{"scope":"any"},"records":[]}"#
                .to_string(),
        };

        Some(Ok(RuntimeQueryResult {
            query: query.to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "select",
            engine: "fast-entity-lookup",
            result: crate::storage::query::unified::UnifiedResult {
                columns: Vec::new(),
                records,
                stats: crate::storage::query::unified::QueryStats {
                    rows_scanned: count,
                    ..Default::default()
                },
                pre_serialized_json: Some(json),
            },
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }))
    }

    pub(crate) fn clear_cached_query_plans(&self) {
        self.inner.query_cache.write().clear();
        self.inner.fast_point_lookup_cache.write().clear();
    }

    pub(crate) fn invalidate_plan_cache(&self) {
        self.clear_cached_query_plans();
        self.inner
            .ddl_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// Read the monotonic DDL epoch counter. Bumped by every
    /// `invalidate_plan_cache` call so prepared-statement holders can
    /// detect schema drift between PREPARE and EXECUTE.
    pub fn ddl_epoch(&self) -> u64 {
        self.inner
            .ddl_epoch
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn clear_table_planner_stats(&self, table: &str) {
        let store = self.inner.db.store();
        crate::storage::query::planner::stats_catalog::clear_table_stats(store.as_ref(), table);
        self.invalidate_plan_cache();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_indexed_point_lookup_honors_mvcc_ddl_null_and_cancellation() {
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query(
            "CREATE TABLE fp_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, title TEXT NOT NULL, payload TEXT NOT NULL)",
        )
        .expect("create");
        // Querying before first insert must not negatively cache the plan.
        let empty = rt
            .execute_query_with_params(
                "SELECT id, title FROM fp_items WHERE id = $1",
                &[Value::BigInt(1)],
            )
            .expect("empty lookup");
        assert!(empty.result.records.is_empty());

        rt.execute_query(
            "INSERT INTO fp_items (id, org_id, title, payload) VALUES \
             (1, 10, 'alpha', 'p1'), (2, 10, 'beta', 'p2'), (3, 20, 'gamma', 'p3')",
        )
        .expect("seed");

        // Parameterized lookup (both BigInt and coerced Integer).
        let sql = "SELECT id, title FROM fp_items WHERE id = $1";
        let r1 = rt
            .execute_query_with_params(sql, &[Value::BigInt(2)])
            .expect("param bigint");
        assert_eq!(r1.result.columns, vec!["id", "title"]);
        assert_eq!(r1.result.records.len(), 1);
        assert_eq!(r1.result.records[0].get("id"), Some(&Value::BigInt(2)));
        assert_eq!(
            r1.result.records[0].get("title"),
            Some(&Value::text("beta"))
        );
        let r2 = rt
            .execute_query_with_params(sql, &[Value::Integer(3)])
            .expect("param integer coerced");
        assert_eq!(
            r2.result.records[0].get("title"),
            Some(&Value::text("gamma"))
        );

        // Literal ad-hoc lookup reuses the compiled fast point plan.
        let lit = rt
            .execute_query("SELECT id, title FROM fp_items WHERE id = 1")
            .expect("literal lookup");
        assert_eq!(lit.result.records.len(), 1);
        assert_eq!(
            lit.result.records[0].get("title"),
            Some(&Value::text("alpha"))
        );

        // NULL parameter must never match.
        let null_res = rt
            .execute_query_with_params(sql, &[Value::Null])
            .expect("null param");
        assert!(null_res.result.records.is_empty());

        // Missing key returns 0 rows.
        let miss = rt
            .execute_query_with_params(sql, &[Value::BigInt(999)])
            .expect("miss");
        assert!(miss.result.records.is_empty());

        // Active uncommitted transaction on another connection must not leak
        // uncommitted changes to autocommit reads, and must be visible to itself.
        crate::runtime::mvcc::set_current_connection_id(910_001);
        rt.execute_query("BEGIN").expect("begin");
        rt.execute_query("UPDATE fp_items SET title = 'beta-tx' WHERE id = 2")
            .expect("tx update");
        let own = rt
            .execute_query_with_params(sql, &[Value::BigInt(2)])
            .expect("own tx read");
        assert_eq!(
            own.result.records[0].get("title"),
            Some(&Value::text("beta-tx"))
        );

        crate::runtime::mvcc::set_current_connection_id(910_002);
        let other = rt
            .execute_query_with_params(sql, &[Value::BigInt(2)])
            .expect("other read");
        assert_eq!(
            other.result.records[0].get("title"),
            Some(&Value::text("beta"))
        );

        crate::runtime::mvcc::set_current_connection_id(910_001);
        rt.execute_query("ROLLBACK").expect("rollback");
        crate::runtime::mvcc::clear_current_connection_id();

        // DELETE immediately hides the row.
        rt.execute_query("DELETE FROM fp_items WHERE id = 1")
            .expect("delete");
        let after_del = rt
            .execute_query("SELECT id, title FROM fp_items WHERE id = 1")
            .expect("after delete");
        assert!(after_del.result.records.is_empty());

        // Cancelled RequestCancellation must abort the fast point lookup.
        let cancel = crate::runtime::query_budget::RequestCancellation::new();
        cancel.cancel();
        let _scope = cancel.install();
        let err = rt
            .execute_query_with_params(sql, &[Value::BigInt(2)])
            .expect_err("cancelled fast point lookup must fail");
        assert!(matches!(
            err,
            RedDBError::QuotaExceeded(ref msg) if msg.contains("query_cancelled")
        ));
    }

    #[test]
    fn hoisted_bulk_insert_uniqueness_and_medium_group_by_parity() {
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query(
            "CREATE TABLE gb_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL)",
        )
        .expect("create");

        // Duplicate PK inside the same batch must fail cleanly.
        let dup_batch = rt
            .execute_query(
                "INSERT INTO gb_items (id, org_id, score) VALUES (1, 1, 10.0), (1, 2, 20.0)",
            )
            .expect_err("duplicate in batch must fail");
        assert!(
            dup_batch
                .to_string()
                .contains("batch insert violates uniqueness rule"),
            "unexpected error: {dup_batch}"
        );

        for base in (1..=2_000i64).step_by(500) {
            let mut vals = Vec::with_capacity(500);
            for i in base..=(base + 499).min(2_000) {
                let org_id = (i % 50) + 1;
                let score = (i % 100) as f64;
                vals.push(format!("({i}, {org_id}, {score:.1})"));
            }
            rt.execute_query(&format!(
                "INSERT INTO gb_items (id, org_id, score) VALUES {}",
                vals.join(", ")
            ))
            .expect("seed 500");
        }

        // Duplicate PK against existing row must fail cleanly.
        let dup_existing = rt
            .execute_query("INSERT INTO gb_items (id, org_id, score) VALUES (500, 1, 99.0)")
            .expect_err("duplicate against existing must fail");
        assert!(
            dup_existing.to_string().to_lowercase().contains("unique")
                || dup_existing.to_string().to_lowercase().contains("primary"),
            "unexpected error: {dup_existing}"
        );

        // Single-pass L1 GROUP BY must match exact oracle (50 groups, 40 rows each).
        let res = rt
            .execute_query(
                "SELECT org_id, COUNT(*) AS cnt, SUM(score) AS sum_s, AVG(score) AS avg_s \
                 FROM gb_items GROUP BY org_id",
            )
            .expect("group by");
        assert_eq!(res.result.records.len(), 50);
        let total_cnt: i64 = res
            .result
            .records
            .iter()
            .map(|r| match r.get("cnt") {
                Some(Value::Integer(n)) => *n,
                other => panic!("unexpected cnt: {other:?}"),
            })
            .sum();
        assert_eq!(total_cnt, 2_000);
    }

    #[test]
    fn sql_table_update_preserves_columnar_schema_and_direct_join_fast_path() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query(
            "CREATE TABLE upd_orgs (id BIGINT PRIMARY KEY, plan VARCHAR(32) NOT NULL)",
        )
        .expect("create orgs");
        rt.execute_query(
            "CREATE TABLE upd_items (\
                id BIGINT PRIMARY KEY, \
                org_id BIGINT NOT NULL, \
                score DOUBLE PRECISION NOT NULL, \
                title VARCHAR(128) NOT NULL\
            )",
        )
        .expect("create items");
        rt.execute_query("INSERT INTO upd_orgs (id, plan) VALUES (1, 'pro'), (2, 'enterprise')")
            .expect("insert orgs");
        rt.execute_query(
            "INSERT INTO upd_items (id, org_id, score, title) VALUES \
             (1, 1, 100.0, 'a'), (2, 1, 600.0, 'b'), (3, 2, 700.0, 'c')",
        )
        .expect("insert items");

        // Perform SQL UPDATEs — previously `kv_key` injected a phantom `"key"`
        // field and downgraded `RowData` from shared `Arc<RowSchema>` to `HashMap`.
        rt.execute_query("UPDATE upd_items SET score = 800.0 WHERE id = 1")
            .expect("update id=1");
        rt.execute_query("UPDATE upd_items SET score = 900.0 WHERE id = 3")
            .expect("update id=3");

        let store = rt.db().store();
        let mgr = store.get_collection("upd_items").expect("upd_items mgr");
        let expected_schema = mgr.column_schema().expect("column schema");
        let mut live_checked = 0usize;
        mgr.scan_for_each(None, |entity| {
            if entity.xmax != 0 {
                return true;
            }
            let row = entity
                .data
                .as_row()
                .expect("SQL table row must remain EntityData::Row after UPDATE");
            assert!(
                row.named.is_none(),
                "UPDATE must not downgrade columnar RowData into row.named HashMap: {:?}",
                row.named
            );
            assert!(
                row.get_field("key").is_none(),
                "UPDATE must not inject synthetic 'key' column into SQL table"
            );
            assert!(
                row.schema
                    .as_ref()
                    .is_some_and(|s| Arc::ptr_eq(s, &expected_schema)),
                "UPDATE must preserve shared Arc<RowSchema>"
            );
            live_checked += 1;
            true
        });
        assert_eq!(live_checked, 3);

        // Updated row lookup must still hit the compiled fast path & return updated value.
        let fast = rt
            .try_fast_param_indexed_lookup(
                "SELECT id, score, title FROM upd_items WHERE id = $1",
                &[Value::BigInt(1)],
            )
            .expect("fast point lookup must stay eligible after UPDATE")
            .expect("lookup ok");
        assert_eq!(fast.result.records.len(), 1);
        assert_eq!(
            fast.result.records[0].get("score"),
            Some(&Value::Float(800.0))
        );

        // Direct INNER JOIN + WHERE + GROUP BY must return exact updated aggregates.
        let join = rt
            .execute_query(
                "SELECT o.plan AS plan, COUNT(*) AS cnt, AVG(i.score) AS avg_s \
                 FROM upd_items i INNER JOIN upd_orgs o ON i.org_id = o.id \
                 WHERE i.score > 500.0 GROUP BY o.plan",
            )
            .expect("join after update");
        assert_eq!(join.result.records.len(), 2);
        let mut by_plan = std::collections::HashMap::new();
        for rec in &join.result.records {
            let plan = match rec.get("plan") {
                Some(Value::Text(s)) => s.to_string(),
                other => panic!("unexpected plan: {other:?}"),
            };
            let cnt = match rec.get("cnt") {
                Some(Value::Integer(n)) => *n,
                Some(Value::BigInt(n)) => *n,
                other => panic!("unexpected cnt: {other:?}"),
            };
            by_plan.insert(plan, cnt);
        }
        assert_eq!(by_plan.get("pro"), Some(&2));
        assert_eq!(by_plan.get("enterprise"), Some(&1));
    }

    #[test]
    fn fast_point_lookup_stays_lock_free_on_untouched_rows_under_active_writer() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("CREATE TABLE conc_pk (id BIGINT PRIMARY KEY, name TEXT)")
            .expect("create");
        rt.execute_query("INSERT INTO conc_pk (id, name) VALUES (1, 'one'), (2, 'two')")
            .expect("seed");

        // Warm fast path cache.
        let sql = "SELECT id, name FROM conc_pk WHERE id = $1";
        let warm = rt
            .try_fast_param_indexed_lookup(sql, &[Value::BigInt(2)])
            .expect("warm fast path")
            .expect("warm ok");
        assert_eq!(warm.result.records.len(), 1);

        // Simulate an active concurrent writer XID.
        let snap_mgr = rt.snapshot_manager();
        let active_xid = snap_mgr.begin();

        // Reading untouched row id=2 via unique PK fast path must succeed without
        // blocking or falling back even while `active_xid` is in flight.
        let hit = rt
            .try_fast_param_indexed_lookup(sql, &[Value::BigInt(2)])
            .expect("unique PK lookup of untouched row must stay on fast path under active writer")
            .expect("hit ok");
        assert_eq!(hit.result.records.len(), 1);
        assert_eq!(hit.result.records[0].get("name"), Some(&Value::text("two")));

        // `await_real_writers_of` must wake via Condvar promptly on commit.
        let snap_mgr_bg = Arc::clone(&snap_mgr);
        let t0 = std::time::Instant::now();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(2));
            snap_mgr_bg.commit(active_xid);
        });
        assert!(snap_mgr.await_real_writers_of("conc_pk", std::time::Duration::from_secs(2)));
        handle.join().expect("join writer");
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(500),
            "Condvar wakeup took unexpectedly long: {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn serverless_paged_vacuum_full_after_updates_and_80pct_delete_shrinks_file() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("svl_vac.rdb");
        let opts = crate::RedDBOptions::persistent(&db_path)
            .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
            .expect("serverless profile");
        let rt = RedDBRuntime::with_options(opts).expect("open serverless");

        rt.execute_query(
            "CREATE TABLE sv_items (\
                id BIGINT PRIMARY KEY, \
                org_id BIGINT NOT NULL, \
                score DOUBLE PRECISION NOT NULL, \
                payload TEXT NOT NULL\
            )",
        )
        .expect("create");
        rt.execute_query("CREATE INDEX sv_items_org_score_idx ON sv_items (org_id, score)")
            .expect("index");

        for base in (1..=2_000i64).step_by(500) {
            let mut vals = Vec::with_capacity(500);
            for i in base..=(base + 499) {
                vals.push(format!(
                    "({i}, {}, {:.1}, 'payload-record-number-{i}-padding-for-multi-page-btree')",
                    (i % 50) + 1,
                    (i % 1000) as f64
                ));
            }
            rt.execute_query(&format!(
                "INSERT INTO sv_items (id, org_id, score, payload) VALUES {}",
                vals.join(", ")
            ))
            .expect("insert 500");
        }
        rt.execute_query("VACUUM FULL").expect("initial compact");
        let size_full = std::fs::metadata(&db_path).expect("meta full").len();

        for i in 1..=30i64 {
            rt.execute_query(&format!(
                "UPDATE sv_items SET score = {}.5 WHERE id = {i}",
                i * 10
            ))
            .expect("update");
        }
        rt.execute_query("DELETE FROM sv_items WHERE id > 400")
            .expect("delete 80%");
        rt.execute_query("VACUUM FULL").expect("vacuum full");

        let cnt = rt
            .execute_query("SELECT COUNT(*) AS cnt FROM sv_items")
            .expect("count");
        assert_eq!(cnt.result.records[0].get("cnt"), Some(&Value::Integer(400)));

        let size_after = std::fs::metadata(&db_path).expect("meta after").len();
        assert!(
            size_after < size_full,
            "serverless VACUUM FULL after UPDATE + 80% DELETE must shrink .rdb \
             (before={size_full} bytes, after={size_after} bytes)"
        );
    }

    #[test]
    fn embedded_write_through_concurrent_point_updates_coalesce_and_survive_cold_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("embedded_concurrent_upd.rdb");
        let opts = RedDBOptions::persistent(&db_path);

        {
            let rt = Arc::new(RedDBRuntime::with_options(opts.clone()).expect("open embedded"));
            rt.execute_query(
                "CREATE TABLE emb_items (\
                    id BIGINT PRIMARY KEY, \
                    org_id BIGINT NOT NULL, \
                    score DOUBLE PRECISION NOT NULL, \
                    note TEXT NOT NULL\
                )",
            )
            .expect("create");
            rt.execute_query("CREATE INDEX emb_items_org_idx ON emb_items (org_id)")
                .expect("idx");
            let mut vals = Vec::with_capacity(200);
            for i in 1..=200i64 {
                vals.push(format!("({i}, {}, {i}.0, 'init-{i}')", (i % 10) + 1));
            }
            rt.execute_query(&format!(
                "INSERT INTO emb_items (id, org_id, score, note) VALUES {}",
                vals.join(", ")
            ))
            .expect("seed 200");

            // 2 concurrent writers updating disjoint PK ranges + 2 concurrent readers.
            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut handles = Vec::new();
            for w in 0..2i64 {
                let rt = Arc::clone(&rt);
                handles.push(std::thread::spawn(move || {
                    let start = w * 100 + 1;
                    for id in start..(start + 100) {
                        rt.execute_query(&format!(
                            "UPDATE emb_items SET score = {}.5, note = 'upd-{id}' WHERE id = {id}",
                            id * 10
                        ))
                        .expect("concurrent embedded point update");
                    }
                }));
            }
            let mut reader_handles = Vec::new();
            for r in 0..2i64 {
                let rt = Arc::clone(&rt);
                let done = Arc::clone(&done);
                reader_handles.push(std::thread::spawn(move || {
                    let mut reads = 0usize;
                    while !done.load(std::sync::atomic::Ordering::Acquire) {
                        let id = ((reads as i64 + r * 37) % 200) + 1;
                        let res = rt
                            .execute_query(&format!(
                                "SELECT id, score, note FROM emb_items WHERE id = {id}"
                            ))
                            .expect("concurrent embedded point read");
                        assert_eq!(res.result.records.len(), 1);
                        reads += 1;
                    }
                    assert!(reads > 0);
                }));
            }
            for h in handles {
                h.join().expect("writer join");
            }
            done.store(true, std::sync::atomic::Ordering::Release);
            for h in reader_handles {
                h.join().expect("reader join");
            }
        }

        // Cold reopen from disk (replays embedded WAL + snapshot) and verify 100% durability.
        let rt = RedDBRuntime::with_options(opts).expect("cold reopen embedded");
        for id in [1i64, 50, 100, 101, 150, 200] {
            let res = rt
                .execute_query(&format!(
                    "SELECT score, note FROM emb_items WHERE id = {id}"
                ))
                .expect("verify reopened row");
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(
                res.result.records[0].get("score"),
                Some(&Value::Float((id * 10) as f64 + 0.5))
            );
            assert_eq!(
                res.result.records[0].get("note"),
                Some(&Value::text(format!("upd-{id}")))
            );
        }
    }

    #[test]
    fn batched_boot_seeding_preserves_configs_and_contracts_across_cold_reopen() {
        for (label, preset) in [
            ("embedded", None),
            (
                "serverless",
                Some(crate::storage::StorageDeployPreset::Serverless),
            ),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let db_path = dir.path().join(format!("boot_{label}.rdb"));
            let mut opts = RedDBOptions::persistent(&db_path);
            if let Some(p) = preset {
                opts = opts
                    .with_storage_profile(p.selection())
                    .expect("storage profile");
            }
            {
                let rt = RedDBRuntime::with_options(opts.clone()).expect("fresh boot");
                assert_eq!(
                    rt.db().store().get_config("storage.deploy.profile"),
                    Some(Value::text(label)),
                    "{label}: storage.deploy.profile must reflect active profile"
                );
                assert!(
                    rt.db()
                        .store()
                        .get_config("ai.max_embedding_inputs")
                        .is_some(),
                    "{label}: ai config must be seeded"
                );
                assert!(
                    rt.db().store().get_config("vcs.default_branch").is_some(),
                    "{label}: vcs config must be seeded"
                );
                assert!(
                    rt.db().store().get_config("durability.mode").is_some(),
                    "{label}: critical matrix keys must be healed"
                );
                for sys_col in ["red.config", "red.vault", "red.control_events"] {
                    assert!(
                        rt.db().collection_contract(sys_col).is_some(),
                        "{label}: system contract {sys_col} must be persisted"
                    );
                }
            }
            // Cold reopen and verify every seeded config and contract survived durably.
            let reopened = RedDBRuntime::with_options(opts).expect("cold reopen");
            assert_eq!(
                reopened.db().store().get_config("storage.deploy.profile"),
                Some(Value::text(label))
            );
            assert!(reopened
                .db()
                .store()
                .get_config("ai.max_embedding_inputs")
                .is_some());
            assert!(reopened
                .db()
                .store()
                .get_config("vcs.default_branch")
                .is_some());
            for sys_col in ["red.config", "red.vault", "red.control_events"] {
                assert!(
                    reopened.db().collection_contract(sys_col).is_some(),
                    "{label}: system contract {sys_col} must survive cold reopen"
                );
            }
        }
    }
}
