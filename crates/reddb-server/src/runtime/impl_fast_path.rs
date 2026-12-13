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
use reddb_rql::ast::{BinOp, CompareOp, Expr, FieldRef, Projection, QueryExpr, TableSource};
use reddb_rql::sql_lowering::effective_table_projections;
use reddb_types::{DataType, Value};

const FAST_POINT_LOOKUP_CACHE_MAX: usize = 512;
const FAST_IN_LITERAL_MAX: usize = 256;
const FAST_RANGE_LIMIT_MAX_WINDOW: usize = 4096;

#[derive(Clone)]
pub(super) struct FastPointLookupCacheEntry {
    epoch: u64,
    plan: Option<Arc<FastPointLookupPlan>>,
}

#[derive(Clone)]
pub(super) struct FastRangeLimitCacheEntry {
    epoch: u64,
    plan: Option<Arc<FastRangeLimitPlan>>,
}

enum RangeAccessPlan {
    CompositeBTree {
        columns: [String; 2],
        descending: bool,
    },
    EqHashTopK {
        hash_index_name: Arc<str>,
        descending: bool,
    },
}

pub(super) struct FastRangeLimitPlan {
    table: String,
    access: RangeAccessPlan,
    eq_col_idx: usize,
    eq_col_type: Option<DataType>,
    eq_param_idx: usize,
    range_col_idx: usize,
    range_col_type: Option<DataType>,
    lo_param_idx: usize,
    hi_param_idx: usize,
    /// Optional secondary tie-breaker `(col_idx, ascending)` for e.g.
    /// `ORDER BY score DESC, id ASC`.
    tie_break: Option<(usize, bool)>,
    out_columns: Vec<String>,
    projection: FastProjection,
    expected_row_schema: Arc<Vec<String>>,
    limit: usize,
    offset: usize,
}

pub(super) struct FastPointLookupPlan {
    table: String,
    hash_index_name: Arc<str>,
    is_unique_index: bool,
    filter_col_idx: usize,
    filter_col_type: Option<DataType>,
    out_columns: Vec<String>,
    projection: FastProjection,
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
    let before_eq = &before_num.as_bytes()[..before_num.len() - 1];
    if matches!(before_eq.last(), Some(b'!' | b'<' | b'>' | b'=')) {
        return None;
    }
    let mut template = String::with_capacity(before_num.len() + 3);
    template.push_str(before_num);
    template.push_str(" $1");
    Some((template, Value::Integer(n)))
}

/// Split an autocommit SQL literal `IN` lookup of the form
/// `SELECT ... FROM ... WHERE <col> IN (<int>, <int>, ...)[;]` into
/// `(template_with_= $1, Vec<i64>)` without parsing the query.
/// Explicitly rejects `NOT IN`, empty lists, non-integers, and lists > 256 items.
fn split_trailing_int_in_literals(query: &str) -> Option<(String, Vec<i64>)> {
    let trimmed = query.trim().trim_end_matches(';').trim_end();
    let bytes = trimmed.as_bytes();
    if bytes.len() < 20 || *bytes.last()? != b')' {
        return None;
    }
    let open_paren = trimmed.rfind('(')?;
    let inside = &trimmed[open_paren + 1..trimmed.len() - 1];
    if inside.is_empty() {
        return None;
    }
    let before_paren = trimmed[..open_paren].trim_end();
    if before_paren.len() < 4 {
        return None;
    }
    let in_start = before_paren.len() - 2;
    if !before_paren[in_start..].eq_ignore_ascii_case("IN") {
        return None;
    }
    let before_in_raw = &before_paren[..in_start];
    if !before_in_raw
        .as_bytes()
        .last()
        .is_some_and(|b| b.is_ascii_whitespace())
    {
        return None;
    }
    let before_in = before_in_raw.trim_end();
    // Reject `NOT IN (...)`.
    if before_in.len() >= 3
        && before_in[before_in.len() - 3..].eq_ignore_ascii_case("NOT")
        && (before_in.len() == 3 || before_in.as_bytes()[before_in.len() - 4].is_ascii_whitespace())
    {
        return None;
    }

    let mut values = Vec::with_capacity(32);
    for part in inside.split(',') {
        let token = part.trim();
        if token.is_empty() || values.len() >= FAST_IN_LITERAL_MAX {
            return None;
        }
        let n: i64 = token.parse().ok()?;
        values.push(n);
    }
    if values.is_empty() {
        return None;
    }

    let mut template = String::with_capacity(before_in.len() + 5);
    template.push_str(before_in);
    template.push_str(" = $1");
    Some((template, values))
}

fn coerce_range_param<'a>(
    param: &'a Value,
    col_type: Option<DataType>,
) -> Option<std::borrow::Cow<'a, Value>> {
    use std::borrow::Cow;
    if param.is_null() {
        return None;
    }
    match col_type {
        Some(DataType::Float) => {
            let f = match param {
                Value::Float(f) => *f,
                Value::Integer(n) | Value::BigInt(n) => *n as f64,
                Value::UnsignedInteger(u) => *u as f64,
                Value::Text(s) => s.trim().parse::<f64>().ok()?,
                _ => return None,
            };
            if !f.is_finite() {
                return None;
            }
            Some(Cow::Owned(Value::Float(f)))
        }
        Some(DataType::BigInt) => match param {
            Value::Text(s) => s
                .trim()
                .parse::<i64>()
                .ok()
                .map(|n| Cow::Owned(Value::BigInt(n))),
            _ => coerce_point_param(param, col_type),
        },
        Some(DataType::Integer) => match param {
            Value::Text(s) => s
                .trim()
                .parse::<i64>()
                .ok()
                .map(|n| Cow::Owned(Value::Integer(n))),
            _ => coerce_point_param(param, col_type),
        },
        _ => coerce_point_param(param, col_type),
    }
}

#[inline]
fn row_col_val<'a>(
    row: &'a crate::storage::unified::RowData,
    expected_schema: &Arc<Vec<String>>,
    col_idx: usize,
) -> Option<&'a Value> {
    if row.named.is_none() {
        if row.columns.len() != expected_schema.len()
            || !row.schema.as_ref().is_none_or(|s| {
                Arc::ptr_eq(s, expected_schema) || s.as_slice() == expected_schema.as_slice()
            })
        {
            return None;
        }
        return row.columns.get(col_idx);
    }
    row.get_field(&expected_schema[col_idx])
}

#[inline]
fn extract_int_value(val: &Value) -> Option<i64> {
    match val {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

#[inline]
fn compare_values_ordering(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Float(x), Value::Float(y)) => x.total_cmp(y),
        (Value::Integer(x) | Value::BigInt(x), Value::Integer(y) | Value::BigInt(y)) => x.cmp(y),
        (Value::UnsignedInteger(x), Value::UnsignedInteger(y)) => x.cmp(y),
        (Value::Text(x), Value::Text(y)) => x.cmp(y),
        _ => {
            if crate::runtime::join_filter::compare_runtime_values(a, b, CompareOp::Lt) {
                std::cmp::Ordering::Less
            } else if crate::runtime::join_filter::compare_runtime_values(a, b, CompareOp::Gt) {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        }
    }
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

enum FastProjection {
    All,
    Columns {
        indices: Vec<usize>,
        schema: Arc<Vec<Arc<str>>>,
    },
}

impl FastProjection {
    #[inline]
    fn project(
        &self,
        entity: &crate::storage::UnifiedEntity,
        expected_schema: &Arc<Vec<String>>,
    ) -> Option<crate::storage::query::unified::UnifiedRecord> {
        let row = entity.data.as_row()?;
        let Self::Columns { indices, schema } = self else {
            return reddb_engine::query::records::runtime_table_record_lean_ref(entity);
        };
        let mut values = Vec::with_capacity(indices.len());
        for &ci in indices {
            values.push(row_col_val(row, expected_schema, ci)?.clone());
        }
        Some(crate::storage::query::unified::UnifiedRecord::with_schema(
            Arc::clone(schema),
            values,
        ))
    }
}

#[inline]
fn fast_select_result(
    query: &str,
    columns: Vec<String>,
    records: Vec<crate::storage::query::unified::UnifiedRecord>,
    rows_scanned: u64,
) -> Option<RedDBResult<RuntimeQueryResult>> {
    Some(Ok(RuntimeQueryResult {
        query: query.to_string(),
        mode: reddb_rql::modes::QueryMode::Sql,
        statement: "select",
        engine: "runtime-table",
        result: crate::storage::query::unified::UnifiedResult {
            columns,
            records,
            stats: crate::storage::query::unified::QueryStats {
                rows_scanned,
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

#[inline]
fn compare_range_winner(
    a: &(Value, Option<Value>, crate::storage::unified::EntityId),
    b: &(Value, Option<Value>, crate::storage::unified::EntityId),
    desc: bool,
    tie_asc: bool,
) -> std::cmp::Ordering {
    let primary = compare_values_ordering(&a.0, &b.0);
    let primary = if desc { primary.reverse() } else { primary };
    if primary != std::cmp::Ordering::Equal {
        return primary;
    }
    match (&a.1, &b.1) {
        (Some(ta), Some(tb)) => {
            let ord = compare_values_ordering(ta, tb);
            if tie_asc {
                ord
            } else {
                ord.reverse()
            }
        }
        _ => std::cmp::Ordering::Equal,
    }
}

fn resolve_declared_col_type(
    contract: &crate::physical::CollectionContract,
    col_name: &str,
) -> Option<DataType> {
    contract
        .declared_columns
        .iter()
        .find(|c| c.name == col_name)
        .and_then(|c| {
            DataType::from_sql_name(&c.data_type)
                .or_else(|| reddb_types::knowledge::resolve_type_name(&c.data_type))
        })
}

fn compile_fast_projections(
    tq: &reddb_rql::ast::TableQuery,
    row_schema: &Arc<Vec<String>>,
    matches_table: impl Fn(&str) -> bool,
) -> Option<(Vec<String>, FastProjection)> {
    let projections = effective_table_projections(tq);
    if projections.is_empty() {
        return None;
    }
    if matches!(projections.as_slice(), [Projection::All]) {
        let schema = reddb_engine::query::records::sys_schema_with_row_columns(row_schema);
        return Some((
            schema.iter().map(ToString::to_string).collect(),
            FastProjection::All,
        ));
    }
    let mut out_columns = Vec::with_capacity(projections.len());
    let mut out_schema_names: Vec<Arc<str>> = Vec::with_capacity(projections.len());
    let mut out_col_indices = Vec::with_capacity(projections.len());
    let mut push_col = |label: String, si: usize| {
        out_schema_names.push(Arc::from(label.as_str()));
        out_columns.push(label);
        out_col_indices.push(si);
    };
    for proj in &projections {
        match proj {
            Projection::All => {
                for (si, col_name) in row_schema.iter().enumerate() {
                    push_col(col_name.clone(), si);
                }
            }
            Projection::Column(col)
                if !col.contains('.') && !col.starts_with("LIT:") && !col.starts_with('_') =>
            {
                let si = row_schema.iter().position(|c| c == col)?;
                push_col(col.clone(), si);
            }
            Projection::Alias(col, alias)
                if !col.contains('.') && !col.starts_with("LIT:") && !col.starts_with('_') =>
            {
                let si = row_schema.iter().position(|c| c == col)?;
                push_col(alias.clone(), si);
            }
            Projection::Field(FieldRef::TableColumn { table, column }, alias)
                if matches_table(table) && !column.contains('.') && !column.starts_with('_') =>
            {
                let si = row_schema.iter().position(|c| c == column)?;
                let label = alias
                    .clone()
                    .unwrap_or_else(|| reddb_engine::query::labels::projection_name(proj));
                push_col(label, si);
            }
            _ => return None,
        }
    }
    (!out_columns.is_empty()).then(|| {
        (
            out_columns,
            FastProjection::Columns {
                indices: out_col_indices,
                schema: Arc::new(out_schema_names),
            },
        )
    })
}

fn resolve_fast_plan_cache<P, E>(
    cache_lock: &parking_lot::RwLock<HashMap<String, E>>,
    epoch: u64,
    template: &str,
    read_entry: impl Fn(&E) -> (u64, Option<Arc<P>>),
    make_entry: impl Fn(u64, Option<Arc<P>>) -> E,
    compile: impl FnOnce() -> Option<Result<Arc<P>, ()>>,
) -> Option<Arc<P>> {
    {
        let cache = cache_lock.read();
        if let Some(entry) = cache.get(template) {
            let (entry_epoch, plan) = read_entry(entry);
            if entry_epoch == epoch {
                return plan;
            }
        }
    }
    let compiled = match compile() {
        Some(Ok(plan)) => Some(plan),
        Some(Err(())) => return None,
        None => None,
    };
    let mut cache = cache_lock.write();
    if cache.len() >= FAST_POINT_LOOKUP_CACHE_MAX && !cache.contains_key(template) {
        cache.clear();
    }
    cache.insert(template.to_string(), make_entry(epoch, compiled.clone()));
    compiled
}

fn materialize_range_winners(
    manager: &crate::storage::unified::SegmentManager,
    plan: &FastRangeLimitPlan,
    winners: &[(Value, Option<Value>, crate::storage::unified::EntityId)],
    need: usize,
) -> Option<Vec<crate::storage::query::unified::UnifiedRecord>> {
    let start = plan.offset.min(winners.len());
    let end = need.min(winners.len());
    let chosen_ids: Vec<crate::storage::unified::EntityId> =
        winners[start..end].iter().map(|(_, _, id)| *id).collect();
    let mut materialized = Vec::with_capacity(chosen_ids.len());
    let mut fallback = false;
    manager.for_each_id(&chosen_ids, |pos, entity| {
        if fallback {
            return;
        }
        let Some(rec) = plan.projection.project(entity, &plan.expected_row_schema) else {
            fallback = true;
            return;
        };
        materialized.push((pos, rec));
    });
    if fallback || materialized.len() != chosen_ids.len() {
        return None;
    }
    materialized.sort_unstable_by_key(|(pos, _)| *pos);
    Some(materialized.into_iter().map(|(_, rec)| rec).collect())
}

impl RedDBRuntime {
    #[inline]
    fn check_fast_path_ready(&self) -> Option<RedDBResult<()>> {
        if !self.fast_point_lookup_context_eligible() {
            return None;
        }
        if crate::runtime::query_budget::request_cancelled() {
            return Some(Err(RedDBError::QuotaExceeded(
                "duration:query_cancelled:request_deadline".to_string(),
            )));
        }
        Some(Ok(()))
    }

    /// Compiled zero-AST-clone fast path for single-equality hash-indexed point lookups:
    /// `SELECT <cols> FROM <table> WHERE <indexed_col> = $1 [LIMIT N]`.
    pub(crate) fn try_fast_param_indexed_lookup(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if params.len() != 1 {
            return None;
        }
        if let Err(err) = self.check_fast_path_ready()? {
            return Some(Err(err));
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
        if let Err(err) = self.check_fast_path_ready()? {
            return Some(Err(err));
        }
        let (template, literal_val) = split_trailing_int_eq_literal(query)?;
        let plan = self.resolve_fast_point_lookup_plan(&template)?;
        self.execute_fast_point_lookup_plan(query, &plan, &literal_val)
    }

    /// Compiled zero-AST-clone fast path for 3-parameter indexed range pagination:
    /// `SELECT <cols> FROM <table> WHERE <eq_col> = $p1 AND <range_col> BETWEEN $p2 AND $p3
    ///  [ORDER BY <range_col> [ASC|DESC] [, <tie_col> [ASC|DESC]]] LIMIT L [OFFSET O]`.
    pub(crate) fn try_fast_param_range_limit_lookup(
        &self,
        query: &str,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if params.len() != 3 {
            return None;
        }
        if let Err(err) = self.check_fast_path_ready()? {
            return Some(Err(err));
        }
        let plan = self.resolve_fast_range_limit_plan(query)?;
        self.execute_fast_range_limit_plan(query, &plan, params)
    }

    /// Ad-hoc SQL fast path for `SELECT <cols> FROM <table> WHERE <indexed_col> IN (<i1>, ...)`.
    pub(crate) fn try_fast_literal_in_lookup(
        &self,
        query: &str,
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if let Err(err) = self.check_fast_path_ready()? {
            return Some(Err(err));
        }
        let (template, mut ints) = split_trailing_int_in_literals(query)?;
        let plan = self.resolve_fast_point_lookup_plan(&template)?;
        ints.sort_unstable();
        ints.dedup();
        self.execute_fast_int_in_lookup_plan(query, &plan, &ints)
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
        !self
            .inner
            .auth_store
            .read()
            .as_ref()
            .is_some_and(|auth| auth.iam_authorization_enabled())
    }

    fn parse_fast_table_query(
        &self,
        template: &str,
        allow_order_offset: bool,
    ) -> Option<reddb_rql::ast::TableQuery> {
        let trimmed = template.trim();
        if !trimmed.get(..6)?.eq_ignore_ascii_case("SELECT") {
            return None;
        }
        let QueryExpr::Table(tq) = reddb_rql::modes::parse_multi(template).ok()? else {
            return None;
        };
        if !matches!(tq.source, None | Some(TableSource::Name(_)))
            || tq.table.is_empty()
            || tq.table.eq_ignore_ascii_case("any")
            || tq.table.starts_with("red.")
            || tq.table.starts_with("information_schema.")
            || tq.table.starts_with("pg_")
            || !tq.group_by.is_empty()
            || !tq.group_by_exprs.is_empty()
            || tq.having.is_some()
            || tq.having_expr.is_some()
            || (!allow_order_offset && (!tq.order_by.is_empty() || tq.offset.is_some()))
            || tq.offset_param.is_some()
            || tq.limit_param.is_some()
            || tq.distinct
            || !tq.distinct_on.is_empty()
            || tq.expand.is_some()
            || tq.as_of.is_some()
            || tq.sessionize.is_some()
            || !tq.grouping_sets.is_empty()
            || self.inner.views.read().contains_key(&tq.table)
            || self.inner.foreign_tables.is_foreign_table(&tq.table)
            || self.is_rls_enabled(&tq.table)
            || self.vcs_is_versioned(&tq.table).unwrap_or(true)
            || self
                .inner
                .db
                .snapshot()
                .collection_has_timed_visibility(&tq.table)
        {
            return None;
        }
        Some(tq)
    }

    fn resolve_fast_table_schema(
        &self,
        tq: &reddb_rql::ast::TableQuery,
    ) -> Option<Result<(Arc<crate::physical::CollectionContract>, Arc<Vec<String>>), ()>> {
        if tq.select_items.iter().any(|item| {
            matches!(
                item,
                reddb_rql::ast::SelectItem::Expr { expr, .. }
                    if reddb_rql::sql_lowering::expr_contains_parameter(expr)
            )
        }) {
            return None;
        }
        let contract = self
            .inner
            .db
            .snapshot()
            .collection_contract_arc(&tq.table)?;
        if contract.declared_model != crate::catalog::CollectionModel::Table
            || contract.declared_columns.is_empty()
            || contract
                .declared_columns
                .iter()
                .any(|c| c.data_type.eq_ignore_ascii_case("secret"))
        {
            return None;
        }
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(&tq.table) else {
            return Some(Err(()));
        };
        if manager.has_backing() {
            return None;
        }
        let row_schema = manager.column_schema().unwrap_or_else(|| {
            Arc::new(
                contract
                    .declared_columns
                    .iter()
                    .map(|c| c.name.clone())
                    .collect(),
            )
        });
        Some(Ok((contract, row_schema)))
    }

    #[inline]
    fn fast_lookup_ready_manager(
        &self,
        table: &str,
        expected_row_schema: &Arc<Vec<String>>,
    ) -> Option<Arc<crate::storage::unified::SegmentManager>> {
        if self.is_rls_enabled(table)
            || self
                .inner
                .db
                .snapshot()
                .collection_has_timed_visibility(table)
            || !self.index_store_ref().collection_indexes_queryable(table)
        {
            return None;
        }
        let manager = self.inner.db.snapshot().store().get_collection(table)?;
        if manager.has_backing() {
            return None;
        }
        if let Some(current_schema) = manager.column_schema() {
            if !Arc::ptr_eq(&current_schema, expected_row_schema)
                && current_schema.as_slice() != expected_row_schema.as_slice()
            {
                return None;
            }
        }
        Some(manager)
    }

    fn resolve_fast_point_lookup_plan(&self, template: &str) -> Option<Arc<FastPointLookupPlan>> {
        resolve_fast_plan_cache(
            &self.inner.fast_point_lookup_cache,
            self.ddl_epoch(),
            template,
            |e| (e.epoch, e.plan.clone()),
            |epoch, plan| FastPointLookupCacheEntry { epoch, plan },
            || self.compile_fast_point_lookup_plan(template),
        )
    }

    /// Returns `Some(Ok(plan))` if eligible, `Some(Err(()))` if runtime state (e.g.
    /// empty table before first insert) is transient and should not be negatively
    /// cached, or `None` if the query shape is permanently ineligible for this DDL epoch.
    fn compile_fast_point_lookup_plan(
        &self,
        template: &str,
    ) -> Option<Result<Arc<FastPointLookupPlan>, ()>> {
        let tq = self.parse_fast_table_query(template, false)?;
        if matches!(tq.limit, Some(0)) {
            return None;
        }
        let matches_table = |qualifier: &str| {
            qualifier.is_empty() || qualifier == tq.table || tq.alias.as_deref() == Some(qualifier)
        };
        let Expr::BinaryOp {
            op: BinOp::Eq,
            lhs,
            rhs,
            ..
        } = tq.where_expr.as_ref()?
        else {
            return None;
        };
        let filter_col = match (lhs.as_ref(), rhs.as_ref()) {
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
            ) if matches_table(table) && !column.contains('.') && !column.starts_with('_') => {
                column.clone()
            }
            _ => return None,
        };
        let (contract, row_schema) = match self.resolve_fast_table_schema(&tq)? {
            Ok(pair) => pair,
            Err(()) => return Some(Err(())),
        };
        let filter_col_idx = row_schema.iter().position(|c| c == &filter_col)?;
        let filter_col_type = resolve_declared_col_type(&contract, &filter_col);
        let idx = self
            .index_store_ref()
            .find_hash_index_for_column(&tq.table, &filter_col)?;
        let hash_index_name: Arc<str> = Arc::from(idx.hash_lookup_name().as_ref());
        let (out_columns, projection) = compile_fast_projections(&tq, &row_schema, matches_table)?;
        Some(Ok(Arc::new(FastPointLookupPlan {
            table: tq.table,
            hash_index_name,
            is_unique_index: idx.unique,
            filter_col_idx,
            filter_col_type,
            out_columns,
            projection,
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
        let manager = self.fast_lookup_ready_manager(&plan.table, &plan.expected_row_schema)?;
        let coerced = coerce_point_param(raw_param, plan.filter_col_type)?;
        let key = encode_stack_hash_key(coerced.as_ref())?;
        let idx_store = self.index_store_ref();
        let snap_mgr = self.snapshot_manager();
        let gen_before = idx_store.indexed_mutation_generation_for(&plan.table);

        let mut stack_ids = [crate::storage::unified::EntityId::new(0); 4];
        let mut stack_len = 0usize;
        let mut spill_ids: Option<Vec<crate::storage::unified::EntityId>> = None;
        idx_store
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
            .ok()??;
        let candidates = spill_ids.as_deref().unwrap_or(&stack_ids[..stack_len]);

        let row_limit = plan.limit.unwrap_or(usize::MAX);
        let mut records = Vec::with_capacity(candidates.len().min(row_limit).min(4));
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
                if !visible
                    || !self
                        .inner
                        .db
                        .snapshot()
                        .entity_visible_at_read(&plan.table, entity)
                {
                    return Ok(None);
                }
                let row = entity.data.as_row().ok_or(())?;
                let filter_val =
                    row_col_val(row, &plan.expected_row_schema, plan.filter_col_idx).ok_or(())?;
                if !crate::runtime::join_filter::compare_runtime_values(
                    filter_val,
                    coerced.as_ref(),
                    CompareOp::Eq,
                ) {
                    return Ok(None);
                }
                plan.projection
                    .project(entity, &plan.expected_row_schema)
                    .map(Some)
                    .ok_or(())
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
        if fallback
            || ((!plan.is_unique_index || records.is_empty())
                && (!snap_mgr.is_idle_for_point_read()
                    || idx_store.indexed_mutation_active_for(&plan.table)))
            || idx_store.indexed_mutation_generation_for(&plan.table) != gen_before
        {
            return None;
        }
        fast_select_result(query, plan.out_columns.clone(), records, scanned)
    }

    fn execute_fast_int_in_lookup_plan(
        &self,
        query: &str,
        plan: &FastPointLookupPlan,
        sorted_ints: &[i64],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        if sorted_ints.is_empty() {
            return None;
        }
        match plan.filter_col_type {
            Some(DataType::Integer | DataType::BigInt) | None => {}
            Some(DataType::UnsignedInteger) if sorted_ints[0] >= 0 => {}
            _ => return None,
        }
        let manager = self.fast_lookup_ready_manager(&plan.table, &plan.expected_row_schema)?;
        let idx_store = self.index_store_ref();
        let snap_mgr = self.snapshot_manager();
        let gen_before = idx_store.indexed_mutation_generation_for(&plan.table);

        let encoded_keys: Vec<[u8; 8]> = sorted_ints.iter().map(|n| n.to_le_bytes()).collect();
        let mut candidates = Vec::with_capacity(sorted_ints.len());
        idx_store
            .hash
            .lookup_resident_many_with(
                &plan.table,
                &plan.hash_index_name,
                encoded_keys.iter().map(|k| k.as_slice()),
                |slice| candidates.extend_from_slice(slice),
            )
            .ok()??;
        if candidates.len() > 1 {
            candidates.sort_unstable();
            candidates.dedup();
        }

        let row_limit = plan.limit.unwrap_or(usize::MAX);
        let mut records = Vec::with_capacity(candidates.len().min(row_limit));
        let mut seen_logical = Vec::with_capacity(candidates.len().min(row_limit));
        let mut fallback = false;
        let mut scanned = 0u64;

        manager.for_each_id(&candidates, |_, entity| {
            if fallback || records.len() >= row_limit {
                return;
            }
            scanned += 1;
            let Some(visible) = snap_mgr.try_autocommit_point_visible(entity.xmin, entity.xmax)
            else {
                fallback = true;
                return;
            };
            if !visible
                || !self
                    .inner
                    .db
                    .snapshot()
                    .entity_visible_at_read(&plan.table, entity)
            {
                return;
            }
            let Some(row) = entity.data.as_row() else {
                fallback = true;
                return;
            };
            let Some(filter_val) = row_col_val(row, &plan.expected_row_schema, plan.filter_col_idx)
            else {
                fallback = true;
                return;
            };
            if extract_int_value(filter_val).is_none_or(|v| sorted_ints.binary_search(&v).is_err())
            {
                return;
            }
            let logical = entity.logical_id();
            if seen_logical.contains(&logical) {
                return;
            }
            seen_logical.push(logical);
            match plan.projection.project(entity, &plan.expected_row_schema) {
                Some(rec) => records.push(rec),
                None => fallback = true,
            }
        });

        if fallback
            || ((!plan.is_unique_index || records.len() < sorted_ints.len())
                && (!snap_mgr.is_idle_for_point_read()
                    || idx_store.indexed_mutation_active_for(&plan.table)
                    || idx_store.has_pending_insert_publications(&plan.table)))
            || idx_store.indexed_mutation_generation_for(&plan.table) != gen_before
        {
            return None;
        }
        fast_select_result(query, plan.out_columns.clone(), records, scanned)
    }

    fn resolve_fast_range_limit_plan(&self, template: &str) -> Option<Arc<FastRangeLimitPlan>> {
        resolve_fast_plan_cache(
            &self.inner.fast_range_limit_cache,
            self.ddl_epoch(),
            template,
            |e| (e.epoch, e.plan.clone()),
            |epoch, plan| FastRangeLimitCacheEntry { epoch, plan },
            || self.compile_fast_range_limit_plan(template),
        )
    }

    fn compile_fast_range_limit_plan(
        &self,
        template: &str,
    ) -> Option<Result<Arc<FastRangeLimitPlan>, ()>> {
        let tq = self.parse_fast_table_query(template, true)?;
        let limit = usize::try_from(tq.limit?).ok()?;
        let offset = usize::try_from(tq.offset.unwrap_or(0)).ok()?;
        if limit == 0 || offset.saturating_add(limit) > FAST_RANGE_LIMIT_MAX_WINDOW {
            return None;
        }
        let matches_table = |qualifier: &str| {
            qualifier.is_empty() || qualifier == tq.table || tq.alias.as_deref() == Some(qualifier)
        };
        let extract_col = |expr: &Expr| match expr {
            Expr::Column {
                field: FieldRef::TableColumn { table, column },
                ..
            } if matches_table(table) && !column.contains('.') && !column.starts_with('_') => {
                Some(column.clone())
            }
            _ => None,
        };
        let extract_eq_param = |expr: &Expr| {
            let Expr::BinaryOp {
                op: BinOp::Eq,
                lhs,
                rhs,
                ..
            } = expr
            else {
                return None;
            };
            match (lhs.as_ref(), rhs.as_ref()) {
                (col_expr, Expr::Parameter { index, .. })
                | (Expr::Parameter { index, .. }, col_expr)
                    if *index < 3 =>
                {
                    Some((extract_col(col_expr)?, *index))
                }
                _ => None,
            }
        };
        let extract_between_params = |expr: &Expr| {
            let inner = match expr {
                Expr::BinaryOp {
                    op: BinOp::Eq,
                    lhs,
                    rhs,
                    ..
                } => match (lhs.as_ref(), rhs.as_ref()) {
                    (
                        other,
                        Expr::Literal {
                            value: Value::Boolean(true),
                            ..
                        },
                    )
                    | (
                        Expr::Literal {
                            value: Value::Boolean(true),
                            ..
                        },
                        other,
                    ) => other,
                    _ => expr,
                },
                _ => expr,
            };
            let Expr::Between {
                target,
                low,
                high,
                negated: false,
                ..
            } = inner
            else {
                return None;
            };
            let col = extract_col(target)?;
            let (Expr::Parameter { index: lo_idx, .. }, Expr::Parameter { index: hi_idx, .. }) =
                (low.as_ref(), high.as_ref())
            else {
                return None;
            };
            (*lo_idx < 3 && *hi_idx < 3).then_some((col, *lo_idx, *hi_idx))
        };

        let Expr::BinaryOp {
            op: BinOp::And,
            lhs,
            rhs,
            ..
        } = tq.where_expr.as_ref()?
        else {
            return None;
        };
        let ((eq_col, eq_param_idx), (range_col, lo_param_idx, hi_param_idx)) =
            match (extract_eq_param(lhs), extract_between_params(rhs)) {
                (Some(eq), Some(bw)) => (eq, bw),
                _ => match (extract_between_params(lhs), extract_eq_param(rhs)) {
                    (Some(bw), Some(eq)) => (eq, bw),
                    _ => return None,
                },
            };
        if eq_param_idx == lo_param_idx
            || eq_param_idx == hi_param_idx
            || lo_param_idx == hi_param_idx
        {
            return None;
        }

        let (descending, tie_break_col) = match tq.order_by.as_slice() {
            [] => (false, None),
            [primary] => {
                if primary.expr.is_some() {
                    return None;
                }
                let FieldRef::TableColumn { table, column } = &primary.field else {
                    return None;
                };
                if !matches_table(table) || column != &range_col {
                    return None;
                }
                (!primary.ascending, None)
            }
            [primary, secondary] => {
                if primary.expr.is_some() || secondary.expr.is_some() {
                    return None;
                }
                let (
                    FieldRef::TableColumn {
                        table: t1,
                        column: c1,
                    },
                    FieldRef::TableColumn {
                        table: t2,
                        column: c2,
                    },
                ) = (&primary.field, &secondary.field)
                else {
                    return None;
                };
                if !matches_table(t1)
                    || c1 != &range_col
                    || !matches_table(t2)
                    || c2.contains('.')
                    || c2.starts_with('_')
                {
                    return None;
                }
                (!primary.ascending, Some((c2.clone(), secondary.ascending)))
            }
            _ => return None,
        };

        let (contract, row_schema) = match self.resolve_fast_table_schema(&tq)? {
            Ok(pair) => pair,
            Err(()) => return Some(Err(())),
        };
        let eq_col_idx = row_schema.iter().position(|c| c == &eq_col)?;
        let range_col_idx = row_schema.iter().position(|c| c == &range_col)?;
        let tie_break = match tie_break_col {
            Some((col, asc)) => Some((row_schema.iter().position(|c| c == &col)?, asc)),
            None => None,
        };
        let eq_col_type = resolve_declared_col_type(&contract, &eq_col);
        let range_col_type = resolve_declared_col_type(&contract, &range_col);
        if !matches!(
            range_col_type,
            Some(
                DataType::Float | DataType::Integer | DataType::BigInt | DataType::UnsignedInteger
            )
        ) {
            return None;
        }

        let idx_store = self.index_store_ref();
        let comp_cols = [eq_col.clone(), range_col.clone()];
        let access = if idx_store.sorted.has_composite_index(&tq.table, &comp_cols) {
            RangeAccessPlan::CompositeBTree {
                columns: comp_cols,
                descending,
            }
        } else if let Some(idx) = idx_store.find_hash_index_for_column(&tq.table, &eq_col) {
            RangeAccessPlan::EqHashTopK {
                hash_index_name: Arc::from(idx.hash_lookup_name().as_ref()),
                descending,
            }
        } else {
            return None;
        };

        let (out_columns, projection) = compile_fast_projections(&tq, &row_schema, matches_table)?;
        Some(Ok(Arc::new(FastRangeLimitPlan {
            table: tq.table,
            access,
            eq_col_idx,
            eq_col_type,
            eq_param_idx,
            range_col_idx,
            range_col_type,
            lo_param_idx,
            hi_param_idx,
            tie_break,
            out_columns,
            projection,
            expected_row_schema: row_schema,
            limit,
            offset,
        })))
    }

    #[inline]
    fn match_fast_range_entity(
        &self,
        snap_mgr: &crate::storage::transaction::snapshot::SnapshotManager,
        plan: &FastRangeLimitPlan,
        entity: &crate::storage::UnifiedEntity,
        eq_val: &Value,
        lo_val: &Value,
        hi_val: &Value,
    ) -> Result<Option<(Value, Option<Value>)>, ()> {
        let visible = snap_mgr
            .try_autocommit_point_visible(entity.xmin, entity.xmax)
            .ok_or(())?;
        if !visible
            || !self
                .inner
                .db
                .snapshot()
                .entity_visible_at_read(&plan.table, entity)
        {
            return Ok(None);
        }
        let row = entity.data.as_row().ok_or(())?;
        let eq_field = row_col_val(row, &plan.expected_row_schema, plan.eq_col_idx).ok_or(())?;
        if !crate::runtime::join_filter::compare_runtime_values(eq_field, eq_val, CompareOp::Eq) {
            return Ok(None);
        }
        let rv = row_col_val(row, &plan.expected_row_schema, plan.range_col_idx).ok_or(())?;
        if rv.is_null()
            || compare_values_ordering(rv, lo_val) == std::cmp::Ordering::Less
            || compare_values_ordering(rv, hi_val) == std::cmp::Ordering::Greater
        {
            return Ok(None);
        }
        let tie = match plan.tie_break {
            Some((ci, _)) => {
                let tv = row_col_val(row, &plan.expected_row_schema, ci).ok_or(())?;
                if tv.is_null() {
                    return Err(());
                }
                Some(tv.clone())
            }
            None => None,
        };
        Ok(Some((rv.clone(), tie)))
    }

    fn execute_fast_range_limit_plan(
        &self,
        query: &str,
        plan: &FastRangeLimitPlan,
        params: &[Value],
    ) -> Option<RedDBResult<RuntimeQueryResult>> {
        let manager = self.fast_lookup_ready_manager(&plan.table, &plan.expected_row_schema)?;
        let eq_val = coerce_range_param(&params[plan.eq_param_idx], plan.eq_col_type)?;
        let lo_val = coerce_range_param(&params[plan.lo_param_idx], plan.range_col_type)?;
        let hi_val = coerce_range_param(&params[plan.hi_param_idx], plan.range_col_type)?;

        let idx_store = self.index_store_ref();
        let snap_mgr = self.snapshot_manager();
        if !snap_mgr.is_idle_for_point_read()
            || idx_store.indexed_mutation_active_for(&plan.table)
            || idx_store.has_pending_insert_publications(&plan.table)
        {
            return None;
        }
        let gen_before = idx_store.indexed_mutation_generation_for(&plan.table);

        if compare_values_ordering(lo_val.as_ref(), hi_val.as_ref()) == std::cmp::Ordering::Greater
        {
            return fast_select_result(query, plan.out_columns.clone(), Vec::new(), 0);
        }

        let need = plan.offset.saturating_add(plan.limit);
        let mut scanned = 0u64;
        let mut fallback = false;
        let winners: Vec<(Value, Option<Value>, crate::storage::unified::EntityId)> = match &plan
            .access
        {
            RangeAccessPlan::CompositeBTree {
                columns,
                descending,
            } => {
                let eq_key = crate::runtime::index_store::value_to_sorted_key(eq_val.as_ref())?;
                let lo_key = crate::runtime::index_store::value_to_sorted_key(lo_val.as_ref())?;
                let hi_key = crate::runtime::index_store::value_to_sorted_key(hi_val.as_ref())?;
                let prefix = [eq_key];

                let mut winners = Vec::with_capacity(need.min(64) + 8);
                let mut seen_logical = Vec::with_capacity(need.min(64) + 8);
                let mut boundary_val: Option<Value> = None;
                let mut skip = 0usize;
                let mut batch = [crate::storage::unified::EntityId::new(0); 64];
                let mut batch_hits = Vec::with_capacity(64);

                'scan: loop {
                    let window_len = if boundary_val.is_some() {
                        16
                    } else {
                        (need.saturating_sub(winners.len()).saturating_add(8)).clamp(16, 64)
                    };
                    let (copied, exhausted) = idx_store.sorted.composite_prefix_range_window(
                        &plan.table,
                        columns,
                        &prefix,
                        lo_key.clone(),
                        hi_key.clone(),
                        *descending,
                        skip,
                        &mut batch[..window_len],
                    )?;
                    if copied == 0 {
                        break;
                    }
                    skip += copied;
                    batch_hits.clear();

                    manager.for_each_id(&batch[..copied], |pos, entity| {
                        if fallback {
                            return;
                        }
                        scanned += 1;
                        match self.match_fast_range_entity(
                            &snap_mgr,
                            plan,
                            entity,
                            eq_val.as_ref(),
                            lo_val.as_ref(),
                            hi_val.as_ref(),
                        ) {
                            Ok(Some((rv, tie))) => {
                                batch_hits.push((pos, rv, tie, entity.logical_id(), entity.id))
                            }
                            Ok(None) => {}
                            Err(()) => fallback = true,
                        }
                    });
                    if fallback {
                        return None;
                    }
                    batch_hits.sort_unstable_by_key(|(pos, _, _, _, _)| *pos);

                    for (_, rv, tie, logical, eid) in batch_hits.drain(..) {
                        if seen_logical.contains(&logical) {
                            continue;
                        }
                        if let Some(ref bval) = boundary_val {
                            if compare_values_ordering(&rv, bval) != std::cmp::Ordering::Equal {
                                break 'scan;
                            }
                            seen_logical.push(logical);
                            winners.push((rv, tie, eid));
                        } else {
                            seen_logical.push(logical);
                            if winners.len() + 1 >= need {
                                if plan.tie_break.is_some() {
                                    boundary_val = Some(rv.clone());
                                    winners.push((rv, tie, eid));
                                } else {
                                    winners.push((rv, tie, eid));
                                    break 'scan;
                                }
                            } else {
                                winners.push((rv, tie, eid));
                            }
                        }
                    }
                    if exhausted {
                        break;
                    }
                }
                if let Some((_, tie_asc)) = plan.tie_break {
                    if winners.len() > 1 {
                        winners.sort_by(|a, b| compare_range_winner(a, b, *descending, tie_asc));
                    }
                }
                winners
            }
            RangeAccessPlan::EqHashTopK {
                hash_index_name,
                descending,
            } => {
                let eq_hash_key = encode_stack_hash_key(eq_val.as_ref())?;
                let mut candidates = Vec::new();
                idx_store
                    .hash
                    .lookup_resident_with(
                        &plan.table,
                        hash_index_name,
                        eq_hash_key.as_bytes(),
                        |slice| {
                            candidates.extend_from_slice(slice);
                        },
                    )
                    .ok()??;
                let mut matched = Vec::with_capacity(candidates.len().min(need * 2));
                let mut seen_logical = Vec::with_capacity(candidates.len().min(need * 2));
                manager.for_each_id(&candidates, |_, entity| {
                    if fallback {
                        return;
                    }
                    scanned += 1;
                    match self.match_fast_range_entity(
                        &snap_mgr,
                        plan,
                        entity,
                        eq_val.as_ref(),
                        lo_val.as_ref(),
                        hi_val.as_ref(),
                    ) {
                        Ok(Some((rv, tie))) => {
                            let logical = entity.logical_id();
                            if !seen_logical.contains(&logical) {
                                seen_logical.push(logical);
                                matched.push((rv, tie, entity.id));
                            }
                        }
                        Ok(None) => {}
                        Err(()) => fallback = true,
                    }
                });
                if fallback {
                    return None;
                }
                let desc = *descending;
                let tie_asc = plan.tie_break.is_none_or(|(_, asc)| asc);
                let cmp = |a: &(Value, Option<Value>, crate::storage::unified::EntityId),
                           b: &(Value, Option<Value>, crate::storage::unified::EntityId)| {
                    compare_range_winner(a, b, desc, tie_asc)
                };
                if matched.len() > need {
                    matched.select_nth_unstable_by(need, cmp);
                    matched.truncate(need);
                }
                matched.sort_by(cmp);
                matched
            }
        };

        let records = materialize_range_winners(&manager, plan, &winners, need)?;
        if !snap_mgr.is_idle_for_point_read()
            || idx_store.indexed_mutation_active_for(&plan.table)
            || idx_store.has_pending_insert_publications(&plan.table)
            || idx_store.indexed_mutation_generation_for(&plan.table) != gen_before
        {
            return None;
        }
        fast_select_result(query, plan.out_columns.clone(), records, scanned)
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
        let store = self.inner.db.snapshot().store();
        let entity = store
            .get(
                table_name,
                crate::storage::unified::EntityId::new(entity_id),
            )
            .filter(entity_visible_under_current_snapshot)
            .filter(|entity| {
                self.inner
                    .db
                    .snapshot()
                    .entity_visible_at_read(table_name, entity)
            });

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
        self.inner.fast_range_limit_cache.write().clear();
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
        let store = self.inner.db.snapshot().store();
        crate::storage::query::planner::stats_catalog::clear_table_stats(store.as_ref(), table);
        self.invalidate_plan_cache();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
        rt.execute_query(sql).expect(sql)
    }

    fn insert_rows(
        rt: &RedDBRuntime,
        table: &str,
        cols: &str,
        range: std::ops::RangeInclusive<i64>,
        step: usize,
        row: impl Fn(i64) -> String,
    ) {
        let start = *range.start();
        let end = *range.end();
        let mut base = start;
        while base <= end {
            let chunk_end = (base + step as i64 - 1).min(end);
            let vals: Vec<String> = (base..=chunk_end).map(&row).collect();
            exec(
                rt,
                &format!("INSERT INTO {table} ({cols}) VALUES {}", vals.join(", ")),
            );
            base = chunk_end + 1;
        }
    }

    #[test]
    fn fast_wildcard_keeps_the_row_envelope_and_user_columns() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        exec(&rt, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT)");
        exec(&rt, "INSERT INTO items (id, kind) VALUES (1, 'custom')");
        let query = "SELECT * FROM items WHERE id = $1";
        let page = rt
            .try_fast_param_indexed_lookup(query, &[Value::BigInt(1)])
            .expect("indexed lookup")
            .expect("select");
        let row = &page.result.records[0];
        assert_eq!(row.get("kind"), Some(&Value::text("custom")));
        assert_eq!(row.get("rkind"), Some(&Value::text("row")));
        assert_eq!(row.get("collection"), Some(&Value::text("items")));
        assert!(matches!(row.get("rid"), Some(Value::UnsignedInteger(_))));
        assert!(page.result.columns.iter().any(|c| c == "rid"));
        assert_eq!(
            page.result.columns.iter().filter(|c| *c == "kind").count(),
            1
        );
    }

    #[test]
    fn fast_indexed_point_lookup_honors_mvcc_ddl_null_and_cancellation() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        exec(&rt, "CREATE TABLE fp_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, title TEXT NOT NULL, payload TEXT NOT NULL)");
        let sql = "SELECT id, title FROM fp_items WHERE id = $1";
        assert!(rt
            .execute_query_with_params(sql, &[Value::BigInt(1)])
            .expect("empty")
            .result
            .records
            .is_empty());

        exec(&rt, "INSERT INTO fp_items (id, org_id, title, payload) VALUES (1, 10, 'alpha', 'p1'), (2, 10, 'beta', 'p2'), (3, 20, 'gamma', 'p3')");

        let r1 = rt
            .execute_query_with_params(sql, &[Value::BigInt(2)])
            .expect("bigint");
        assert_eq!(r1.result.columns, vec!["id", "title"]);
        assert_eq!(r1.result.records.len(), 1);
        assert_eq!(r1.result.records[0].get("id"), Some(&Value::BigInt(2)));
        assert_eq!(
            r1.result.records[0].get("title"),
            Some(&Value::text("beta"))
        );

        let r2 = rt
            .execute_query_with_params(sql, &[Value::Integer(3)])
            .expect("coerced int");
        assert_eq!(
            r2.result.records[0].get("title"),
            Some(&Value::text("gamma"))
        );

        let lit = exec(&rt, "SELECT id, title FROM fp_items WHERE id = 1");
        assert_eq!(lit.result.records.len(), 1);
        assert_eq!(
            lit.result.records[0].get("title"),
            Some(&Value::text("alpha"))
        );

        assert!(rt
            .execute_query_with_params(sql, &[Value::Null])
            .expect("null")
            .result
            .records
            .is_empty());
        assert!(rt
            .execute_query_with_params(sql, &[Value::BigInt(999)])
            .expect("miss")
            .result
            .records
            .is_empty());

        crate::runtime::mvcc::set_current_connection_id(910_001);
        exec(&rt, "BEGIN");
        exec(&rt, "UPDATE fp_items SET title = 'beta-tx' WHERE id = 2");
        assert_eq!(
            rt.execute_query_with_params(sql, &[Value::BigInt(2)])
                .expect("own tx")
                .result
                .records[0]
                .get("title"),
            Some(&Value::text("beta-tx"))
        );
        crate::runtime::mvcc::set_current_connection_id(910_002);
        assert_eq!(
            rt.execute_query_with_params(sql, &[Value::BigInt(2)])
                .expect("other")
                .result
                .records[0]
                .get("title"),
            Some(&Value::text("beta"))
        );
        crate::runtime::mvcc::set_current_connection_id(910_001);
        exec(&rt, "ROLLBACK");
        crate::runtime::mvcc::clear_current_connection_id();

        exec(&rt, "DELETE FROM fp_items WHERE id = 1");
        assert!(exec(&rt, "SELECT id, title FROM fp_items WHERE id = 1")
            .result
            .records
            .is_empty());

        let cancel = crate::runtime::query_budget::RequestCancellation::new();
        cancel.cancel();
        let _scope = cancel.install();
        let err = rt
            .execute_query_with_params(sql, &[Value::BigInt(2)])
            .expect_err("cancelled");
        assert!(
            matches!(err, RedDBError::QuotaExceeded(ref msg) if msg.contains("query_cancelled"))
        );
    }

    #[test]
    fn hoisted_bulk_insert_uniqueness_and_medium_group_by_parity() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        exec(&rt, "CREATE TABLE gb_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL)");

        let dup_batch = rt
            .execute_query(
                "INSERT INTO gb_items (id, org_id, score) VALUES (1, 1, 10.0), (1, 2, 20.0)",
            )
            .expect_err("duplicate in batch");
        assert!(
            dup_batch
                .to_string()
                .contains("batch insert violates uniqueness rule"),
            "got: {dup_batch}"
        );

        insert_rows(&rt, "gb_items", "id, org_id, score", 1..=2_000, 500, |i| {
            format!("({i}, {}, {:.1})", (i % 50) + 1, (i % 100) as f64)
        });

        let dup_existing = rt
            .execute_query("INSERT INTO gb_items (id, org_id, score) VALUES (500, 1, 99.0)")
            .expect_err("duplicate existing");
        let msg = dup_existing.to_string().to_lowercase();
        assert!(
            msg.contains("unique") || msg.contains("primary"),
            "got: {dup_existing}"
        );

        let res = exec(&rt, "SELECT org_id, COUNT(*) AS cnt, SUM(score) AS sum_s, AVG(score) AS avg_s FROM gb_items GROUP BY org_id");
        assert_eq!(res.result.records.len(), 50);
        let total_cnt: i64 = res
            .result
            .records
            .iter()
            .map(|r| extract_int_value(r.get("cnt").unwrap()).unwrap())
            .sum();
        assert_eq!(total_cnt, 2_000);
    }

    #[test]
    fn sql_table_update_preserves_columnar_schema_and_direct_join_fast_path() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        exec(
            &rt,
            "CREATE TABLE upd_orgs (id BIGINT PRIMARY KEY, plan VARCHAR(32) NOT NULL)",
        );
        exec(&rt, "CREATE TABLE upd_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, title VARCHAR(128) NOT NULL)");
        exec(
            &rt,
            "INSERT INTO upd_orgs (id, plan) VALUES (1, 'pro'), (2, 'enterprise')",
        );
        exec(&rt, "INSERT INTO upd_items (id, org_id, score, title) VALUES (1, 1, 100.0, 'a'), (2, 1, 600.0, 'b'), (3, 2, 700.0, 'c')");
        exec(&rt, "UPDATE upd_items SET score = 800.0 WHERE id = 1");
        exec(&rt, "UPDATE upd_items SET score = 900.0 WHERE id = 3");

        let mgr = rt.db().store().get_collection("upd_items").expect("mgr");
        let expected_schema = mgr.column_schema().expect("schema");
        let mut live_checked = 0usize;
        mgr.scan_for_each(None, |entity| {
            if entity.xmax != 0 {
                return true;
            }
            let row = entity.data.as_row().expect("row");
            assert!(
                row.named.is_none(),
                "UPDATE downgraded columnar RowData: {:?}",
                row.named
            );
            assert!(
                row.get_field("key").is_none(),
                "UPDATE injected synthetic 'key'"
            );
            assert!(row
                .schema
                .as_ref()
                .is_some_and(|s| Arc::ptr_eq(s, &expected_schema)));
            live_checked += 1;
            true
        });
        assert_eq!(live_checked, 3);

        let fast = rt
            .try_fast_param_indexed_lookup(
                "SELECT id, score, title FROM upd_items WHERE id = $1",
                &[Value::BigInt(1)],
            )
            .expect("fast eligible")
            .expect("lookup ok");
        assert_eq!(
            (
                fast.result.records.len(),
                fast.result.records[0].get("score")
            ),
            (1, Some(&Value::Float(800.0)))
        );

        let join = exec(
            &rt,
            "SELECT o.plan AS plan, COUNT(*) AS cnt, AVG(i.score) AS avg_s \
             FROM upd_items i INNER JOIN upd_orgs o ON i.org_id = o.id WHERE i.score > 500.0 GROUP BY o.plan",
        );
        assert_eq!(join.result.records.len(), 2);
        let by_plan: HashMap<String, i64> = join
            .result
            .records
            .iter()
            .map(|rec| {
                let plan = match rec.get("plan") {
                    Some(Value::Text(s)) => s.to_string(),
                    other => panic!("unexpected plan: {other:?}"),
                };
                (plan, extract_int_value(rec.get("cnt").unwrap()).unwrap())
            })
            .collect();
        assert_eq!(by_plan.get("pro"), Some(&2));
        assert_eq!(by_plan.get("enterprise"), Some(&1));
    }

    #[test]
    fn fast_point_lookup_stays_lock_free_on_untouched_rows_under_active_writer() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        exec(
            &rt,
            "CREATE TABLE conc_pk (id BIGINT PRIMARY KEY, name TEXT)",
        );
        exec(
            &rt,
            "INSERT INTO conc_pk (id, name) VALUES (1, 'one'), (2, 'two')",
        );

        let sql = "SELECT id, name FROM conc_pk WHERE id = $1";
        assert_eq!(
            rt.try_fast_param_indexed_lookup(sql, &[Value::BigInt(2)])
                .expect("warm")
                .expect("ok")
                .result
                .records
                .len(),
            1
        );

        let snap_mgr = rt.snapshot_manager();
        let active_xid = snap_mgr.begin();
        let hit = rt
            .try_fast_param_indexed_lookup(sql, &[Value::BigInt(2)])
            .expect("fast under active writer")
            .expect("ok");
        assert_eq!(
            (hit.result.records.len(), hit.result.records[0].get("name")),
            (1, Some(&Value::text("two")))
        );

        let snap_mgr_bg = Arc::clone(&snap_mgr);
        let t0 = std::time::Instant::now();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(2));
            snap_mgr_bg.commit(active_xid);
        });
        assert!(snap_mgr.await_real_writers_of("conc_pk", std::time::Duration::from_secs(2)));
        handle.join().expect("join writer");
        assert!(t0.elapsed() < std::time::Duration::from_millis(500));
    }

    #[test]
    fn serverless_paged_vacuum_full_after_updates_and_80pct_delete_shrinks_file() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("svl_vac.rdb");
        let opts = crate::RedDBOptions::persistent(&db_path)
            .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
            .expect("serverless profile");
        let rt = RedDBRuntime::with_options(opts).expect("open serverless");
        exec(&rt, "CREATE TABLE sv_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, payload TEXT NOT NULL)");
        exec(
            &rt,
            "CREATE INDEX sv_items_org_score_idx ON sv_items (org_id, score)",
        );
        insert_rows(
            &rt,
            "sv_items",
            "id, org_id, score, payload",
            1..=2_000,
            500,
            |i| {
                format!(
                    "({i}, {}, {:.1}, 'payload-record-number-{i}-padding-for-multi-page-btree')",
                    (i % 50) + 1,
                    (i % 1000) as f64
                )
            },
        );
        exec(&rt, "VACUUM FULL");
        let size_full = std::fs::metadata(&db_path).expect("meta full").len();

        for i in 1..=30i64 {
            exec(
                &rt,
                &format!("UPDATE sv_items SET score = {}.5 WHERE id = {i}", i * 10),
            );
        }
        exec(&rt, "DELETE FROM sv_items WHERE id > 400");
        exec(&rt, "VACUUM FULL");
        assert_eq!(
            exec(&rt, "SELECT COUNT(*) AS cnt FROM sv_items")
                .result
                .records[0]
                .get("cnt"),
            Some(&Value::Integer(400))
        );
        let size_after = std::fs::metadata(&db_path).expect("meta after").len();
        assert!(
            size_after < size_full,
            "before={size_full}, after={size_after}"
        );
    }

    #[test]
    fn embedded_write_through_concurrent_point_updates_coalesce_and_survive_cold_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let opts = RedDBOptions::persistent(dir.path().join("embedded_concurrent_upd.rdb"));
        {
            let rt = Arc::new(RedDBRuntime::with_options(opts.clone()).expect("open embedded"));
            exec(&rt, "CREATE TABLE emb_items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, note TEXT NOT NULL)");
            exec(&rt, "CREATE INDEX emb_items_org_idx ON emb_items (org_id)");
            insert_rows(
                &rt,
                "emb_items",
                "id, org_id, score, note",
                1..=200,
                200,
                |i| format!("({i}, {}, {i}.0, 'init-{i}')", (i % 10) + 1),
            );

            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let writers: Vec<_> = (0..2i64)
                .map(|w| {
                    let rt = Arc::clone(&rt);
                    std::thread::spawn(move || {
                        for id in (w * 100 + 1)..(w * 100 + 101) {
                            exec(&rt, &format!("UPDATE emb_items SET score = {}.5, note = 'upd-{id}' WHERE id = {id}", id * 10));
                        }
                    })
                })
                .collect();
            let readers: Vec<_> = (0..2i64)
                .map(|r| {
                    let (rt, done) = (Arc::clone(&rt), Arc::clone(&done));
                    std::thread::spawn(move || {
                        let mut reads = 0usize;
                        while !done.load(std::sync::atomic::Ordering::Acquire) {
                            let id = ((reads as i64 + r * 37) % 200) + 1;
                            assert_eq!(
                                exec(
                                    &rt,
                                    &format!(
                                        "SELECT id, score, note FROM emb_items WHERE id = {id}"
                                    )
                                )
                                .result
                                .records
                                .len(),
                                1
                            );
                            reads += 1;
                        }
                        assert!(reads > 0);
                    })
                })
                .collect();
            for h in writers {
                h.join().expect("writer join");
            }
            done.store(true, std::sync::atomic::Ordering::Release);
            for h in readers {
                h.join().expect("reader join");
            }
        }

        let rt = RedDBRuntime::with_options(opts).expect("cold reopen");
        for id in [1i64, 50, 100, 101, 150, 200] {
            let res = exec(
                &rt,
                &format!("SELECT score, note FROM emb_items WHERE id = {id}"),
            );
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
        let verify_boot = |rt: &RedDBRuntime, label: &str| {
            let store = rt.db().store();
            assert_eq!(
                store.get_config("storage.deploy.profile"),
                Some(Value::text(label))
            );
            assert!(store.get_config("ai.max_embedding_inputs").is_some());
            assert!(store.get_config("vcs.default_branch").is_some());
            assert!(store.get_config("durability.mode").is_some());
            for sys_col in ["red.config", "red.vault", "red.control_events"] {
                assert!(
                    rt.db().collection_contract(sys_col).is_some(),
                    "{label}: {sys_col}"
                );
            }
        };
        for (label, preset) in [
            ("embedded", None),
            (
                "serverless",
                Some(crate::storage::StorageDeployPreset::Serverless),
            ),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let mut opts = RedDBOptions::persistent(dir.path().join(format!("boot_{label}.rdb")));
            if let Some(p) = preset {
                opts = opts
                    .with_storage_profile(p.selection())
                    .expect("storage profile");
            }
            verify_boot(
                &RedDBRuntime::with_options(opts.clone()).expect("fresh boot"),
                label,
            );
            verify_boot(
                &RedDBRuntime::with_options(opts).expect("cold reopen"),
                label,
            );
        }
    }

    #[test]
    fn wave3_canonical_key_and_change_event_stay_compact() {
        assert!(std::mem::size_of::<reddb_types::CanonicalKey>() <= 32);
        assert!(std::mem::size_of::<crate::replication::cdc::ChangeEvent>() <= 128);
    }

    #[test]
    fn fast_range_limit_with_tie_breaker_matches_full_executor_after_updates() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        exec(&rt, "CREATE TABLE items (id BIGINT PRIMARY KEY, org_id BIGINT NOT NULL, score DOUBLE PRECISION NOT NULL, title TEXT NOT NULL)");
        exec(
            &rt,
            "CREATE INDEX items_org_score_idx ON items (org_id, score)",
        );
        for i in 1..=120i64 {
            let score = ((i % 25) as f64) * 10.0 + 50.0;
            exec(&rt, &format!("INSERT INTO items (id, org_id, score, title) VALUES ({i}, 7, {score}, 'item-{i}')"));
        }
        exec(
            &rt,
            "UPDATE items SET score = 260.0, title = 'updated-10' WHERE id = 10",
        );
        exec(&rt, "DELETE FROM items WHERE id IN (2, 15, 25)");

        let sql = "SELECT id, title, score FROM items WHERE org_id = $1 AND score BETWEEN $2 AND $3 ORDER BY score DESC, id ASC LIMIT 12 OFFSET 5";
        let params = [Value::BigInt(7), Value::Float(100.0), Value::Float(270.0)];
        let fast = rt
            .try_fast_param_range_limit_lookup(sql, &params)
            .expect("fast fired")
            .expect("ok");
        assert!(
            fast.result.stats.rows_scanned < 90,
            "scanned={}",
            fast.result.stats.rows_scanned
        );

        let full = exec(&rt, "SELECT id, title, score FROM items WHERE org_id = 7 AND score BETWEEN 100.0 AND 270.0 ORDER BY score DESC, id ASC LIMIT 12 OFFSET 5");
        assert_eq!(fast.result.records.len(), 12);
        assert_eq!(fast.result.records.len(), full.result.records.len());
        for (idx, (f_rec, e_rec)) in fast
            .result
            .records
            .iter()
            .zip(full.result.records.iter())
            .enumerate()
        {
            for col in ["id", "title", "score"] {
                assert_eq!(f_rec.get(col), e_rec.get(col), "row {idx} col {col}");
            }
        }
        exec(&rt, "BEGIN");
        assert!(rt.try_fast_param_range_limit_lookup(sql, &params).is_none());
        exec(&rt, "ROLLBACK");
    }

    #[test]
    fn fast_literal_in_lookup_matches_full_executor_and_rejects_not_in() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        exec(&rt, "CREATE TABLE items (id BIGINT PRIMARY KEY, title TEXT NOT NULL, score DOUBLE PRECISION NOT NULL)");
        for i in 1..=50i64 {
            exec(
                &rt,
                &format!(
                    "INSERT INTO items (id, title, score) VALUES ({i}, 't-{i}', {}.5)",
                    i * 2
                ),
            );
        }
        exec(&rt, "UPDATE items SET title = 'changed-12' WHERE id = 12");
        exec(&rt, "DELETE FROM items WHERE id = 20");

        let fast = rt
            .try_fast_literal_in_lookup(
                "SELECT id, title FROM items WHERE id IN (3, 12, 12, 20, 35, 999, 1)",
            )
            .expect("fast IN fired")
            .expect("ok");
        let mut fast_rows: Vec<(i64, String)> = fast
            .result
            .records
            .iter()
            .map(|r| {
                let id = extract_int_value(r.get("id").unwrap()).unwrap();
                let Value::Text(title) = r.get("title").unwrap() else {
                    panic!("expected text")
                };
                (id, title.to_string())
            })
            .collect();
        fast_rows.sort_by_key(|(id, _)| *id);
        assert_eq!(
            fast_rows,
            vec![
                (1, "t-1".into()),
                (3, "t-3".into()),
                (12, "changed-12".into()),
                (35, "t-35".into())
            ]
        );

        assert!(rt
            .try_fast_literal_in_lookup("SELECT id, title FROM items WHERE id NOT IN (1, 2, 3)")
            .is_none());
        assert_eq!(
            exec(&rt, "SELECT id FROM items WHERE id NOT IN (1, 2, 3)")
                .result
                .records
                .len(),
            46
        );
    }

    #[test]
    fn wave4_update_plan_cache_hits_and_bigint_point_update_preserves_columnar() {
        let rt = RedDBRuntime::in_memory().expect("in_memory");
        exec(&rt, "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT NOT NULL)");
        for id in 1..=20i64 {
            exec(
                &rt,
                &format!(
                    "INSERT INTO accounts (id, balance, note) VALUES ({id}, {}, 'n-{id}')",
                    id * 100
                ),
            );
        }
        let manager = rt
            .db()
            .store()
            .get_collection("accounts")
            .expect("accounts");
        let mut columnar_rows = 0usize;
        manager.for_each_entity(|e| {
            if let crate::storage::EntityData::Row(row) = &e.data {
                if row.named.is_none() && row.schema.is_some() {
                    columnar_rows += 1;
                }
            }
            true
        });
        assert_eq!(columnar_rows, 20);

        for id in 1..=10i64 {
            exec(
                &rt,
                &format!(
                    "UPDATE accounts SET balance = {} WHERE id = {id}",
                    id * 1000
                ),
            );
        }
        let (shape, binds) = crate::storage::query::planner::cache_key::normalize_and_extract(
            "UPDATE accounts SET balance = 7000 WHERE id = 7",
        );
        assert_eq!(binds.len(), 2);
        assert_eq!(
            rt.inner
                .query_cache
                .read()
                .peek(&shape)
                .expect("cached")
                .parameter_count,
            2
        );
        let check = exec(&rt, "SELECT balance FROM accounts WHERE id = 7");
        assert_eq!(
            (
                check.result.records.len(),
                check.result.records[0].get("balance")
            ),
            (1, Some(&Value::BigInt(7000)))
        );
    }
}
