//! Aggregate query executor.
//!
//! Handles SQL aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `STDDEV`,
//! `VARIANCE`, `MEDIAN`, `PERCENTILE`, `GROUP_CONCAT`, `STRING_AGG`, `FIRST`, `LAST`,
//! `ARRAY_AGG`, `COUNT_DISTINCT`, `SUM_DISTINCT`) plus `GROUP BY` (including
//! `TIME_BUCKET` grouping for time-series rollups).
//!
//! Split out of `query_exec.rs` to keep the main executor file focused
//! on per-row scan paths. The entry point is
//! [`execute_aggregate_query`] which is dispatched to from
//! `execute_runtime_table_query` when any projection is an aggregate
//! function.

#[path = "table_scan.rs"]
pub(crate) mod table_scan;

use reddb_engine::query::parameters::visit_expr;
use reddb_engine::query::planning::aggregation::{
    prepare_aggregate_runtime_plan, validate_aggregate_projection_shape_with_host,
    AggregateGroupBinding, AggregateShapeHost,
};
use reddb_engine::query::runtime::aggregate_results::{
    finish_aggregate_results_with_host, AggregateGroupRef, AggregateResultContext, AggregateResults,
};
use reddb_engine::query::runtime::aggregation::{
    add_exact_sum_float, add_exact_sum_int, add_exact_sum_value, aggregate_argument_key,
    aggregate_output_name, array_agg_order_keys, build_aggregate_group_key, exact_sum_to_value,
    merge_exact_sum, AggregateGroupKey, AggregateHost, CompiledAggPlan, GroupKeyPart, ProjSlot,
    SlottedAggState,
};
pub(crate) use reddb_engine::query::runtime::aggregation::{
    base_function_name, has_aggregate_projections, is_aggregate_function,
};
use reddb_engine::query::runtime::field_resolution::{
    parse_runtime_document_path, resolve_runtime_document_path_from_value,
};
use reddb_engine::query::runtime::text::RegexCache;

use super::filter_compiled::{classify_field, classify_field_with_schema, EntityColumnResolver};
use crate::api::{RedDBError, RedDBResult};
use crate::runtime::join_filter::{
    eval_projection_value_with_db, evaluate_aggregate_filter_with_db,
    evaluate_runtime_filter_result_with_db, evaluate_runtime_filter_with_db,
    evaluate_runtime_filter_with_exists, field_ref_name, projection_name, resolve_runtime_field,
    sort_records_by_order_by_with_db, try_eval_projection_value_with_db, try_secret_runtime_input,
    ExistsEvaluator,
};
use crate::runtime::record_search::runtime_table_record_from_entity_ref_with_schema;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::RedDB;
use reddb_rql::ast::{Expr, FieldRef, Filter, OrderByClause, Projection};
use reddb_rql::sql_lowering::{
    aggregate_filter_projection, effective_table_filter, effective_table_group_by_exprs,
    effective_table_having_filter, effective_table_projections,
    expr_to_projection as lower_expr_to_projection,
};
use reddb_types::Value;

use super::TableQuery;
use crate::runtime::index_store::IndexStore;

struct NativeAggregateShapeHost;
impl AggregateShapeHost for NativeAggregateShapeHost {
    type Error = RedDBError;
    fn validate_projection(&self, projection: &Projection) -> RedDBResult<()> {
        validate_h3_projection_resolutions(projection)
    }
    fn validate_group_expression(&self, expression: &Expr) -> RedDBResult<()> {
        validate_h3_expr_resolutions(expression)
    }
    fn query_error(&self, message: String) -> RedDBError {
        RedDBError::Query(message)
    }
}

pub(super) struct NativeAggregateHost;
impl AggregateHost for NativeAggregateHost {
    fn compare_values(&self, left: &Value, right: &Value) -> Option<std::cmp::Ordering> {
        crate::runtime::join_filter::runtime_sort_cmp(left, right)
    }
    fn evaluate_static_projection(&self, projection: &Projection) -> Option<Value> {
        eval_projection_value_with_db(None, projection, &UnifiedRecord::new())
    }
}
struct NativeAggregateResultHost<'a> {
    db: &'a RedDB,
    exists: Option<&'a ExistsEvaluator<'a>>,
    materialization_limit: std::cell::OnceCell<usize>,
}

impl<'a> NativeAggregateResultHost<'a> {
    fn new(db: &'a RedDB, exists: Option<&'a ExistsEvaluator<'a>>) -> Self {
        Self {
            db,
            exists,
            materialization_limit: std::cell::OnceCell::new(),
        }
    }
}
impl AggregateHost for NativeAggregateResultHost<'_> {
    fn compare_values(&self, left: &Value, right: &Value) -> Option<std::cmp::Ordering> {
        NativeAggregateHost.compare_values(left, right)
    }
    fn evaluate_static_projection(&self, projection: &Projection) -> Option<Value> {
        NativeAggregateHost.evaluate_static_projection(projection)
    }
}
impl reddb_engine::query::runtime::aggregate_results::AggregateResultHost
    for NativeAggregateResultHost<'_>
{
    type Error = RedDBError;
    fn guard_materialization(&self, groups: usize) -> RedDBResult<()> {
        use crate::runtime::materialization_limit;
        let limit = match self.materialization_limit.get() {
            Some(&limit) => limit,
            None => {
                let limit = materialization_limit::max_materialized_rows(self.db)?;
                self.materialization_limit
                    .set(limit)
                    .expect("first materialization check");
                limit
            }
        };
        materialization_limit::check("aggregation", groups, limit)
    }
    fn having_matches(&self, filter: &Filter, record: &UnifiedRecord) -> bool {
        evaluate_runtime_filter_with_db(Some(self.db), record, filter, None, None)
    }
    fn try_having_matches(&self, filter: &Filter, record: &UnifiedRecord) -> RedDBResult<bool> {
        evaluate_runtime_filter_with_exists(Some(self.db), record, filter, None, None, self.exists)
    }
    fn sort_records(&self, records: &mut Vec<UnifiedRecord>, clauses: &[OrderByClause]) {
        sort_records_by_order_by_with_db(Some(self.db), records, clauses, None, None)
    }
    fn try_sort_records(
        &self,
        records: &mut Vec<UnifiedRecord>,
        clauses: &[OrderByClause],
    ) -> RedDBResult<()> {
        crate::runtime::join_filter::try_sort_records_by_order_by_with_db(
            Some(self.db),
            records,
            clauses,
            None,
            None,
        )
    }
    fn evaluate_result_expression(
        &self,
        expr: &Expr,
        record: &UnifiedRecord,
    ) -> RedDBResult<Value> {
        let projection = lower_expr_to_projection(expr)
            .ok_or_else(|| RedDBError::Query("unsupported computed aggregate expression".into()))?;
        Ok(
            try_eval_projection_value_with_db(Some(self.db), &projection, record)?
                .unwrap_or(Value::Null),
        )
    }
    fn secret_query_output(&self, value: Value) -> RedDBResult<Value> {
        crate::runtime::execution_context::secret_query_output(value)
    }
    fn aggregate_error(&self, message: String) -> Option<RedDBError> {
        Some(RedDBError::Query(message))
    }
}

enum IndexedAggregateInput {
    Candidates(crate::storage::unified::hash_index::HashCandidates),
    Count(u64),
}

/// The rows an index names for an aggregate's filter, and what proves after
/// the read that no change of the table ran beside it.
struct IndexedAggregateRows<'a> {
    index_store: &'a IndexStore,
    input: IndexedAggregateInput,
    generation: u64,
    /// Rows of a result built from a row of each group: a group none of whose
    /// rows passes the complete filter leaves fewer, and the walk answers.
    groups_rows: Option<usize>,
}

/// The column of `SELECT c FROM t WHERE … GROUP BY c [ORDER BY c]
/// [LIMIT n [OFFSET m]]`, with that limit and offset: any row of a group
/// answers for it, so a walk of the index's groups answers the statement.
fn distinct_group_column(query: &TableQuery) -> Option<(&str, Option<usize>, usize)> {
    if query.distinct
        || query.having.is_some()
        || query.having_expr.is_some()
        || query.limit_param.is_some()
        || query.offset_param.is_some()
    {
        return None;
    }
    // `deep.org` is a field inside an object, not the column `org`.
    let own = |table: &str| {
        table.is_empty() || table == query.table || query.alias.as_deref() == Some(table)
    };
    let column = match (query.group_by_exprs.as_slice(), query.group_by.as_slice()) {
        (
            [Expr::Column {
                field: FieldRef::TableColumn { table, column },
                ..
            }],
            _,
        ) if own(table) => column.as_str(),
        ([], [column]) => column.as_str(),
        _ => return None,
    };
    let names = |field: &FieldRef| matches!(field, FieldRef::TableColumn { table, column: candidate } if own(table) && candidate == column);
    let projects_only_the_group =
        effective_table_projections(query)
            .iter()
            .all(|projection| match projection {
                Projection::Column(candidate) | Projection::Alias(candidate, _) => {
                    candidate == column
                }
                Projection::Field(field, _) => names(field),
                _ => false,
            });
    if !projects_only_the_group {
        return None;
    }
    // The walk yields the groups in ascending order: a limit keeps the first.
    let ordered = match query.order_by.as_slice() {
        [] => false,
        [clause]
            if clause.ascending
                && names(&clause.field)
                && clause.expr.as_ref().is_none_or(
                    |expression| matches!(expression, Expr::Column { field, .. } if names(field)),
                ) =>
        {
            true
        }
        _ => return None,
    };
    if query.limit.is_some() && !ordered {
        return None;
    }
    let limit = query
        .limit
        .map(|limit| usize::try_from(limit).unwrap_or(usize::MAX));
    let offset = usize::try_from(query.offset.unwrap_or(0)).unwrap_or(usize::MAX);
    Some((column, limit, offset))
}

/// A filter an indexed read may evaluate twice: once over the candidates and,
/// when a writer raced that read, again over the collection.
fn aggregate_filter_can_repeat(filter: &Filter) -> bool {
    match filter {
        Filter::Compare { .. }
        | Filter::In { .. }
        | Filter::Between { .. }
        | Filter::IsNull(_)
        | Filter::IsNotNull(_) => true,
        Filter::CompareExpr { lhs, op, rhs } => {
            super::filter_compiled::GeoTest::recognize(lhs, *op, rhs).is_some()
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            aggregate_filter_can_repeat(left) && aggregate_filter_can_repeat(right)
        }
        Filter::Not(inner) => aggregate_filter_can_repeat(inner),
        _ => false,
    }
}

fn count_equality<'a>(
    db: &RedDB,
    query: &TableQuery,
    filter: &'a Filter,
    index_store: &IndexStore,
    snapshot: Option<&crate::runtime::impl_core::SnapshotContext>,
) -> Option<(crate::RedDBRuntime, &'a str, &'a Value)> {
    use super::filter_compiled::{classify_field, EntityFieldKind};

    let Filter::Compare {
        field: field @ FieldRef::TableColumn { column, .. },
        op: reddb_rql::ast::CompareOp::Eq,
        value: value @ (Value::Integer(_) | Value::Text(_)),
    } = filter
    else {
        return None;
    };
    if !is_scalar_count_query(query)
        || !matches!(
            classify_field(
                field,
                &query.table,
                query.alias.as_deref().unwrap_or(&query.table)
            ),
            EntityFieldKind::RowField(_)
        )
        || !query.grouping_sets.is_empty()
        || effective_table_having_filter(query).is_some()
        || !query.order_by.is_empty()
        || query.distinct
        || !query.distinct_on.is_empty()
    {
        return None;
    }
    let contract = db.collection_contract(&query.table)?;
    if contract.declared_model != crate::catalog::CollectionModel::TABLE
        || contract
            .declared_columns
            .iter()
            .any(|c| c.data_type.eq_ignore_ascii_case("secret"))
    {
        return None;
    }
    let declared = contract
        .declared_columns
        .iter()
        .find(|c| c.name == *column)?;
    if declared.primary_key
        || declared.unique
        || !declared_col_matches_bound_family(&declared.data_type, value)
    {
        return None;
    }
    let rt = db.runtime.get()?.upgrade()?;
    if rt.current_xid().is_some()
        || rt.tenant_column(&query.table).is_some()
        || !covering_btree_query_allowed(db, &rt, snapshot, query, index_store)
    {
        return None;
    }
    Some((rt, column, value))
}

/// The candidates of an aggregate whose filter an index bounds to a small
/// part of the table, under the guard a DML target read uses. `None` leaves
/// the aggregate to walk the collection, as it always did.
fn indexed_aggregate_rows<'a>(
    db: &RedDB,
    query: &TableQuery,
    index_store: &'a IndexStore,
) -> RedDBResult<Option<IndexedAggregateRows<'a>>> {
    use reddb_rql::ast::TableSource;

    let table = query.table.as_str();
    let Some(filter) = super::bound_table_filter(db, query) else {
        return Ok(None);
    };
    // The rows are tested with the complete filter, the caller's name included.
    let session = super::before_session_tests(&filter);
    let tests_session = session.is_some();
    let filter = session.unwrap_or(filter);
    let Some(manager) = db.store().get_collection(table) else {
        return Ok(None);
    };
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    if !matches!(query.source, None | Some(TableSource::Name(_)))
        || query.as_of.is_some()
        || query.expand.is_some()
        || query.sessionize.is_some()
        || !aggregate_filter_can_repeat(&filter)
        || crate::runtime::function_budget::stored_function_active()
        || snapshot
            .as_ref()
            .is_some_and(|ctx| ctx.index_is_behind(table))
        || !super::runtime_indexes_queryable(table, index_store)
        || index_store.indexed_mutation_active_for(table)
        || !index_store.await_insert_publications(table, snapshot.as_ref().map(|ctx| &ctx.snapshot))
        || snapshot
            .as_ref()
            .is_some_and(|ctx| ctx.writer_began_after(table))
    {
        return Ok(None);
    }
    let generation = index_store.indexed_mutation_generation_for(table);
    if !tests_session {
        if let (Some(ctx), Some((rt, column, value))) = (
            snapshot.as_ref(),
            count_equality(db, query, &filter, index_store, snapshot.as_ref()),
        ) {
            use crate::runtime::paged_btree_index::CoveringCount;
            let input = match index_store
                .covering_btree_eq_count(&rt, &manager, table, column, value, ctx)?
            {
                CoveringCount::Candidates => None,
                CoveringCount::Scan => return Ok(None),
                CoveringCount::Count(count) => Some(IndexedAggregateInput::Count(count)),
                CoveringCount::Sparse(ids) => Some(IndexedAggregateInput::Candidates(ids)),
            };
            if let Some(input) = input {
                return Ok(Some(IndexedAggregateRows {
                    index_store,
                    input,
                    generation,
                    groups_rows: None,
                }));
            }
        }
    }
    // The walk keeps a few rows of each group, which may be other callers' rows.
    let distinct = (!tests_session).then(|| distinct_group_column(query));
    if let Some((column, limit, offset)) = distinct.flatten() {
        let groups_max = limit.map_or(usize::MAX, |limit| limit.saturating_add(offset));
        if let Some(walk) =
            index_store.paged_btree_distinct_groups(table, &filter, column, groups_max)?
        {
            // Fewer groups than wanted only when the range holds no more.
            if walk.groups == groups_max || walk.exhausted {
                return Ok(Some(IndexedAggregateRows {
                    index_store,
                    input: IndexedAggregateInput::Candidates(walk.ids),
                    generation,
                    groups_rows: Some(
                        walk.groups
                            .saturating_sub(offset)
                            .min(limit.unwrap_or(usize::MAX)),
                    ),
                }));
            }
        }
    }
    let ids = match index_store.paged_btree_lookup(table, &filter)? {
        Some(ids) => Some(ids),
        None => match super::helpers::try_hash_eq_lookup(&filter, table, index_store)? {
            // No row under the key answers the filter only when the literal
            // has the column's declared type.
            Some(ids)
                if ids.is_empty()
                    && !super::helpers::hash_miss_answers_filter(db, table, &filter) =>
            {
                None
            }
            Some(ids) => Some(ids),
            None => super::try_sorted_index_lookup(&filter, table, index_store, None)?,
        },
    };
    // A candidate is read on its own, which costs many times what the same
    // row costs a walk of the collection: past a small part of the table the
    // walk is the cheaper read.
    Ok(ids
        .filter(|ids| {
            ids.len()
                <= (manager.count() / INDEXED_AGGREGATE_SELECTIVITY).max(INDEXED_AGGREGATE_ROWS_MIN)
        })
        .or_else(|| geo_index_rows(db, query, &filter, manager.count()))
        .map(|ids| IndexedAggregateRows {
            index_store,
            input: IndexedAggregateInput::Candidates(ids),
            generation,
            groups_rows: None,
        }))
}

/// The rows that an H3 index names for the points of `filter`, in ascending
/// order, unless they are too many for reads of single rows.
fn geo_index_rows(
    db: &RedDB,
    query: &TableQuery,
    filter: &Filter,
    count: usize,
) -> Option<crate::storage::unified::hash_index::HashCandidates> {
    use crate::storage::geo_envelope::{geo_envelope_enabled, record_h3_reuse};

    if !geo_envelope_enabled() {
        return None;
    }
    let runtime = db.runtime.get()?.upgrade()?;
    let alias = query.alias.as_deref().unwrap_or(&query.table);
    let ids = runtime.existing_h3_filter_candidate_ids(&query.table, alias, filter)?;
    // A walk tests each point, so an index pays for more rows than it does
    // for a plain comparison.
    if ids.len() > (count / GEO_AGGREGATE_SELECTIVITY).max(INDEXED_AGGREGATE_ROWS_MIN) {
        return None;
    }
    record_h3_reuse(0);
    Some(ids.into())
}

#[cfg(test)]
thread_local! {
    /// Aggregates this thread answered from the rows an index named.
    pub(crate) static INDEXED_AGGREGATES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// An aggregate reads through an index at most one row in this many of the
/// table, and never fewer than [`INDEXED_AGGREGATE_ROWS_MIN`]: the bound a
/// range read through a paged index has.
const INDEXED_AGGREGATE_SELECTIVITY: usize =
    crate::runtime::paged_btree_index::COUNT_CANDIDATE_SELECTIVITY;
const INDEXED_AGGREGATE_ROWS_MIN: usize = 64;
/// The same for the rows an H3 index names.
const GEO_AGGREGATE_SELECTIVITY: usize = 4;

/// Execute a query with aggregate functions (COUNT, AVG, SUM, MIN, MAX, GROUP BY).
///
/// A filter that an index bounds is answered from the rows the index names,
/// each one still checked against the complete filter. When a change of the
/// table ran beside that read, what it gathered is dropped and the collection
/// is walked instead.
pub(super) fn execute_aggregate_query(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&IndexStore>,
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<UnifiedResult> {
    // Rows of a query in `FROM` or `WITH` belong to no collection.
    use reddb_rql::ast::TableSource;
    if matches!(
        query.source,
        Some(TableSource::Subquery(_) | TableSource::Values { .. })
    ) {
        let records = super::enhanced_select::relational_inputs(db, query, index_store)?;
        return aggregate_materialized_records(db, query, &records, exists);
    }
    let filter_touches_masked =
        super::bound_table_filter(db, query)
            .as_ref()
            .is_some_and(|filter| {
                crate::runtime::masking::filter_references_masked_column(
                    &query.table,
                    query.alias.as_deref(),
                    filter,
                )
            });
    if !filter_touches_masked {
        if let Some(index_store) = index_store {
            if let Some(result) =
                try_execute_btree_subtree_range_agg(db, query, index_store, exists)?
            {
                return Ok(result);
            }
            if let Some(result) =
                try_execute_btree_subtree_grouped_agg(db, query, index_store, exists)?
            {
                return Ok(result);
            }
            if let Some(indexed) = indexed_aggregate_rows(db, query, index_store)? {
                let groups_rows = indexed.groups_rows;
                if let Some(result) = aggregate_rows(db, query, Some(indexed), exists, None)?
                    .filter(|result| groups_rows.is_none_or(|rows| rows == result.records.len()))
                {
                    #[cfg(test)]
                    INDEXED_AGGREGATES.with(|answered| answered.set(answered.get() + 1));
                    return Ok(result);
                }
            }
        }
    }
    aggregate_collection(db, query, exists, None)
}

pub(super) fn aggregate_collection(
    db: &RedDB,
    query: &TableQuery,
    exists: Option<&ExistsEvaluator<'_>>,
    group_limit: Option<(&'static str, usize)>,
) -> RedDBResult<UnifiedResult> {
    aggregate_rows(db, query, None, exists, group_limit)?.ok_or_else(|| {
        RedDBError::Internal("an aggregate over the collection has no result".to_string())
    })
}

pub(super) fn aggregate_materialized_records(
    db: &RedDB,
    query: &TableQuery,
    records: &[UnifiedRecord],
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<UnifiedResult> {
    use reddb_engine::query::runtime::aggregate_results::{
        finish_aggregate_results_with_host, AggregateGroupRef, AggregateResultContext,
    };

    validate_aggregate_projection_shape_with_host(&NativeAggregateShapeHost, query)?;
    let runtime_plan = prepare_aggregate_runtime_plan(query)
        .map_err(|message| RedDBError::Query(message.into()))?;
    let projections = effective_table_projections(query);
    let slots = CompiledAggPlan::compile(&runtime_plan.aggregate_projections)
        .ok_or_else(|| RedDBError::Query("aggregate projection exceeds nesting limit".into()))?;
    let mut groups = std::collections::HashMap::new();
    let table = Some(query.table.as_str());
    let alias = query.alias.as_deref().or(table);
    let group_limit = crate::runtime::materialization_limit::max_materialized_rows(db)?;
    let mut sensitivity_source = UnifiedRecord::new();
    let regex_cache = RegexCache::default();
    for record in records {
        crate::runtime::function_budget::charge(1)?;
        for (name, value) in record.iter_fields() {
            if matches!(value, Value::Secret(_)) && sensitivity_source.get(name).is_none() {
                sensitivity_source.set(name, Value::Secret(Vec::new()));
            }
        }
        let mut values = Vec::with_capacity(runtime_plan.group_bindings.len());
        for binding in &runtime_plan.group_bindings {
            let value = match &binding.expression {
                Expr::Column { field, .. } => resolve_runtime_field(record, field, table, alias)
                    .map(try_secret_runtime_input)
                    .transpose()?
                    .flatten(),
                _ => resolve_group_by_value(db, binding, record)?,
            };
            values.push(value.unwrap_or(Value::Null));
        }
        let key = build_aggregate_group_key(&values);
        let limit_reached = groups.len() >= group_limit;
        let group = match groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                if limit_reached {
                    crate::runtime::materialization_limit::guard(
                        db,
                        "aggregation",
                        group_limit.saturating_add(1),
                    )?;
                }
                entry.insert(AggregateGroup {
                    group_values: values,
                    state: SlottedAggState::new(&slots),
                })
            }
        };
        group.state.count += 1;
        for (projection, slot) in runtime_plan
            .aggregate_projections
            .iter()
            .zip(&slots.proj_slots)
        {
            let Projection::Function(func, arguments) = projection else {
                continue;
            };
            if matches!(slot, ProjSlot::CountStar | ProjSlot::Shared) {
                continue;
            }
            let (arguments, predicate) = aggregate_filter_projection(arguments)
                .map_or((arguments.as_slice(), None), |(args, filter)| {
                    (args, Some(filter))
                });
            if let Some(predicate) = predicate {
                if !evaluate_aggregate_filter_with_db(
                    db,
                    record,
                    predicate,
                    query.table.as_str(),
                    alias.unwrap_or_default(),
                    &regex_cache,
                )? {
                    continue;
                }
                if matches!(arguments.first(), Some(Projection::All)) {
                    group
                        .state
                        .accumulate(&NativeAggregateHost, slot, Value::Boolean(true));
                    continue;
                }
            }
            let value = match arguments
                .first()
                .and_then(reddb_rql::sql_lowering::projection_to_expr)
            {
                Some((expression, _)) => {
                    crate::runtime::expr_eval::try_evaluate_runtime_expr_with_db(
                        Some(db),
                        &expression,
                        record,
                        table,
                        alias,
                    )?
                }
                None => resolve_aggregate_argument_value(db, arguments.first(), record)?,
            };
            let value = value.map(try_secret_runtime_input).transpose()?.flatten();
            let order = array_agg_order_keys(base_function_name(func), arguments);
            if let Some(value) = with_array_agg_order(db, record, value, order)? {
                group.state.accumulate(&NativeAggregateHost, slot, value);
            }
        }
    }
    finish_aggregate_results_with_host(
        &NativeAggregateResultHost::new(db, exists),
        AggregateResultContext {
            query,
            visible_projections: &projections,
            runtime_plan: &runtime_plan,
            slots: &slots,
            sensitivity_source: Some(&sensitivity_source),
        },
        groups.values().map(|group| AggregateGroupRef {
            group_values: &group.group_values,
            state: &group.state,
        }),
    )
}

/// `None` only for `indexed` rows that a change of the table raced.
fn aggregate_rows(
    db: &RedDB,
    query: &TableQuery,
    indexed: Option<IndexedAggregateRows<'_>>,
    exists: Option<&ExistsEvaluator<'_>>,
    group_limit: Option<(&'static str, usize)>,
) -> RedDBResult<Option<UnifiedResult>> {
    validate_aggregate_projection_shape_with_host(&NativeAggregateShapeHost, query)?;
    let mut sensitivity_source = UnifiedRecord::new();
    let contract = db.collection_contract(&query.table);
    let declared_table = contract
        .as_ref()
        .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::TABLE);
    let declared_schema = contract
        .as_ref()
        .is_some_and(|contract| !contract.declared_columns.is_empty());
    let columnar = declared_table
        && contract.as_ref().is_some_and(|contract| {
            contract.append_only
                && contract
                    .analytical_storage
                    .as_ref()
                    .is_some_and(|cfg| cfg.columnar)
        });
    if let Some(contract) = contract {
        for column in &contract.declared_columns {
            if column.data_type.eq_ignore_ascii_case("secret") {
                sensitivity_source.set(&column.name, Value::Secret(Vec::new()));
            }
        }
    }
    let projections = effective_table_projections(query);
    let uses_secrets = |sensitivity_source: &UnifiedRecord| {
        effective_table_filter(query)
            .as_ref()
            .is_some_and(|filter| {
                crate::runtime::join_filter::filter_uses_secret(
                    filter,
                    sensitivity_source,
                    Some(&query.table),
                    query.alias.as_deref(),
                )
            })
            || effective_table_having_filter(query)
                .as_ref()
                .is_some_and(|filter| {
                    crate::runtime::join_filter::filter_uses_secret(
                        filter,
                        sensitivity_source,
                        Some(&query.table),
                        query.alias.as_deref(),
                    )
                })
            || projections.iter().any(|projection| {
                crate::runtime::join_filter::projection_uses_secret(
                    projection,
                    sensitivity_source,
                    Some(&query.table),
                    query.alias.as_deref(),
                )
            })
            || effective_table_group_by_exprs(query)
                .iter()
                .any(|expression| {
                    crate::runtime::join_filter::expression_uses_secret(
                        expression,
                        sensitivity_source,
                        Some(&query.table),
                        query.alias.as_deref(),
                    )
                })
            || query.order_by.iter().any(|order| {
                order.expr.as_ref().is_some_and(|expression| {
                    crate::runtime::join_filter::expression_uses_secret(
                        expression,
                        sensitivity_source,
                        Some(&query.table),
                        query.alias.as_deref(),
                    )
                }) || crate::runtime::join_filter::resolve_runtime_field(
                    sensitivity_source,
                    &order.field,
                    Some(&query.table),
                    query.alias.as_deref(),
                )
                .is_some_and(|value| matches!(value, Value::Secret(_)))
            })
    };

    let mut sensitive_query = uses_secrets(&sensitivity_source);
    let table_masked = crate::runtime::masking::active_table_has_masking(&query.table);

    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let runtime_plan = prepare_aggregate_runtime_plan(query)
        .map_err(|message| RedDBError::Query(message.into()))?;
    let all_aggregate_projections = &runtime_plan.aggregate_projections;
    let effective_group_by = &runtime_plan.group_bindings;
    // Both fast readers below go by the name after the dot: they would take a
    // top-level `org` for `deep.org`.
    let nested_fields = nested_fields(
        db,
        table_name,
        table_alias,
        effective_group_by,
        all_aggregate_projections,
    );

    // Fast path — SELECT <col>, COUNT/SUM/AVG(...) FROM t GROUP BY <col>
    // parallelised across segments via rayon + Maor Kern L1/L2 cache-resident
    // radix partitioning for high-cardinality groupings. Runs before the
    // single-threaded pushdown planner so eligible unfiltered GROUP BY queries
    // take full advantage of multi-core radix partitioning.
    if group_limit.is_none()
        && declared_schema
        && !sensitive_query
        && !table_masked
        && indexed.is_none()
        && nested_fields.is_empty()
        && !crate::runtime::function_budget::stored_function_active()
    {
        if let Some(result) = try_execute_parallel_single_col_numeric_aggs(db, query)? {
            return Ok(Some(result));
        }
    }

    // Untyped collections discover sensitive fields while scanning. Their
    // aggregate values must stay on this path, which tracks those fields.
    // ── Push-down GROUP BY planner — issue #161 ───────────────────────
    // The new `AggregateQueryPlanner` deep module accumulates per-group
    // state directly in the scan loop, materialising one row per group
    // instead of one per scanned input. Eligible: single-column GROUP
    // BY by simple column ref, aggregates limited to COUNT(*) /
    // COUNT(col) / SUM / AVG / MIN / MAX over simple column refs.
    // Unsupported shapes return None and fall through to the legacy
    // path below — this is a strict subset, so behaviour is identical
    // for queries it accepts.
    if group_limit.is_none()
        && declared_schema
        && !sensitive_query
        && !table_masked
        && indexed.is_none()
        && nested_fields.is_empty()
    {
        if let Some(result) =
            super::aggregate_pushdown_dispatch::try_execute_pushdown_aggregate(db, query)?
        {
            return Ok(Some(result));
        }
    }

    let effective_projections = effective_table_projections(query);
    let effective_filter = super::bound_table_filter(db, query);

    let store = db.store();
    let manager = store
        .get_collection(query.table.as_str())
        .ok_or_else(|| RedDBError::NotFound(query.table.clone()))?;

    let has_group_by = !effective_group_by.is_empty();

    // Compile the filter ONCE before the for_each_entity loop. The
    // compiled form pre-classifies every FieldRef into an
    // EntityFieldKind, so the per-row evaluator skips the ~6
    // system-field string compares + entity-kind cascade that
    // evaluate_entity_filter performs on every call.
    //
    // See `runtime/query_exec/filter_compiled.rs` for the algorithm
    // and `runtime/query_exec/table.rs` for the canonical scan-path
    // wire-up.
    let inferred_schema = declared_table.then(|| manager.column_schema()).flatten();
    let compiled_filter = effective_filter.as_ref().map(|filter| {
        use super::filter_compiled::CompiledEntityFilter;
        if let Some(ref schema) = inferred_schema {
            CompiledEntityFilter::compile_with_schema(filter, table_name, table_alias, schema)
        } else {
            CompiledEntityFilter::compile(filter, table_name, table_alias)
        }
    });

    // ── GROUP BY fast path ───────────────────────────────────────────────
    // Pre-classify each GROUP BY expression once. When all expressions are
    // simple `Expr::Column` references (the common case), we can extract
    // values directly from the entity without materialising a full
    // `UnifiedRecord` — skipping the `entity.clone()` + field-map rebuild
    // that `runtime_table_record_from_entity` performs per row.
    //
    // TIME_BUCKET and non-column expressions fall back to record
    // materialisation (signalled by `None` in the parallel vec).
    let group_by_kinds: Vec<Option<EntityColumnResolver>> = if has_group_by {
        effective_group_by
            .iter()
            .map(|expr| {
                // TIME_BUCKET grouping requires a record (timestamp arithmetic).
                if parse_time_bucket_group_expr(expr.key.as_deref().unwrap_or_default()).is_some() {
                    return None;
                }
                match &expr.expression {
                    Expr::Column { field, .. } => {
                        let kind = match inferred_schema.as_deref() {
                            Some(schema) => {
                                classify_field_with_schema(field, table_name, table_alias, schema)
                            }
                            None => classify_field(field, table_name, table_alias),
                        };
                        if matches!(
                            kind,
                            super::filter_compiled::EntityFieldKind::DocumentPath(_)
                                | super::filter_compiled::EntityFieldKind::Unknown
                        ) {
                            None
                        } else {
                            Some(EntityColumnResolver { kinds: vec![kind] })
                        }
                    }
                    _ => None,
                }
            })
            .collect()
    } else {
        Vec::new()
    };
    // True iff every GROUP BY field can be read directly from the entity.
    let group_by_all_fast = has_group_by && group_by_kinds.iter().all(|k| k.is_some());

    // ── Aggregate argument fast path ─────────────────────────────────────
    // For projections like SUM(amount), COUNT(id), MIN(price) the argument
    // is a single simple column reference. Pre-classify once so the hot
    // loop can read the value from the entity without a record lookup.
    let agg_arg_kinds: Vec<Option<super::filter_compiled::EntityFieldKind>> =
        all_aggregate_projections
            .iter()
            .map(|proj| {
                let Projection::Function(_, args) = proj else {
                    return None;
                };
                match args.first() {
                    Some(Projection::Field(field, _)) => {
                        let kind = match inferred_schema.as_deref() {
                            Some(schema) => {
                                classify_field_with_schema(field, table_name, table_alias, schema)
                            }
                            None => classify_field(field, table_name, table_alias),
                        };
                        if matches!(
                            kind,
                            super::filter_compiled::EntityFieldKind::DocumentPath(_)
                                | super::filter_compiled::EntityFieldKind::Unknown
                        ) {
                            None
                        } else {
                            Some(kind)
                        }
                    }
                    Some(Projection::Column(col)) if !col.starts_with("LIT:") && col != "*" => {
                        let field = FieldRef::TableColumn {
                            table: String::new(),
                            column: col.clone(),
                        };
                        let kind = match inferred_schema.as_deref() {
                            Some(schema) => {
                                classify_field_with_schema(&field, table_name, table_alias, schema)
                            }
                            None => classify_field(&field, table_name, table_alias),
                        };
                        if matches!(
                            kind,
                            super::filter_compiled::EntityFieldKind::DocumentPath(_)
                                | super::filter_compiled::EntityFieldKind::Unknown
                        ) {
                            None
                        } else {
                            Some(kind)
                        }
                    }
                    _ => None,
                }
            })
            .collect();

    // ── Compile the aggregation plan ─────────────────────────────────────────
    // Assigns a slot index to every projection in `all_aggregate_projections`
    // so the hot loop can use O(1) array writes instead of HashMap lookups.
    let agg_plan = CompiledAggPlan::compile(all_aggregate_projections)
        .ok_or_else(|| RedDBError::Query("aggregate projection exceeds nesting limit".into()))?;
    let aggregate_filters: Vec<_> = all_aggregate_projections
        .iter()
        .map(|projection| match projection {
            Projection::Function(_, args) => {
                aggregate_filter_projection(args).map(|(_, predicate)| predicate)
            }
            _ => None,
        })
        .collect();
    let regex_cache = RegexCache::default();

    // COUNT(*) needs visibility, not row payloads. Keep filters (including
    // injected tenant/RLS predicates), expressions, SSI and CALL work budgets
    // on the full scan path. Reuse the ordinary result assembly for aliases,
    // empty input, materialization admission and OFFSET/LIMIT semantics.
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let scalar_count = !has_group_by
        && !effective_projections.is_empty()
        && effective_projections
            .iter()
            .chain(&runtime_plan.hidden_aggregates)
            .all(|projection| {
                matches!(projection, Projection::Function(name, args)
                if base_function_name(name) == "COUNT" && projection_is_count_star(args))
            });
    // An empty scan admits zero groups; the result builder emits its scalar zero row.
    let finish_scalar = |state: Option<&SlottedAggState>,
                         sensitivity_source: Option<&UnifiedRecord>| {
        finish_aggregate_results_with_host(
            &NativeAggregateResultHost::new(db, exists),
            AggregateResultContext {
                query,
                visible_projections: &effective_projections,
                runtime_plan: &runtime_plan,
                slots: &agg_plan,
                sensitivity_source,
            },
            state
                .map(|state| AggregateGroupRef {
                    group_values: &[],
                    state,
                })
                .into_iter(),
        )
        .map(Some)
    };
    let finish_count = |count: Option<u64>, sensitivity_source: Option<&UnifiedRecord>| {
        let mut state = SlottedAggState::new(&agg_plan);
        state.count = count.unwrap_or(0);
        finish_scalar(count.map(|_| &state), sensitivity_source)
    };

    let count_projection_has_no_expiry = !db.collection_has_timed_visibility(table_name);
    if count_projection_has_no_expiry
        && effective_filter.is_none()
        && scalar_count
        && effective_table_having_filter(query).is_none()
        && query.order_by.is_empty()
        && query.expand.is_none()
        && !crate::runtime::function_budget::stored_function_active()
    {
        crate::runtime::query_budget::charge(0)?;
        if declared_table && !sensitive_query && indexed.is_none() {
            if let Some(scan) = db
                .store()
                .try_resident_row_count(table_name, snapshot.as_ref())
            {
                crate::runtime::query_budget::charge(0)?;
                reddb_engine::storage::scan_metrics::record_count(scan);
                return finish_count((scan.matched != 0).then_some(scan.matched), None);
            }
        }
        if let Some(count) = db
            .store()
            .try_count_from_index(table_name, snapshot.as_ref())?
        {
            crate::runtime::query_budget::charge(0)?;
            return finish_count(Some(count), None);
        }
    }

    if !has_group_by
        && !sensitive_query
        && !table_masked
        && count_projection_has_no_expiry
        && runtime_plan.hidden_aggregates.is_empty()
        && effective_table_having_filter(query).is_none()
        && query.order_by.is_empty()
        && query.expand.is_none()
        && !crate::runtime::function_budget::stored_function_active()
        && crate::storage::timeseries::adaptive_regions::current_config(db).mode
            != crate::storage::timeseries::adaptive_regions::AdaptiveRegionMode::Off
    {
        if let Some(state) = adaptive_moving_window_state(
            db,
            query,
            effective_filter.as_ref(),
            &effective_projections,
            &agg_plan,
        )? {
            return finish_scalar((state.count != 0).then_some(&state), None);
        }
    }

    if (columnar || (declared_table && declared_schema))
        && !has_group_by
        && !sensitive_query
        && !table_masked
        && indexed.is_none()
        && count_projection_has_no_expiry
        && runtime_plan.hidden_aggregates.is_empty()
        && effective_table_having_filter(query).is_none()
        && query.order_by.is_empty()
        && query.expand.is_none()
        && !crate::runtime::function_budget::stored_function_active()
    {
        let scan = if columnar {
            columnar_range_state
        } else {
            table_scan::execute
        };
        if let Some(state) = scan(
            db,
            query,
            &manager,
            effective_filter.as_ref(),
            &effective_projections,
            &agg_plan,
        )? {
            if scalar_count {
                reddb_engine::storage::scan_metrics::record_count(
                    reddb_engine::storage::scan_metrics::CountScan {
                        matched: state.count,
                        ..Default::default()
                    },
                );
            }
            return finish_scalar((state.count != 0).then_some(&state), None);
        }
    }

    if scalar_count
        && indexed.is_none()
        && manager.has_backing()
        && !sensitive_query
        && !table_masked
        && aggregate_filters.iter().all(Option::is_none)
        && runtime_plan.hidden_aggregates.is_empty()
        && effective_table_having_filter(query).is_none()
        && query.order_by.is_empty()
        && count_projection_has_no_expiry
    {
        if let (Some(filter), Some(ctx)) = (effective_filter.as_ref(), snapshot.as_ref()) {
            if super::document_scan::can_use_borrowed_document_scan(db, &manager, query, table_name)
            {
                crate::runtime::query_budget::charge(0)?;
                if let Some(count) = crate::storage::doc_bitmap_cache::try_count_document_ge(
                    db,
                    &manager,
                    table_name,
                    table_alias,
                    filter,
                    ctx,
                ) {
                    crate::runtime::query_budget::charge(0)?;
                    reddb_engine::storage::scan_metrics::record_count(
                        reddb_engine::storage::scan_metrics::CountScan {
                            matched: count,
                            ..Default::default()
                        },
                    );
                    return finish_count((count != 0).then_some(count), None);
                }
            }
        }
    }

    // Cap the estimated in-memory group state for input and partition merging.
    const WORK_MEM_BYTES: usize = 64 * 1024 * 1024;
    // Approximate per-entry cost: 128 B for AggState + 64 B for group key + overhead
    const ESTIMATED_ENTRY_BYTES: usize = 256;
    let max_groups = (WORK_MEM_BYTES / ESTIMATED_ENTRY_BYTES)
        .min(group_limit.map_or(usize::MAX, |(_, limit)| limit));

    // Hot accumulator: in-memory HashMap for per-row mutation.
    // Flushed to `spill_agg` when it exceeds max_groups.
    let mut groups: std::collections::HashMap<AggregateGroupKey, AggregateGroup> =
        std::collections::HashMap::new();

    // SpilledHashAgg receives flushed batches and performs the final merge.
    let mut spill_agg = crate::storage::query::executors::agg_spill::SpilledHashAgg::<
        AggregateGroupKey,
        AggregateGroup,
    >::temporary(WORK_MEM_BYTES, ESTIMATED_ENTRY_BYTES);
    let mut spill_err: Option<String> = None;

    // SSI records every visible row read and CALL charges for visited rows.
    // Keep their scan order even when an integer comparison could reject early.
    let integer_equality = if indexed.is_none()
        && declared_table
        && declared_schema
        && !sensitive_query
        && !table_masked
        && !crate::runtime::function_budget::stored_function_active()
        && snapshot
            .as_ref()
            .is_none_or(|ctx| ctx.serializable_reader.is_none())
    {
        compiled_filter
            .as_ref()
            .and_then(|f| f.physical_integer_equality())
    } else {
        None
    };
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(compare) = integer_equality
        .as_ref()
        .filter(|_| scalar_count && count_projection_has_no_expiry)
    {
        let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
        cancel.check()?;
        let snapshot = snapshot.as_ref();
        let cancelled_flag = std::sync::atomic::AtomicBool::new(false);
        let cancel_ref = &cancel;
        let cancelled_ref = &cancelled_flag;
        if let Some((counts, complete)) = manager.try_parallel_resident_count(|| {
            let mut compare = compare.clone();
            let mut seen = 0u32;
            move |row| {
                if cancel_ref.is_active() {
                    seen = seen.wrapping_add(1);
                    if (seen & 255) == 0 && cancel_ref.check().is_err() {
                        cancelled_ref.store(true, std::sync::atomic::Ordering::Release);
                        return None;
                    }
                    if cancelled_ref.load(std::sync::atomic::Ordering::Acquire) {
                        return None;
                    }
                }
                compare(row).map(|matched| {
                    matched
                        && crate::storage::unified::SegmentManager::scan_entity_visible(
                            snapshot, row,
                        )
                })
            }
        }) {
            if cancelled_flag.load(std::sync::atomic::Ordering::Acquire) {
                cancel.check()?;
            }
            if reddb_engine::storage::scan_metrics::active() {
                reddb_engine::storage::scan_metrics::record_count(counts);
            }
            if complete {
                return finish_count((counts.matched != 0).then_some(counts.matched), None);
            }
        }
        if cancelled_flag.load(std::sync::atomic::Ordering::Acquire) {
            cancel.check()?;
        }
    }
    // Only the general test looks up the metadata of a vector.
    let metadata_filter = effective_filter
        .as_ref()
        .filter(|filter| super::helpers::filters_metadata(filter, table_name));
    // The storage visitor is synchronous. A proof applies only to the row passed to visit.
    let filter_proven = std::cell::Cell::new(false);
    let mut observed =
        (scalar_count && indexed.is_none() && reddb_engine::storage::scan_metrics::active())
            .then(reddb_engine::storage::scan_metrics::CountScan::default);
    let hypertable = (manager.has_backing()
        && !sensitive_query
        && snapshot
            .as_ref()
            .is_none_or(|ctx| ctx.serializable_reader.is_none()))
    .then(|| db.hypertables().get(table_name))
    .flatten();
    let time_filter = effective_filter.as_ref().zip(hypertable.as_ref()).and_then(
        |(filter, spec)| {
            super::super::impl_timeseries::hypertable_block_cache::pruning_time_filter_for_query(
                spec, query, filter,
            )
        },
    );
    let agg_mask_schema = table_masked.then(|| manager.column_schema()).flatten();
    // Rows from old files can lack their own names. Without the table's names
    // a row policy would test an empty column and admit the row.
    let record_schema = manager.column_schema();
    let stored = super::super::record_search::StoredRows::of(db, table_name);
    let mut needs_series_tags = !nested_fields.is_empty();
    if let Some(filter) = effective_filter
        .as_ref()
        .filter(|_| !needs_series_tags && !declared_table)
    {
        crate::runtime::join_filter::visit_filter_fields(filter, &mut |field| {
            if let FieldRef::TableColumn { table, column } = field {
                needs_series_tags |= table.eq_ignore_ascii_case("tags")
                    || column
                        .split('.')
                        .next()
                        .is_some_and(|root| root.eq_ignore_ascii_case("tags"));
            }
        });
    }
    let mut series_tags = None;
    let initial_sensitive_query = sensitive_query;
    let mut doc_agg_result = None;
    let mut matched_count = 0u64;
    let mut counted_from_blocks = 0u64;
    let mut consume = |entity: &crate::storage::UnifiedEntity| -> RedDBResult<bool> {
        use crate::storage::EntityData;
        use std::borrow::Cow;

        let hydrated = match &entity.data {
            EntityData::TimeSeries(point) => {
                let mut row = Cow::Borrowed(entity);
                if let Some(id) = point
                    .series_id
                    .filter(|_| needs_series_tags && point.tags.is_empty())
                {
                    let dictionary = match &series_tags {
                        Some(tags) => tags,
                        None => series_tags.insert(
                            crate::runtime::load_timeseries_series_tags_map(&store, table_name)?,
                        ),
                    };
                    let tags = dictionary.get(&id).ok_or_else(|| {
                        RedDBError::Internal(format!(
                            "the tags of series {id} in '{table_name}' are missing"
                        ))
                    })?;
                    if let EntityData::TimeSeries(point) = &mut row.to_mut().data {
                        point.tags.clone_from(tags);
                        point.series_id = None;
                    }
                }
                row
            }
            _ => stored.read(entity),
        };
        if !crate::runtime::masking::stored_row_admitted(db, table_name, &hydrated) {
            return Ok(true);
        }
        let masked_entity = crate::runtime::masking::mask_entity_cow(
            table_name,
            hydrated,
            agg_mask_schema.as_deref().map(Vec::as_slice),
        );
        let entity = masked_entity.as_ref();
        // ── Lazy record materialisation ──────────────────────────────────
        // We defer `runtime_table_record_from_entity` until we actually
        // need it (complex filters, GROUP BY exprs or aggregate args that
        // can't be read directly from the entity).
        let mut record_cache: Option<UnifiedRecord> = None;

        macro_rules! get_or_make_record {
            () => {{
                if record_cache.is_none() {
                    record_cache = runtime_table_record_from_entity_ref_with_schema(
                        entity,
                        record_schema.as_ref(),
                    );
                }
                record_cache.as_ref()
            }};
        }

        if !declared_schema && entity_may_contain_secret(entity) {
            if let Some(record) = get_or_make_record!() {
                let mut discovered = false;
                for column in record.column_names() {
                    if record
                        .get(&column)
                        .is_some_and(|value| matches!(value, Value::Secret(_)))
                        && sensitivity_source.get(&column).is_none()
                    {
                        sensitivity_source.set(&column, Value::Secret(Vec::new()));
                        discovered = true;
                    }
                }
                if discovered {
                    sensitive_query = uses_secrets(&sensitivity_source);
                }
            }
        }

        if let Some(filter) =
            metadata_filter.filter(|_| matches!(entity.data, crate::storage::EntityData::Vector(_)))
        {
            if !super::evaluate_entity_filter_result_with_db(
                Some(db),
                entity,
                filter,
                table_name,
                table_alias,
            )? {
                return Ok(true);
            }
        } else if let Some(c) = compiled_filter.as_ref().filter(|_| !filter_proven.get()) {
            let matches = c.try_evaluate(entity)?.try_resolve_with_fallback(|| {
                let Some(record) = get_or_make_record!() else {
                    return Ok(false);
                };
                effective_filter
                    .as_ref()
                    .map(|filter| {
                        evaluate_runtime_filter_result_with_db(
                            Some(db),
                            record,
                            filter,
                            Some(table_name),
                            Some(table_alias),
                        )
                    })
                    .transpose()
                    .map(|result| result.unwrap_or(false))
            })?;
            if !matches {
                return Ok(true);
            }
        }

        if scalar_count {
            matched_count += 1;
            return Ok(true);
        }

        let mut absent = Vec::new();
        if !nested_fields.is_empty() {
            let _ = get_or_make_record!();
            if let Some(record) = record_cache.as_mut() {
                absent = set_nested_fields(record, &nested_fields);
            }
        }

        let group_values = if has_group_by {
            if group_by_all_fast {
                // Fast path: all GROUP BY are simple columns → read from entity.
                let mut values = Vec::with_capacity(effective_group_by.len());
                for (resolver_opt, expr) in group_by_kinds.iter().zip(effective_group_by) {
                    let value = if let Some(resolver) = resolver_opt {
                        resolver
                            .get_value(0, entity)
                            .map(|v| v.into_owned())
                            .map(try_secret_runtime_input)
                            .transpose()?
                            .flatten()
                    } else {
                        None
                    };
                    if let Some(v) = value {
                        values.push(v);
                    } else {
                        // Shouldn't happen (group_by_all_fast is true) but
                        // fall back gracefully.
                        let Some(rec) = get_or_make_record!() else {
                            return Ok(true);
                        };
                        let Some(v) = resolve_group_by_value(db, expr, rec)? else {
                            return Ok(true);
                        };
                        values.push(v);
                    }
                }
                values
            } else {
                // Slow path: at least one complex GROUP BY expr.
                let Some(rec) = get_or_make_record!() else {
                    return Ok(true);
                };
                let mut values = Vec::with_capacity(effective_group_by.len());
                for group_expr in effective_group_by {
                    let Some(value) = resolve_group_by_value(db, group_expr, rec)? else {
                        return Ok(true);
                    };
                    values.push(value);
                }
                values
            }
        } else {
            Vec::new()
        };
        // Build the group-by key in a single String buffer instead
        // of `iter().map().collect::<Vec<_>>().join("|")`, which used
        // to pay N+1 String allocations per row. See sibling
        // `aggregation.rs::make_group_key` for the same optimisation
        // on the executor path.
        let group_key = if has_group_by {
            build_aggregate_group_key(&group_values)
        } else {
            Vec::new()
        };

        // One-probe entry dispatch. The old code did `contains_key`
        // (hash probe #1) + `entry()` (hash probe #2) on every row —
        // doubling the HashMap cost on the hot aggregate hit path.
        // Now: one probe, one match; the spill check only runs for
        // Vacant entries and only when the map is already at cap.
        use std::collections::hash_map::Entry;
        let need_spill_check = groups.len() >= max_groups;
        let group = match groups.entry(group_key) {
            Entry::Occupied(occ) => occ.into_mut(),
            Entry::Vacant(vac) => {
                if need_spill_check {
                    if let Some((executor, _)) = group_limit {
                        return Err(RedDBError::MaterializationLimitExceeded {
                            executor,
                            limit: max_groups,
                            current: max_groups + 1,
                        });
                    }
                    if sensitive_query {
                        spill_err =
                            Some("secret aggregation exceeded its in-memory group limit".into());
                        return Ok(false);
                    }
                    // Re-extract the key (consumed by the insert) and
                    // flush every existing group to the spill file,
                    // then start a fresh in-memory batch holding this
                    // new group.
                    let fresh_key = vac.key().clone();
                    drop(vac);
                    let batch = std::mem::take(&mut groups);
                    for (k, v) in batch {
                        if let Err(e) = spill_agg.accumulate(k, v) {
                            spill_err = Some(format!("agg spill error: {e}"));
                            return Ok(false); // stop iteration
                        }
                    }
                    groups.entry(fresh_key).or_insert_with(|| AggregateGroup {
                        group_values: group_values.clone(),
                        state: SlottedAggState::new(&agg_plan),
                    })
                } else {
                    vac.insert(AggregateGroup {
                        group_values: group_values.clone(),
                        state: SlottedAggState::new(&agg_plan),
                    })
                }
            }
        };
        let state = &mut group.state;
        state.count += 1;

        // Accumulate values — slot-indexed, zero HashMap/String overhead per row.
        for (proj_idx, proj) in all_aggregate_projections.iter().enumerate() {
            let Projection::Function(func, args) = proj else {
                continue;
            };
            let func_name = base_function_name(func);
            if !is_aggregate_function(func_name) {
                continue;
            }

            let slot = match agg_plan.proj_slots.get(proj_idx) {
                Some(s) => s,
                None => continue,
            };

            // COUNT(*) is already counted; shared slots are updated by their owner.
            if matches!(slot, ProjSlot::CountStar | ProjSlot::Shared) {
                continue;
            }
            if let Some(predicate) = aggregate_filters[proj_idx] {
                let Some(record) = get_or_make_record!() else {
                    continue;
                };
                if !evaluate_aggregate_filter_with_db(
                    db,
                    record,
                    predicate,
                    table_name,
                    table_alias,
                    &regex_cache,
                )? {
                    continue;
                }
                if matches!(args.first(), Some(Projection::All)) {
                    state.accumulate(&NativeAggregateHost, slot, Value::Boolean(true));
                    continue;
                }
            }

            // `FIRST` and `ARRAY_AGG` pass over a row without the field.
            if matches!(args.first(), Some(Projection::Field(field, _)) if absent.contains(&field))
            {
                continue;
            }

            // Resolve argument value: entity fast path first, then record.
            let val = if let Some(kind) = agg_arg_kinds.get(proj_idx).and_then(|k| k.as_ref()) {
                match super::filter_compiled::resolve_kind(kind, entity) {
                    Some(value) => Some(value.into_owned()),
                    None => match get_or_make_record!() {
                        Some(record) => resolve_aggregate_argument_value(db, args.first(), record)?,
                        None => continue,
                    },
                }
            } else {
                match get_or_make_record!() {
                    Some(rec) => resolve_aggregate_argument_value(db, args.first(), rec)?,
                    None => continue,
                }
            };
            let val = val.map(try_secret_runtime_input).transpose()?.flatten();
            let mut order = array_agg_order_keys(func_name, args).peekable();
            let val = if order.peek().is_some() {
                let Some(record) = get_or_make_record!() else {
                    continue;
                };
                with_array_agg_order(db, record, val, order)?
            } else {
                val
            };
            let Some(val) = val else { continue };
            state.accumulate(&NativeAggregateHost, slot, val);
        }

        Ok(true)
    };
    let visible = |entity: &crate::storage::UnifiedEntity| {
        crate::storage::unified::SegmentManager::scan_entity_visible(snapshot.as_ref(), entity)
    };
    match &indexed {
        None => {
            // B-42: leaf-batched, single-pass last-wins, morsel-parallel zero-copy
            // borrowed scan for paged `CollectionModel::Document` aggregates.
            // On scalar filtered queries (`!has_group_by && effective_filter.is_some()`),
            // let `doc_bitmap_cache` run first so sparse/geo/H3 repeat scans keep
            // skipping leaves; on GROUP BY, unfiltered, first-scan, dense, or
            // nested-path queries, run the zero-copy borrowed document aggregator directly.
            let mut doc_agg_handled = false;
            if time_filter.is_none()
                && !initial_sensitive_query
                && !table_masked
                && (has_group_by || effective_filter.is_none())
            {
                if let super::document_scan::PagedDocumentAggOutcome::Handled {
                    groups: doc_groups,
                    matched_count: doc_matched,
                } = super::document_scan::try_accumulate_paged_document_aggregate(
                    db,
                    &manager,
                    query,
                    table_name,
                    table_alias,
                    effective_filter.as_ref(),
                    effective_group_by,
                    all_aggregate_projections,
                    &aggregate_filters,
                    &agg_plan,
                    scalar_count,
                    max_groups,
                    snapshot.as_ref(),
                )? {
                    doc_agg_result = Some((doc_groups, doc_matched));
                    doc_agg_handled = true;
                }
            }
            if !doc_agg_handled {
                let mut bitmap_handled = false;
                if time_filter.is_none() {
                    if let Some(doc_filter) = effective_filter.as_ref() {
                        crate::runtime::function_budget::try_scan_result(
                            |visit| {
                                if crate::storage::doc_bitmap_cache::try_scan_document_collection_with_bitmap(
                                    db,
                                    &manager,
                                    table_name,
                                    table_alias,
                                    doc_filter,
                                    snapshot.as_ref(),
                                    usize::MAX,
                                    true,
                                    // With GROUP BY the borrowed scan has declined already.
                                    !initial_sensitive_query
                                        && !table_masked
                                        && !has_group_by
                                        && aggregate_filters.iter().all(Option::is_none)
                                        && super::document_scan::can_use_borrowed_document_scan(
                                            db, &manager, query, table_name,
                                        ),
                                    observed.as_mut(),
                                    visit,
                                )? == crate::storage::doc_bitmap_cache::DocBitmapScanOutcome::Handled
                                {
                                    bitmap_handled = true;
                                }
                                Ok(())
                            },
                            |entity| {
                                if db.entity_visible_in_collection_at_read(
                                    table_name, &manager, entity,
                                ) {
                                    consume(entity)
                                } else {
                                    Ok(true)
                                }
                            },
                        )?;
                    }
                }
                if !bitmap_handled
                    && time_filter.is_none()
                    && !initial_sensitive_query
                    && !table_masked
                {
                    if let super::document_scan::PagedDocumentAggOutcome::Handled {
                        groups: doc_groups,
                        matched_count: doc_matched,
                    } = super::document_scan::try_accumulate_paged_document_aggregate(
                        db,
                        &manager,
                        query,
                        table_name,
                        table_alias,
                        effective_filter.as_ref(),
                        effective_group_by,
                        all_aggregate_projections,
                        &aggregate_filters,
                        &agg_plan,
                        scalar_count,
                        max_groups,
                        snapshot.as_ref(),
                    )? {
                        doc_agg_result = Some((doc_groups, doc_matched));
                        doc_agg_handled = true;
                    }
                }
                if !bitmap_handled && !doc_agg_handled {
                    use super::super::impl_timeseries::hypertable_block_cache as ht_cache;

                    let count_hint = if scalar_count
                        && columnar
                        && count_projection_has_no_expiry
                        && runtime_plan.hidden_aggregates.is_empty()
                        && aggregate_filters.iter().all(Option::is_none)
                    {
                        effective_filter.as_ref().zip(hypertable.as_ref()).and_then(
                            |(filter, spec)| {
                                if spec.default_ttl_ns.is_some() || !exact_time_predicate(filter) {
                                    return None;
                                }
                                let bounds =
                                    super::helpers::sealed_time_filter(spec, query, filter)?;
                                db.hypertables().count_window_hint(
                                    table_name,
                                    bounds.start_ns,
                                    bounds.end_ns,
                                )
                            },
                        )
                    } else {
                        None
                    };
                    let fence_spec = hypertable.as_ref().filter(|_| {
                        !table_masked
                            && !crate::runtime::function_budget::stored_function_active()
                            && db
                                .collection_contract(table_name)
                                .is_none_or(|c| c.retention_duration_ms.is_none())
                            && snapshot
                                .as_ref()
                                .is_none_or(|ctx| ctx.branch.is_none() && ctx.own_xids.is_empty())
                            && (observed.is_none() || count_hint.is_some())
                            && integer_equality.is_none()
                            && manager.has_backing()
                    });
                    let mut fence_handled = false;
                    let mut should_learn_fence = false;
                    if let (Some(spec), Some(filter)) = (fence_spec, effective_filter.as_ref()) {
                        if let Some(window_opt) = ht_cache::necessary_i64_time_window(
                            filter,
                            &spec.time_column,
                            table_alias,
                        ) {
                            let mut cb_err: Option<RedDBError> = None;
                            let count_cut = count_hint.and_then(|_| {
                                let publication = store.vault_publication_lock.try_lock()?;
                                let pin = manager.clean_backing_cut()?;
                                Some((publication, pin))
                            });
                            let mut whole_rows = 0;
                            let run_result = manager.try_with_pinned_backing(|view| {
                                let clean = count_cut.is_some();
                                drop(count_cut);
                                if observed.is_some() && !clean {
                                    return Ok(false);
                                }
                                let Some(fence) = ht_cache::lookup_cached_fence(
                                    table_name,
                                    &spec.time_column,
                                    view,
                                ) else {
                                    should_learn_fence = true;
                                    return Ok(false);
                                };
                                let resident_ids = view.resident_identities();
                                let count_whole_blocks = clean
                                    && resident_ids.is_empty()
                                    && fence.covers_count(view.total_entities(), snapshot.as_ref());
                                if observed.is_some() && !count_whole_blocks {
                                    return Ok(false);
                                }
                                let resident_set: std::collections::HashSet<
                                    crate::storage::EntityId,
                                > = resident_ids.iter().copied().collect();
                                let (spans, total_blocks, skipped_blocks) = match window_opt {
                                    None => (Vec::new(), fence.blocks.len(), fence.blocks.len()),
                                    Some((low_ts, high_ts)) => {
                                        let Some(plan) = ht_cache::plan_windowed_block_spans(
                                            &fence,
                                            low_ts,
                                            high_ts,
                                            count_whole_blocks,
                                        ) else {
                                            return Ok(false);
                                        };
                                        whole_rows = plan.counted_rows;
                                        (plan.spans, plan.total_blocks, plan.skipped_blocks)
                                    }
                                };
                                let cancel =
                                    crate::runtime::query_budget::QueryCancellationHandle::capture(
                                    );
                                let mut seen = 0u32;
                                let mut res_idx = 0usize;
                                let mut stopped_early = false;

                                #[allow(clippy::too_many_arguments)]
                                fn flush_residents<V, C>(
                                    db: &RedDB,
                                    table_name: &str,
                                    manager: &crate::storage::unified::SegmentManager,
                                    view: &reddb_engine::storage::manager::PinnedBackingView<'_>,
                                    resident_ids: &[crate::storage::EntityId],
                                    limit_id: Option<crate::storage::EntityId>,
                                    res_idx: &mut usize,
                                    seen: &mut u32,
                                    stopped_early: &mut bool,
                                    cb_err: &mut Option<RedDBError>,
                                    cancel: &crate::runtime::query_budget::QueryCancellationHandle,
                                    visible: &V,
                                    consume: &mut C,
                                ) -> Result<bool, reddb_engine::storage::error::StoreError>
                                where
                                    V: Fn(&crate::storage::UnifiedEntity) -> bool,
                                    C: FnMut(&crate::storage::UnifiedEntity) -> RedDBResult<bool>,
                                {
                                    while *res_idx < resident_ids.len() {
                                        let rid = resident_ids[*res_idx];
                                        if limit_id.is_some_and(|lim| rid >= lim) {
                                            break;
                                        }
                                        *res_idx += 1;
                                        let mut ok = true;
                                        view.visit_resident(rid, usize::MAX, |entity| {
                                            *seen = seen.wrapping_add(1);
                                            if cancel.is_active() && (*seen & 255) == 0 {
                                                if let Err(err) = cancel.check() {
                                                    *cb_err = Some(err);
                                                    ok = false;
                                                    return false;
                                                }
                                            }
                                            if let Err(err) =
                                                crate::runtime::query_budget::charge(1)
                                            {
                                                *cb_err = Some(err);
                                                ok = false;
                                                return false;
                                            }
                                            if !visible(entity)
                                                || !db.entity_visible_in_collection_at_read(
                                                    table_name, manager, entity,
                                                )
                                            {
                                                return true;
                                            }
                                            match consume(entity) {
                                                Ok(true) => true,
                                                Ok(false) => {
                                                    *stopped_early = true;
                                                    false
                                                }
                                                Err(err) => {
                                                    *cb_err = Some(err);
                                                    ok = false;
                                                    false
                                                }
                                            }
                                        })?;
                                        if !ok {
                                            return Ok(false);
                                        }
                                        if *stopped_early {
                                            return Ok(true);
                                        }
                                    }
                                    Ok(true)
                                }

                                let mut seeks_used = 0usize;
                                for (span_idx, &(first_id, last_id)) in spans.iter().enumerate() {
                                    let Some(mut cursor) =
                                        view.source().cursor_from_id(first_id.raw())
                                    else {
                                        if span_idx == 0 && res_idx == 0 {
                                            return Ok(false);
                                        }
                                        cb_err = Some(RedDBError::Internal(
                                            "hypertable block cursor unavailable mid-scan"
                                                .to_string(),
                                        ));
                                        return Ok(false);
                                    };
                                    seeks_used = span_idx + 1;
                                    let mut decode = view.base_record_decoder(usize::MAX);
                                    while let Some(id) = cursor.peek_id()? {
                                        if id > last_id {
                                            break;
                                        }
                                        if view.is_removed(id) || resident_set.contains(&id) {
                                            cursor.skip_record()?;
                                            continue;
                                        }
                                        if !flush_residents(
                                            db,
                                            table_name,
                                            &manager,
                                            view,
                                            &resident_ids,
                                            Some(id),
                                            &mut res_idx,
                                            &mut seen,
                                            &mut stopped_early,
                                            &mut cb_err,
                                            &cancel,
                                            &visible,
                                            &mut consume,
                                        )? {
                                            return Ok(false);
                                        }
                                        if stopped_early {
                                            ht_cache::note_agg_admitted(
                                                total_blocks,
                                                skipped_blocks,
                                                seeks_used,
                                            );
                                            return Ok(true);
                                        }
                                        let Some(record) = cursor.next_record(usize::MAX)? else {
                                            break;
                                        };
                                        seen = seen.wrapping_add(1);
                                        if cancel.is_active() && (seen & 255) == 0 {
                                            if let Err(err) = cancel.check() {
                                                cb_err = Some(err);
                                                return Ok(false);
                                            }
                                        }
                                        if let Err(err) = crate::runtime::query_budget::charge(1) {
                                            cb_err = Some(err);
                                            return Ok(false);
                                        }
                                        let entity = decode(&record)?;
                                        if !visible(&entity)
                                            || !db.entity_visible_in_collection_at_read(
                                                table_name, &manager, &entity,
                                            )
                                        {
                                            continue;
                                        }
                                        match consume(&entity) {
                                            Ok(true) => {}
                                            Ok(false) => {
                                                ht_cache::note_agg_admitted(
                                                    total_blocks,
                                                    skipped_blocks,
                                                    seeks_used,
                                                );
                                                return Ok(true);
                                            }
                                            Err(err) => {
                                                cb_err = Some(err);
                                                return Ok(false);
                                            }
                                        }
                                    }
                                }
                                if !flush_residents(
                                    db,
                                    table_name,
                                    &manager,
                                    view,
                                    &resident_ids,
                                    None,
                                    &mut res_idx,
                                    &mut seen,
                                    &mut stopped_early,
                                    &mut cb_err,
                                    &cancel,
                                    &visible,
                                    &mut consume,
                                )? {
                                    return Ok(false);
                                }
                                ht_cache::note_agg_admitted(
                                    total_blocks,
                                    skipped_blocks,
                                    seeks_used,
                                );
                                if let Some(counters) = observed.as_mut() {
                                    counters.decoded += u64::from(seen);
                                }
                                Ok(true)
                            });
                            if let Some(err) = cb_err {
                                return Err(err);
                            }
                            if run_result?.unwrap_or(false) {
                                crate::runtime::query_budget::charge(0)?;
                                counted_from_blocks = whole_rows;
                                fence_handled = true;
                            }
                        }
                    }
                    if !fence_handled {
                        let learn_meta = if should_learn_fence {
                            fence_spec.and_then(|spec| {
                                manager
                                    .try_with_pinned_backing(|view| {
                                        Ok(view.resident_identities().is_empty().then_some((
                                            view.total_entities(),
                                            view.backing_revision(),
                                        )))
                                    })
                                    .ok()
                                    .flatten()
                                    .flatten()
                                    .map(|(expected_total, start_rev)| {
                                        (
                                            spec.time_column.as_str(),
                                            expected_total,
                                            start_rev,
                                            ht_cache::HypertableFenceLearner::new(
                                                &spec.time_column,
                                            ),
                                        )
                                    })
                            })
                        } else {
                            None
                        };
                        let mut learn_state = learn_meta;
                        let mut scan_stopped_early = false;
                        let mut learning_scan =
                            reddb_engine::storage::scan_metrics::CountScan::default();
                        crate::runtime::function_budget::try_scan_result(
                            |visit| {
                                if let Some(mut compare) = integer_equality {
                                    let mut check = |entity: &crate::storage::UnifiedEntity| {
                                        let matched = compare(entity);
                                        if matched == Some(false) || !visible(entity) {
                                            return true;
                                        }
                                        filter_proven.set(matched == Some(true));
                                        visit(entity)
                                    };
                                    return manager.try_for_each_entity_observed(
                                        usize::MAX,
                                        observed.as_mut(),
                                        time_filter,
                                        &mut check,
                                    );
                                }
                                if let Some((_, _, _, ref mut learner)) = learn_state {
                                    let broad = count_hint.is_some_and(|rows| {
                                        rows.saturating_mul(2) >= manager.count() as u64
                                    });
                                    // Learn physical block fences inline BEFORE applying
                                    // visibility or WHERE so every physical row is covered.
                                    return manager.try_for_each_entity_observed(
                                        usize::MAX,
                                        Some(observed.as_mut().unwrap_or(&mut learning_scan)),
                                        if broad { None } else { time_filter },
                                        |entity| {
                                            learner.observe(entity);
                                            if !visible(entity) {
                                                return true;
                                            }
                                            let keep_going = visit(entity);
                                            if !keep_going {
                                                scan_stopped_early = true;
                                            }
                                            keep_going
                                        },
                                    );
                                }
                                manager.try_for_each_entity_observed(
                                    usize::MAX,
                                    observed.as_mut(),
                                    time_filter,
                                    |entity| !visible(entity) || visit(entity),
                                )
                            },
                            |entity| {
                                if db.entity_visible_in_collection_at_read(
                                    table_name, &manager, entity,
                                ) {
                                    consume(entity)
                                } else {
                                    Ok(true)
                                }
                            },
                        )?;
                        if !scan_stopped_early
                            && observed.as_ref().unwrap_or(&learning_scan).resident == 0
                        {
                            if let Some((time_col, expected_total, start_rev, learner)) =
                                learn_state
                            {
                                let _ = manager.try_with_pinned_backing(|view| {
                                    if view.backing_revision() == start_rev
                                        && view.total_entities() == expected_total
                                        && view.resident_identities().is_empty()
                                    {
                                        let min_live = manager.count() as u64;
                                        if let Some(fence) =
                                            learner.finish_in_range(min_live, expected_total)
                                        {
                                            ht_cache::store_cached_fence(
                                                table_name, time_col, view, fence, true,
                                            );
                                        }
                                    }
                                    Ok(())
                                });
                            }
                        }
                    }
                }
            }
        }
        Some(rows) => {
            let complete = match &rows.input {
                IndexedAggregateInput::Count(count) => {
                    if !scalar_count
                        || sensitive_query
                        || table_masked
                        || !count_projection_has_no_expiry
                    {
                        return Ok(None);
                    }
                    matched_count = *count;
                    true
                }
                IndexedAggregateInput::Candidates(ids) => {
                    let mut wanted = true;
                    // Each candidate is resolved to the version this statement sees,
                    // including the TTL check inside indexed_table_records. `None` is an index
                    // entry whose row is gone.
                    super::table::indexed_table_records(
                        db,
                        table_name,
                        ids,
                        &[],
                        usize::MAX,
                        |entity| {
                            if wanted {
                                wanted = consume(entity)?;
                            }
                            Ok(false)
                        },
                    )?
                    .is_some()
                }
            };
            if !complete
                || rows.index_store.indexed_mutation_active_for(table_name)
                || rows.generation != rows.index_store.indexed_mutation_generation_for(table_name)
                || snapshot
                    .as_ref()
                    .is_some_and(|ctx| ctx.writer_began_after(table_name))
            {
                return Ok(None);
            }
        }
    }

    if let Some((doc_groups, doc_matched)) = doc_agg_result {
        if scalar_count {
            matched_count = doc_matched;
        } else {
            for (group_values, state) in doc_groups {
                let key = if has_group_by {
                    build_aggregate_group_key(&group_values)
                } else {
                    Vec::new()
                };
                match groups.entry(key) {
                    std::collections::hash_map::Entry::Occupied(mut occ) => {
                        occ.get_mut()
                            .state
                            .merge_with_host(&NativeAggregateHost, state);
                    }
                    std::collections::hash_map::Entry::Vacant(vac) => {
                        vac.insert(AggregateGroup {
                            group_values,
                            state,
                        });
                    }
                }
            }
        }
    }

    if scalar_count {
        matched_count += counted_from_blocks;
        if let Some(mut counters) = observed.filter(|_| !sensitive_query) {
            counters.matched = matched_count;
            reddb_engine::storage::scan_metrics::record_count(counters);
        }
        return finish_count(
            (matched_count != 0).then_some(matched_count),
            sensitive_query.then_some(&sensitivity_source),
        );
    }

    // Propagate any spill I/O error from the iteration callback
    if let Some(e) = spill_err {
        return Err(RedDBError::Query(e));
    }

    let host = NativeAggregateResultHost::new(db, exists);
    let mut results = AggregateResults::new(
        &host,
        AggregateResultContext {
            query,
            visible_projections: &effective_projections,
            runtime_plan: &runtime_plan,
            slots: &agg_plan,
            sensitivity_source: sensitive_query.then_some(&sensitivity_source),
        },
    );
    // Until the first flush the input map already owns every complete group.
    if spill_agg.in_memory_groups() == 0 && spill_agg.spilled_batch_count() == 0 {
        results.extend(groups.values().map(AggregateGroup::as_ref))?;
    } else if sensitive_query {
        // A schemaless row can reveal a secret after earlier groups were flushed.
        return Err(RedDBError::Query(
            "secret aggregation exceeded its in-memory group limit".into(),
        ));
    } else {
        for (key, state) in groups {
            spill_agg
                .accumulate(key, state)
                .map_err(|e| RedDBError::Query(format!("agg spill flush: {e}")))?;
        }
        spill_agg.try_drain_partitions(
            max_groups,
            |partition| results.extend(partition.values().map(AggregateGroup::as_ref)),
            |e| RedDBError::Query(format!("agg spill drain: {e}")),
        )?;
    }
    results.finish().map(Some)
}

fn projection_from_expr(expr: &Expr) -> Option<Projection> {
    lower_expr_to_projection(expr)
}

// Store the value and its sort keys together through the existing spill codec.
fn with_array_agg_order<'a>(
    db: &RedDB,
    record: &UnifiedRecord,
    value: Option<Value>,
    keys: impl Iterator<Item = (bool, bool, &'a Projection)>,
) -> RedDBResult<Option<Value>> {
    let mut keys = keys.peekable();
    if keys.peek().is_none() {
        return Ok(value);
    }
    let Some(value) = value else { return Ok(None) };
    let mut row = vec![value];
    for (_, _, key) in keys {
        let key = resolve_aggregate_argument_value(db, Some(key), record)?
            .map(try_secret_runtime_input)
            .transpose()?
            .flatten()
            .unwrap_or(Value::Null);
        row.push(key);
    }
    Ok(Some(Value::Array(row)))
}

fn resolve_aggregate_argument_value(
    db: &RedDB,
    arg: Option<&Projection>,
    record: &UnifiedRecord,
) -> RedDBResult<Option<Value>> {
    match arg {
        Some(Projection::All) => Ok(None),
        Some(arg) => try_eval_projection_value_with_db(Some(db), arg, record),
        _ => Ok(None),
    }
}

fn validate_h3_projection_resolutions(projection: &Projection) -> RedDBResult<()> {
    match projection {
        Projection::Function(name, args) => {
            validate_h3_function_projection_resolution(base_function_name(name), args)?;
            for arg in args {
                validate_h3_projection_resolutions(arg)?;
            }
        }
        Projection::Expression(filter, _) => validate_h3_filter_resolutions(filter)?,
        _ => {}
    }
    Ok(())
}

fn validate_h3_filter_resolutions(filter: &Filter) -> RedDBResult<()> {
    match filter {
        Filter::And(left, right) | Filter::Or(left, right) => {
            validate_h3_filter_resolutions(left)?;
            validate_h3_filter_resolutions(right)?;
        }
        Filter::Not(inner) => validate_h3_filter_resolutions(inner)?,
        _ => {}
    }
    Ok(())
}

fn validate_h3_expr_resolutions(expr: &Expr) -> RedDBResult<()> {
    match expr {
        Expr::FunctionCall { name, args, .. } => {
            validate_h3_function_expr_resolution(name, args)?;
            for arg in args {
                validate_h3_expr_resolutions(arg)?;
            }
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            validate_h3_expr_resolutions(lhs)?;
            validate_h3_expr_resolutions(rhs)?;
        }
        Expr::UnaryOp { operand, .. } | Expr::Cast { inner: operand, .. } => {
            validate_h3_expr_resolutions(operand)?;
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (cond, value) in branches {
                validate_h3_expr_resolutions(cond)?;
                validate_h3_expr_resolutions(value)?;
            }
            if let Some(else_expr) = else_ {
                validate_h3_expr_resolutions(else_expr)?;
            }
        }
        Expr::IsNull { operand, .. } => validate_h3_expr_resolutions(operand)?,
        Expr::InList { target, values, .. } => {
            validate_h3_expr_resolutions(target)?;
            for value in values {
                validate_h3_expr_resolutions(value)?;
            }
        }
        Expr::Between {
            target, low, high, ..
        } => {
            validate_h3_expr_resolutions(target)?;
            validate_h3_expr_resolutions(low)?;
            validate_h3_expr_resolutions(high)?;
        }
        Expr::Literal { .. }
        | Expr::Column { .. }
        | Expr::Parameter { .. }
        | Expr::Subquery { .. }
        | Expr::WindowFunctionCall { .. } => {}
    }
    Ok(())
}

fn validate_h3_function_projection_resolution(name: &str, args: &[Projection]) -> RedDBResult<()> {
    let Some(res_arg) = h3_resolution_projection_arg(name, args) else {
        return Ok(());
    };
    let Some(res) = literal_projection_i64(res_arg) else {
        return Ok(());
    };
    validate_h3_resolution_value(name, res)
}

fn validate_h3_function_expr_resolution(name: &str, args: &[Expr]) -> RedDBResult<()> {
    let upper = name.to_ascii_uppercase();
    let res_arg = match upper.as_str() {
        "H3_CELL" | "H3_PARENT" => args.get(1),
        _ => None,
    };
    let Some(Expr::Literal { value, .. }) = res_arg else {
        return Ok(());
    };
    let Some(res) = value_i64(value) else {
        return Ok(());
    };
    validate_h3_resolution_value(&upper, res)
}

fn h3_resolution_projection_arg<'a>(name: &str, args: &'a [Projection]) -> Option<&'a Projection> {
    match name.to_ascii_uppercase().as_str() {
        "H3_CELL" | "H3_PARENT" => args.get(1),
        _ => None,
    }
}

fn literal_projection_i64(projection: &Projection) -> Option<i64> {
    let record = UnifiedRecord::new();
    let value = eval_projection_value_with_db(None, projection, &record)?;
    value_i64(&value).or_else(|| match value {
        Value::Float(value) if value.fract() == 0.0 => Some(value as i64),
        _ => None,
    })
}

fn value_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(value) | Value::BigInt(value) => Some(*value),
        Value::UnsignedInteger(value) => i64::try_from(*value).ok(),
        _ => None,
    }
}

fn validate_h3_resolution_value(function_name: &str, resolution: i64) -> RedDBResult<()> {
    if crate::geo::h3::valid_resolution(resolution).is_some() {
        return Ok(());
    }
    Err(RedDBError::Query(format!(
        "{function_name} H3 resolution {resolution} is invalid; expected H3 resolution in range 0..=15"
    )))
}

struct NestedField {
    field: FieldRef,
    name: String,
    path: Vec<String>,
}

/// The fields inside an object that the groups and the aggregates read.
///
/// In a table that is a field below a declared column. Any other name before
/// the dot keeps its meaning there.
fn nested_fields(
    db: &RedDB,
    table: &str,
    alias: &str,
    groups: &[AggregateGroupBinding],
    aggregates: &[Projection],
) -> Vec<NestedField> {
    fn visit_projection(projection: &Projection, visit: &mut impl FnMut(&Expr)) {
        if let Some((expr, _)) = reddb_rql::sql_lowering::projection_to_expr(projection) {
            visit_expr(&expr, visit);
        } else if let Projection::Function(_, args) = projection {
            for arg in args {
                visit_projection(arg, visit);
            }
        }
    }

    let contract = db.collection_contract(table);
    let in_object = |field: &FieldRef| {
        let (Some(contract), FieldRef::TableColumn { table: parent, .. }) = (&contract, field)
        else {
            return false;
        };
        super::helpers::names_nested_field(db, table, alias, field)
            && match contract.declared_model {
                crate::catalog::CollectionModel::Document => {
                    !parent.eq_ignore_ascii_case(table) && !parent.eq_ignore_ascii_case(alias)
                }
                crate::catalog::CollectionModel::TABLE => parse_runtime_document_path(parent)
                    .first()
                    .is_some_and(|root| contract.declared_columns.iter().any(|c| c.name == *root)),
                _ => false,
            }
    };
    let series = contract.as_ref().is_some_and(|contract| {
        matches!(
            contract.declared_model,
            crate::catalog::CollectionModel::TimeSeries(_)
        )
    });
    let mut fields: Vec<NestedField> = Vec::new();
    let mut collect = |expr: &Expr| {
        let Expr::Column { field, .. } = expr else {
            return;
        };
        let FieldRef::TableColumn {
            table: parent,
            column,
        } = field
        else {
            return;
        };
        if fields.iter().any(|bound| &bound.field == field) || (!series && !in_object(field)) {
            return;
        }
        let name = field_ref_name(field);
        let path = if series
            && (parent.eq_ignore_ascii_case(table) || parent.eq_ignore_ascii_case(alias))
        {
            parse_runtime_document_path(column)
        } else {
            parse_runtime_document_path(&name)
        };
        if !series || path.first().is_some_and(|root| root == "tags") {
            fields.push(NestedField {
                field: field.clone(),
                name,
                path,
            });
        }
    };
    for group in groups {
        visit_expr(&group.expression, &mut collect);
    }
    for aggregate in aggregates {
        visit_projection(aggregate, &mut collect);
    }
    fields
}

/// Give the record each of `fields` under its full name. Returns the fields
/// that the row lacks and that now hold NULL.
fn set_nested_fields<'a>(
    record: &mut UnifiedRecord,
    fields: &'a [NestedField],
) -> Vec<&'a FieldRef> {
    let mut absent = Vec::new();
    for NestedField { field, name, path } in fields {
        if record.get(name).is_some() {
            continue;
        }
        let value = path.split_first().and_then(|(root, tail)| {
            resolve_runtime_document_path_from_value(record.get(root)?, tail)
        });
        match value {
            Some(value) => record.set(name, value),
            None if resolve_runtime_field(record, field, None, None).is_some() => {
                record.set(name, Value::Null);
                absent.push(field);
            }
            None => {}
        }
    }
    absent
}

fn resolve_group_by_value(
    db: &RedDB,
    binding: &AggregateGroupBinding,
    record: &UnifiedRecord,
) -> RedDBResult<Option<Value>> {
    let group_expr = &binding.expression;
    if let Some((bucket_ns, timestamp_column)) =
        parse_time_bucket_group_expr(binding.key.as_deref().unwrap_or_default())
    {
        let Some(timestamp_ns) = resolve_bucket_timestamp_ns(record, timestamp_column.as_deref())
        else {
            return Ok(None);
        };
        let bucket_start = timestamp_ns
            .checked_div(bucket_ns)
            .map(|bucket| bucket * bucket_ns)
            .unwrap_or(timestamp_ns);
        return Ok(Some(Value::UnsignedInteger(bucket_start)));
    }

    match group_expr {
        // A row without the column holds NULL in it: it joins the NULL group.
        Expr::Column { field, .. } => match resolve_runtime_field(record, field, None, None) {
            Some(value) => try_secret_runtime_input(value),
            None => Ok(Some(Value::Null)),
        },
        _ => {
            let Some(projection) = projection_from_expr(group_expr) else {
                return Ok(None);
            };
            let Some(value) = try_eval_projection_value_with_db(Some(db), &projection, record)?
            else {
                return Ok(None);
            };
            if h3_group_expr_yields_null_drop(group_expr) && matches!(value, Value::Null) {
                Ok(None)
            } else {
                Ok(Some(value))
            }
        }
    }
}

fn h3_group_expr_yields_null_drop(group_expr: &Expr) -> bool {
    matches!(
        group_expr,
        Expr::FunctionCall { name, .. }
            if matches!(name.to_ascii_uppercase().as_str(), "H3_CELL" | "H3_PARENT")
    )
}

fn parse_time_bucket_group_expr(expr: &str) -> Option<(u64, Option<String>)> {
    const PREFIX: &str = "TIME_BUCKET(";

    if expr.len() <= PREFIX.len()
        || !expr[..PREFIX.len()].eq_ignore_ascii_case(PREFIX)
        || !expr.ends_with(')')
    {
        return None;
    }

    let inner = &expr[PREFIX.len()..expr.len() - 1];
    let parts: Vec<&str> = inner.split(',').map(str::trim).collect();
    if parts.is_empty() || parts.len() > 2 {
        return None;
    }

    let bucket_ns = crate::storage::timeseries::retention::parse_duration_ns(parts[0])?;
    let timestamp_column = parts
        .get(1)
        .filter(|value| !value.is_empty())
        .map(|value| (*value).to_string());

    Some((bucket_ns, timestamp_column))
}

fn resolve_bucket_timestamp_ns(record: &UnifiedRecord, column: Option<&str>) -> Option<u64> {
    if let Some(column) = column {
        return record.get(column).and_then(value_to_bucket_timestamp_ns);
    }

    record
        .get("timestamp_ns")
        .and_then(value_to_bucket_timestamp_ns)
        .or_else(|| {
            record
                .get("timestamp_ms")
                .and_then(value_to_bucket_timestamp_ns)
        })
        .or_else(|| {
            record
                .get("timestamp")
                .and_then(value_to_bucket_timestamp_ns)
        })
}

fn value_to_bucket_timestamp_ns(value: &Value) -> Option<u64> {
    match value {
        Value::UnsignedInteger(v) => Some(*v),
        Value::Integer(v) if *v >= 0 => Some(*v as u64),
        Value::BigInt(v) if *v >= 0 => Some(*v as u64),
        Value::Float(v) if *v >= 0.0 => Some(*v as u64),
        Value::Timestamp(v) if *v >= 0 => Some((*v as u64) * 1_000_000_000),
        Value::TimestampMs(v) if *v >= 0 => Some((*v as u64) * 1_000_000),
        _ => None,
    }
}

#[derive(Clone)]
struct AggregateGroup {
    group_values: Vec<Value>,
    state: SlottedAggState,
}

impl AggregateGroup {
    fn as_ref(&self) -> AggregateGroupRef<'_> {
        AggregateGroupRef {
            group_values: &self.group_values,
            state: &self.state,
        }
    }
}

// ── SpillCodec / Mergeable for SlottedAggState + AggregateGroup ─────────────
//
// Enables SpilledHashAgg<AggregateGroupKey, AggregateGroup> so GROUP BY
// queries that exceed work_mem spill to a tmpfs batch file rather than
// failing.  Encoding is manual little-endian (no serde dep) using the same
// style as the built-in impls in `agg_spill.rs`.
//
// SlottedAggState fields are encoded as length-prefixed Vec<T> sequences so
// that decode can reconstruct the Vec without the CompiledAggPlan.
mod agg_spill_codec {
    use std::collections::{BTreeSet, HashSet};
    use std::io::{Read, Write};

    use crate::storage::query::executors::agg_spill::{
        read_spill_header, Mergeable, SpillCodec, SpillDecodeBudget, SpillError,
        DEFAULT_SPILL_DECODE_BYTES,
    };
    use reddb_types::{CanonicalKey, CanonicalKeyFamily, Value};

    use super::{AggregateGroup, AggregateGroupKey, GroupKeyPart, SlottedAggState};

    // ── low-level helpers ────────────────────────────────────────────────────

    fn w_u64<W: Write>(w: &mut W, v: u64) -> std::io::Result<usize> {
        w.write_all(&v.to_le_bytes())?;
        Ok(8)
    }
    fn r_u64<R: Read>(r: &mut R) -> std::io::Result<u64> {
        let mut b = [0u8; 8];
        r.read_exact(&mut b)?;
        Ok(u64::from_le_bytes(b))
    }
    fn w_f64<W: Write>(w: &mut W, v: f64) -> std::io::Result<usize> {
        w.write_all(&v.to_le_bytes())?;
        Ok(8)
    }
    fn r_f64<R: Read>(r: &mut R) -> std::io::Result<f64> {
        let mut b = [0u8; 8];
        r.read_exact(&mut b)?;
        Ok(f64::from_le_bytes(b))
    }
    fn w_u8<W: Write>(w: &mut W, v: u8) -> std::io::Result<usize> {
        w.write_all(&[v])?;
        Ok(1)
    }
    fn r_u8<R: Read>(r: &mut R) -> std::io::Result<u8> {
        let mut b = [0u8; 1];
        r.read_exact(&mut b)?;
        Ok(b[0])
    }
    fn w_str<W: Write>(w: &mut W, s: &str) -> std::io::Result<usize> {
        let b = s.as_bytes();
        w.write_all(&(b.len() as u32).to_le_bytes())?;
        w.write_all(b)?;
        Ok(4 + b.len())
    }
    fn r_str<R: Read>(r: &mut R, budget: &mut SpillDecodeBudget) -> std::io::Result<String> {
        let mut nb = [0u8; 4];
        r.read_exact(&mut nb)?;
        let n = u32::from_le_bytes(nb) as usize;
        budget.charge_bytes(n)?;
        let mut buf = vec![0u8; n];
        r.read_exact(&mut buf)?;
        String::from_utf8(buf).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }
    // Value codec: hot-path fast encoding for the 6 most common scalar types;
    // all other types delegate to Value::to_bytes() (length-prefixed, tag=255).
    // This preserves full type fidelity for MIN/MAX/FIRST/LAST on any column type.
    fn w_val<W: Write>(w: &mut W, v: &Value) -> std::io::Result<usize> {
        match v {
            Value::Null => {
                w.write_all(&[0u8])?;
                Ok(1)
            }
            Value::Boolean(b) => {
                w.write_all(&[1u8, *b as u8])?;
                Ok(2)
            }
            Value::Integer(n) => {
                w.write_all(&[2u8])?;
                w.write_all(&n.to_le_bytes())?;
                Ok(9)
            }
            Value::UnsignedInteger(n) => {
                w.write_all(&[3u8])?;
                w.write_all(&n.to_le_bytes())?;
                Ok(9)
            }
            Value::Float(f) => {
                w.write_all(&[4u8])?;
                w.write_all(&f.to_le_bytes())?;
                Ok(9)
            }
            Value::Text(s) => {
                w.write_all(&[5u8])?;
                Ok(1 + w_str(w, s)?)
            }
            other => {
                // Fallback: delegate to Value::to_bytes() for full type coverage.
                // Tag 255 + u32 length prefix + payload bytes.
                let payload = other.to_bytes();
                w.write_all(&[255u8])?;
                w.write_all(&(payload.len() as u32).to_le_bytes())?;
                w.write_all(&payload)?;
                Ok(1 + 4 + payload.len())
            }
        }
    }
    fn r_val<R: Read>(r: &mut R, budget: &mut SpillDecodeBudget) -> std::io::Result<Value> {
        let mut tag = [0u8];
        r.read_exact(&mut tag)?;
        match tag[0] {
            0 => Ok(Value::Null),
            1 => {
                let mut b = [0u8];
                r.read_exact(&mut b)?;
                Ok(Value::Boolean(b[0] != 0))
            }
            2 => {
                let mut b = [0u8; 8];
                r.read_exact(&mut b)?;
                Ok(Value::Integer(i64::from_le_bytes(b)))
            }
            3 => {
                let mut b = [0u8; 8];
                r.read_exact(&mut b)?;
                Ok(Value::UnsignedInteger(u64::from_le_bytes(b)))
            }
            4 => {
                let mut b = [0u8; 8];
                r.read_exact(&mut b)?;
                Ok(Value::Float(f64::from_le_bytes(b)))
            }
            5 => {
                let text = r_str(r, budget)?;
                budget.charge_bytes(text.len())?;
                budget.charge_elements::<usize>(2)?;
                Ok(Value::text(text))
            }
            255 => {
                let mut nb = [0u8; 4];
                r.read_exact(&mut nb)?;
                let n = u32::from_le_bytes(nb) as usize;
                budget.charge_bytes(n)?;
                let mut buf = vec![0u8; n];
                r.read_exact(&mut buf)?;
                let before = budget.remaining_bytes();
                let mut remaining = before;
                let (value, consumed) = Value::from_bytes_with_budget(&buf, &mut remaining)
                    .map_err(|error| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("spill decode: {error}"),
                        )
                    })?;
                if consumed != buf.len() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "spill canonical value has trailing bytes",
                    ));
                }
                budget.charge_bytes(
                    before
                        .checked_sub(remaining)
                        .expect("invariant: value decoding consumes its allowance"),
                )?;
                Ok(value)
            }
            _ => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "unknown spill value tag",
            )),
        }
    }

    fn family_to_tag(family: CanonicalKeyFamily) -> u8 {
        match family {
            CanonicalKeyFamily::Null => 0,
            CanonicalKeyFamily::Boolean => 1,
            CanonicalKeyFamily::Integer => 2,
            CanonicalKeyFamily::BigInt => 3,
            CanonicalKeyFamily::UnsignedInteger => 4,
            CanonicalKeyFamily::Float => 5,
            CanonicalKeyFamily::Text => 6,
            CanonicalKeyFamily::Blob => 7,
            CanonicalKeyFamily::Timestamp => 8,
            CanonicalKeyFamily::Duration => 9,
            CanonicalKeyFamily::IpAddr => 10,
            CanonicalKeyFamily::MacAddr => 11,
            CanonicalKeyFamily::Json => 12,
            CanonicalKeyFamily::Uuid => 13,
            CanonicalKeyFamily::NodeRef => 14,
            CanonicalKeyFamily::EdgeRef => 15,
            CanonicalKeyFamily::VectorRef => 16,
            CanonicalKeyFamily::RowRef => 17,
            CanonicalKeyFamily::Color => 18,
            CanonicalKeyFamily::Email => 19,
            CanonicalKeyFamily::Url => 20,
            CanonicalKeyFamily::Phone => 21,
            CanonicalKeyFamily::Semver => 22,
            CanonicalKeyFamily::Cidr => 23,
            CanonicalKeyFamily::Date => 24,
            CanonicalKeyFamily::Time => 25,
            CanonicalKeyFamily::Decimal => 26,
            CanonicalKeyFamily::EnumValue => 27,
            CanonicalKeyFamily::TimestampMs => 28,
            CanonicalKeyFamily::Ipv4 => 29,
            CanonicalKeyFamily::Ipv6 => 30,
            CanonicalKeyFamily::Subnet => 31,
            CanonicalKeyFamily::Port => 32,
            CanonicalKeyFamily::Latitude => 33,
            CanonicalKeyFamily::Longitude => 34,
            CanonicalKeyFamily::GeoPoint => 35,
            CanonicalKeyFamily::Country2 => 36,
            CanonicalKeyFamily::Country3 => 37,
            CanonicalKeyFamily::Lang2 => 38,
            CanonicalKeyFamily::Lang5 => 39,
            CanonicalKeyFamily::Currency => 40,
            CanonicalKeyFamily::ColorAlpha => 41,
            CanonicalKeyFamily::KeyRef => 42,
            CanonicalKeyFamily::DocRef => 43,
            CanonicalKeyFamily::TableRef => 44,
            CanonicalKeyFamily::PageRef => 45,
            CanonicalKeyFamily::Password => 46,
        }
    }

    fn tag_to_family(tag: u8) -> Result<CanonicalKeyFamily, SpillError> {
        match tag {
            0 => Ok(CanonicalKeyFamily::Null),
            1 => Ok(CanonicalKeyFamily::Boolean),
            2 => Ok(CanonicalKeyFamily::Integer),
            3 => Ok(CanonicalKeyFamily::BigInt),
            4 => Ok(CanonicalKeyFamily::UnsignedInteger),
            5 => Ok(CanonicalKeyFamily::Float),
            6 => Ok(CanonicalKeyFamily::Text),
            7 => Ok(CanonicalKeyFamily::Blob),
            8 => Ok(CanonicalKeyFamily::Timestamp),
            9 => Ok(CanonicalKeyFamily::Duration),
            10 => Ok(CanonicalKeyFamily::IpAddr),
            11 => Ok(CanonicalKeyFamily::MacAddr),
            12 => Ok(CanonicalKeyFamily::Json),
            13 => Ok(CanonicalKeyFamily::Uuid),
            14 => Ok(CanonicalKeyFamily::NodeRef),
            15 => Ok(CanonicalKeyFamily::EdgeRef),
            16 => Ok(CanonicalKeyFamily::VectorRef),
            17 => Ok(CanonicalKeyFamily::RowRef),
            18 => Ok(CanonicalKeyFamily::Color),
            19 => Ok(CanonicalKeyFamily::Email),
            20 => Ok(CanonicalKeyFamily::Url),
            21 => Ok(CanonicalKeyFamily::Phone),
            22 => Ok(CanonicalKeyFamily::Semver),
            23 => Ok(CanonicalKeyFamily::Cidr),
            24 => Ok(CanonicalKeyFamily::Date),
            25 => Ok(CanonicalKeyFamily::Time),
            26 => Ok(CanonicalKeyFamily::Decimal),
            27 => Ok(CanonicalKeyFamily::EnumValue),
            28 => Ok(CanonicalKeyFamily::TimestampMs),
            29 => Ok(CanonicalKeyFamily::Ipv4),
            30 => Ok(CanonicalKeyFamily::Ipv6),
            31 => Ok(CanonicalKeyFamily::Subnet),
            32 => Ok(CanonicalKeyFamily::Port),
            33 => Ok(CanonicalKeyFamily::Latitude),
            34 => Ok(CanonicalKeyFamily::Longitude),
            35 => Ok(CanonicalKeyFamily::GeoPoint),
            36 => Ok(CanonicalKeyFamily::Country2),
            37 => Ok(CanonicalKeyFamily::Country3),
            38 => Ok(CanonicalKeyFamily::Lang2),
            39 => Ok(CanonicalKeyFamily::Lang5),
            40 => Ok(CanonicalKeyFamily::Currency),
            41 => Ok(CanonicalKeyFamily::ColorAlpha),
            42 => Ok(CanonicalKeyFamily::KeyRef),
            43 => Ok(CanonicalKeyFamily::DocRef),
            44 => Ok(CanonicalKeyFamily::TableRef),
            45 => Ok(CanonicalKeyFamily::PageRef),
            46 => Ok(CanonicalKeyFamily::Password),
            other => Err(SpillError::Codec(format!(
                "unknown canonical key family tag {other}"
            ))),
        }
    }

    fn w_canonical_key<W: Write>(w: &mut W, key: &CanonicalKey) -> Result<usize, SpillError> {
        let mut t = 0;
        match key {
            CanonicalKey::Null => {
                t += w_u8(w, 0).map_err(SpillError::Io)?;
            }
            CanonicalKey::Boolean(value) => {
                t += w_u8(w, 1).map_err(SpillError::Io)?;
                t += w_u8(w, *value as u8).map_err(SpillError::Io)?;
            }
            CanonicalKey::Signed(family, value) => {
                t += w_u8(w, 2).map_err(SpillError::Io)?;
                t += w_u8(w, family_to_tag(*family)).map_err(SpillError::Io)?;
                w.write_all(&value.to_le_bytes()).map_err(SpillError::Io)?;
                t += 8;
            }
            CanonicalKey::Unsigned(family, value) => {
                t += w_u8(w, 3).map_err(SpillError::Io)?;
                t += w_u8(w, family_to_tag(*family)).map_err(SpillError::Io)?;
                w.write_all(&value.to_le_bytes()).map_err(SpillError::Io)?;
                t += 8;
            }
            CanonicalKey::Float(bits) => {
                t += w_u8(w, 4).map_err(SpillError::Io)?;
                w.write_all(&bits.to_le_bytes()).map_err(SpillError::Io)?;
                t += 8;
            }
            CanonicalKey::Text(family, value) => {
                t += w_u8(w, 5).map_err(SpillError::Io)?;
                t += w_u8(w, family_to_tag(*family)).map_err(SpillError::Io)?;
                t += w_str(w, value).map_err(SpillError::Io)?;
            }
            CanonicalKey::Bytes(family, value) => {
                t += w_u8(w, 6).map_err(SpillError::Io)?;
                t += w_u8(w, family_to_tag(*family)).map_err(SpillError::Io)?;
                w.write_all(&(value.len() as u32).to_le_bytes())
                    .map_err(SpillError::Io)?;
                w.write_all(value).map_err(SpillError::Io)?;
                t += 4 + value.len();
            }
            CanonicalKey::PairTextU64(family, pair) => {
                t += w_u8(w, 7).map_err(SpillError::Io)?;
                t += w_u8(w, family_to_tag(*family)).map_err(SpillError::Io)?;
                t += w_str(w, &pair.0).map_err(SpillError::Io)?;
                t += w_u64(w, pair.1).map_err(SpillError::Io)?;
            }
            CanonicalKey::PairTextText(family, pair) => {
                t += w_u8(w, 8).map_err(SpillError::Io)?;
                t += w_u8(w, family_to_tag(*family)).map_err(SpillError::Io)?;
                t += w_str(w, &pair.0).map_err(SpillError::Io)?;
                t += w_str(w, &pair.1).map_err(SpillError::Io)?;
            }
            CanonicalKey::PairU32U8(family, left, right) => {
                t += w_u8(w, 9).map_err(SpillError::Io)?;
                t += w_u8(w, family_to_tag(*family)).map_err(SpillError::Io)?;
                w.write_all(&left.to_le_bytes()).map_err(SpillError::Io)?;
                t += 4;
                t += w_u8(w, *right).map_err(SpillError::Io)?;
            }
            CanonicalKey::PairU32U32(family, left, right) => {
                t += w_u8(w, 10).map_err(SpillError::Io)?;
                t += w_u8(w, family_to_tag(*family)).map_err(SpillError::Io)?;
                w.write_all(&left.to_le_bytes()).map_err(SpillError::Io)?;
                w.write_all(&right.to_le_bytes()).map_err(SpillError::Io)?;
                t += 8;
            }
            CanonicalKey::PairI32I32(family, left, right) => {
                t += w_u8(w, 11).map_err(SpillError::Io)?;
                t += w_u8(w, family_to_tag(*family)).map_err(SpillError::Io)?;
                w.write_all(&left.to_le_bytes()).map_err(SpillError::Io)?;
                w.write_all(&right.to_le_bytes()).map_err(SpillError::Io)?;
                t += 8;
            }
        }
        Ok(t)
    }

    fn r_canonical_key<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> Result<CanonicalKey, SpillError> {
        let tag = r_u8(r).map_err(SpillError::Io)?;
        match tag {
            0 => Ok(CanonicalKey::Null),
            1 => Ok(CanonicalKey::Boolean(r_u8(r).map_err(SpillError::Io)? != 0)),
            2 => {
                let family = tag_to_family(r_u8(r).map_err(SpillError::Io)?)?;
                let mut b = [0u8; 8];
                r.read_exact(&mut b).map_err(SpillError::Io)?;
                Ok(CanonicalKey::Signed(family, i64::from_le_bytes(b)))
            }
            3 => {
                let family = tag_to_family(r_u8(r).map_err(SpillError::Io)?)?;
                let mut b = [0u8; 8];
                r.read_exact(&mut b).map_err(SpillError::Io)?;
                Ok(CanonicalKey::Unsigned(family, u64::from_le_bytes(b)))
            }
            4 => {
                let mut b = [0u8; 8];
                r.read_exact(&mut b).map_err(SpillError::Io)?;
                Ok(CanonicalKey::Float(u64::from_le_bytes(b)))
            }
            5 => {
                let family = tag_to_family(r_u8(r).map_err(SpillError::Io)?)?;
                let s = r_str(r, budget).map_err(SpillError::Io)?;
                budget.charge_bytes(s.len()).map_err(SpillError::Io)?;
                budget.charge_elements::<usize>(2).map_err(SpillError::Io)?;
                Ok(CanonicalKey::Text(family, std::sync::Arc::from(s.as_str())))
            }
            6 => {
                let family = tag_to_family(r_u8(r).map_err(SpillError::Io)?)?;
                let mut len = [0u8; 4];
                r.read_exact(&mut len).map_err(SpillError::Io)?;
                let len = u32::from_le_bytes(len) as usize;
                budget.charge_bytes(len).map_err(SpillError::Io)?;
                let mut bytes = vec![0u8; len];
                r.read_exact(&mut bytes).map_err(SpillError::Io)?;
                Ok(CanonicalKey::Bytes(family, bytes.into_boxed_slice()))
            }
            7 => {
                let family = tag_to_family(r_u8(r).map_err(SpillError::Io)?)?;
                let left = r_str(r, budget).map_err(SpillError::Io)?;
                let right = r_u64(r).map_err(SpillError::Io)?;
                budget
                    .charge_bytes(std::mem::size_of::<(String, u64)>())
                    .map_err(SpillError::Io)?;
                Ok(CanonicalKey::PairTextU64(family, Box::new((left, right))))
            }
            8 => {
                let family = tag_to_family(r_u8(r).map_err(SpillError::Io)?)?;
                let left = r_str(r, budget).map_err(SpillError::Io)?;
                let right = r_str(r, budget).map_err(SpillError::Io)?;
                budget
                    .charge_bytes(std::mem::size_of::<(String, String)>())
                    .map_err(SpillError::Io)?;
                Ok(CanonicalKey::PairTextText(family, Box::new((left, right))))
            }
            9 => {
                let family = tag_to_family(r_u8(r).map_err(SpillError::Io)?)?;
                let mut left = [0u8; 4];
                r.read_exact(&mut left).map_err(SpillError::Io)?;
                let right = r_u8(r).map_err(SpillError::Io)?;
                Ok(CanonicalKey::PairU32U8(
                    family,
                    u32::from_le_bytes(left),
                    right,
                ))
            }
            10 => {
                let family = tag_to_family(r_u8(r).map_err(SpillError::Io)?)?;
                let mut left = [0u8; 4];
                let mut right = [0u8; 4];
                r.read_exact(&mut left).map_err(SpillError::Io)?;
                r.read_exact(&mut right).map_err(SpillError::Io)?;
                Ok(CanonicalKey::PairU32U32(
                    family,
                    u32::from_le_bytes(left),
                    u32::from_le_bytes(right),
                ))
            }
            11 => {
                let family = tag_to_family(r_u8(r).map_err(SpillError::Io)?)?;
                let mut left = [0u8; 4];
                let mut right = [0u8; 4];
                r.read_exact(&mut left).map_err(SpillError::Io)?;
                r.read_exact(&mut right).map_err(SpillError::Io)?;
                Ok(CanonicalKey::PairI32I32(
                    family,
                    i32::from_le_bytes(left),
                    i32::from_le_bytes(right),
                ))
            }
            other => Err(SpillError::Codec(format!(
                "unknown canonical key tag {other}"
            ))),
        }
    }

    // ── compound helpers: Vec<T> ─────────────────────────────────────────────

    fn w_vec_f64<W: Write>(w: &mut W, v: &[f64]) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for &f in v {
            t += w_f64(w, f)?;
        }
        Ok(t)
    }
    fn r_vec_f64<R: Read>(r: &mut R, budget: &mut SpillDecodeBudget) -> std::io::Result<Vec<f64>> {
        let n = r_len(r)?;
        budget.charge_elements::<f64>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(r_f64(r)?);
        }
        Ok(v)
    }
    fn w_vec_u64<W: Write>(w: &mut W, v: &[u64]) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for &n in v {
            t += w_u64(w, n)?;
        }
        Ok(t)
    }
    fn r_vec_u64<R: Read>(r: &mut R, budget: &mut SpillDecodeBudget) -> std::io::Result<Vec<u64>> {
        let n = r_len(r)?;
        budget.charge_elements::<u64>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(r_u64(r)?);
        }
        Ok(v)
    }
    fn w_vec_i128<W: Write>(w: &mut W, v: &[i128]) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for &n in v {
            w.write_all(&n.to_le_bytes())?;
            t += 16;
        }
        Ok(t)
    }
    fn r_vec_i128<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Vec<i128>> {
        let n = r_len(r)?;
        budget.charge_elements::<i128>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            let mut b = [0u8; 16];
            r.read_exact(&mut b)?;
            v.push(i128::from_le_bytes(b));
        }
        Ok(v)
    }
    fn w_vec_bool<W: Write>(w: &mut W, v: &[bool]) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for &b in v {
            t += w_u8(w, u8::from(b))?;
        }
        Ok(t)
    }
    fn r_vec_bool<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Vec<bool>> {
        let n = r_len(r)?;
        budget.charge_elements::<bool>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(r_u8(r)? != 0);
        }
        Ok(v)
    }
    fn w_vec_option_val<W: Write>(w: &mut W, v: &[Option<Value>]) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for opt in v {
            match opt {
                None => {
                    w.write_all(&[0u8])?;
                    t += 1;
                }
                Some(val) => {
                    w.write_all(&[1u8])?;
                    t += 1 + w_val(w, val)?;
                }
            }
        }
        Ok(t)
    }
    fn r_vec_option_val<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Vec<Option<Value>>> {
        let n = r_len(r)?;
        budget.charge_elements::<Option<Value>>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            let tag = r_u8(r)?;
            v.push(if tag == 0 {
                None
            } else {
                Some(r_val(r, budget)?)
            });
        }
        Ok(v)
    }
    fn w_vec_val<W: Write>(w: &mut W, v: &[Value]) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for val in v {
            t += w_val(w, val)?;
        }
        Ok(t)
    }
    fn r_vec_val<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Vec<Value>> {
        let n = r_len(r)?;
        budget.charge_elements::<Value>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(r_val(r, budget)?);
        }
        Ok(v)
    }
    fn w_vec_vec_f64<W: Write>(w: &mut W, v: &[Vec<f64>]) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for inner in v {
            t += w_vec_f64(w, inner)?;
        }
        Ok(t)
    }
    fn r_vec_vec_f64<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Vec<Vec<f64>>> {
        let n = r_len(r)?;
        budget.charge_elements::<Vec<f64>>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(r_vec_f64(r, budget)?);
        }
        Ok(v)
    }
    fn w_vec_vec_str<W: Write>(w: &mut W, v: &[Vec<String>]) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for inner in v {
            w.write_all(&(inner.len() as u32).to_le_bytes())?;
            t += 4;
            for s in inner {
                t += w_str(w, s)?;
            }
        }
        Ok(t)
    }
    fn r_vec_vec_str<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Vec<Vec<String>>> {
        let n = r_len(r)?;
        budget.charge_elements::<Vec<String>>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            let m = r_len(r)?;
            budget.charge_elements::<String>(m)?;
            let mut inner = Vec::with_capacity(m);
            for _ in 0..m {
                inner.push(r_str(r, budget)?);
            }
            v.push(inner);
        }
        Ok(v)
    }
    fn w_vec_vec_val<W: Write>(w: &mut W, v: &[Vec<Value>]) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for inner in v {
            t += w_vec_val(w, inner)?;
        }
        Ok(t)
    }
    fn r_vec_vec_val<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Vec<Vec<Value>>> {
        let n = r_len(r)?;
        budget.charge_elements::<Vec<Value>>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(r_vec_val(r, budget)?);
        }
        Ok(v)
    }
    fn w_vec_option_set_str<W: Write>(
        w: &mut W,
        v: &[Option<HashSet<String>>],
    ) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for opt in v {
            match opt {
                None => {
                    w.write_all(&[0u8])?;
                    t += 1;
                }
                Some(set) => {
                    w.write_all(&[1u8])?;
                    w.write_all(&(set.len() as u32).to_le_bytes())?;
                    t += 5;
                    for s in set {
                        t += w_str(w, s)?;
                    }
                }
            }
        }
        Ok(t)
    }
    fn r_vec_option_set_str<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Vec<Option<HashSet<String>>>> {
        let n = r_len(r)?;
        budget.charge_elements::<Option<HashSet<String>>>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            let tag = r_u8(r)?;
            if tag == 0 {
                v.push(None);
            } else {
                let m = r_len(r)?;
                // Hash-table buckets/control bytes, conservatively including rounding.
                let slots = m
                    .checked_mul(4)
                    .and_then(|n| n.checked_add(8))
                    .ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::OutOfMemory,
                            "spill decode allocation limit: hash capacity overflow",
                        )
                    })?;
                if m > 0 {
                    budget.charge_elements::<(String, u64)>(slots)?;
                }
                let mut set = HashSet::with_capacity(m);
                for _ in 0..m {
                    set.insert(r_str(r, budget)?);
                }
                v.push(Some(set));
            }
        }
        Ok(v)
    }
    fn r_len<R: Read>(r: &mut R) -> std::io::Result<usize> {
        let mut nb = [0u8; 4];
        r.read_exact(&mut nb)?;
        Ok(u32::from_le_bytes(nb) as usize)
    }

    fn w_sum_distinct_sets<W: Write>(
        w: &mut W,
        values: &[BTreeSet<CanonicalKey>],
    ) -> Result<usize, SpillError> {
        let length = |n| {
            u32::try_from(n).map_err(|_| {
                SpillError::Codec("SUM DISTINCT spill set exceeds length limit".into())
            })
        };
        w.write_all(&length(values.len())?.to_le_bytes())
            .map_err(SpillError::Io)?;
        let mut bytes = 4;
        for set in values {
            w.write_all(&length(set.len())?.to_le_bytes())
                .map_err(SpillError::Io)?;
            bytes += 4;
            for key in set {
                bytes += w_canonical_key(w, key)?;
            }
        }
        Ok(bytes)
    }

    fn r_sum_distinct_sets<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> Result<Vec<BTreeSet<CanonicalKey>>, SpillError> {
        use CanonicalKeyFamily::{Decimal, Integer, UnsignedInteger};
        let length = r_len(r).map_err(SpillError::Io)?;
        budget.charge_elements::<BTreeSet<CanonicalKey>>(length)?;
        let mut sets = Vec::with_capacity(length);
        for _ in 0..length {
            let size = r_len(r).map_err(SpillError::Io)?;
            if size != 0 {
                // Even a singleton allocates a root node. Also account for
                // partially filled descendant nodes and their child pointers.
                let slots = size
                    .checked_mul(4)
                    .and_then(|n| n.checked_add(12))
                    .ok_or_else(|| {
                        SpillError::Codec("SUM DISTINCT spill decode allocation overflow".into())
                    })?;
                budget.charge_elements::<CanonicalKey>(slots)?;
            }
            let mut set = BTreeSet::new();
            for _ in 0..size {
                let key = r_canonical_key(r, budget)?;
                if !matches!(
                    key,
                    CanonicalKey::Signed(Integer | Decimal, _)
                        | CanonicalKey::Unsigned(UnsignedInteger, _)
                        | CanonicalKey::Float(_)
                ) {
                    return Err(SpillError::Codec("invalid SUM DISTINCT spill key".into()));
                }
                set.insert(key);
            }
            sets.push(set);
        }
        Ok(sets)
    }

    // ── SpillCodec ───────────────────────────────────────────────────────────

    impl SpillCodec for GroupKeyPart {
        fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
            match self {
                GroupKeyPart::Canonical(key) => {
                    let mut t = w_u8(w, 0).map_err(SpillError::Io)?;
                    t += w_canonical_key(w, key)?;
                    Ok(t)
                }
                GroupKeyPart::Rendered(value) => {
                    let mut t = w_u8(w, 1).map_err(SpillError::Io)?;
                    t += w_str(w, value).map_err(SpillError::Io)?;
                    Ok(t)
                }
            }
        }

        fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
            Self::decode_with_budget(r, &mut SpillDecodeBudget::new(DEFAULT_SPILL_DECODE_BYTES))
        }
        fn decode_with_budget<R: Read>(
            r: &mut R,
            budget: &mut SpillDecodeBudget,
        ) -> Result<Option<Self>, SpillError> {
            let tag = match r_u8(r) {
                Ok(tag) => tag,
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
                Err(e) => return Err(SpillError::Io(e)),
            };
            match tag {
                0 => Ok(Some(GroupKeyPart::Canonical(r_canonical_key(r, budget)?))),
                1 => Ok(Some(GroupKeyPart::Rendered(
                    r_str(r, budget).map_err(SpillError::Io)?,
                ))),
                other => Err(SpillError::Codec(format!(
                    "unknown group key part tag {other}"
                ))),
            }
        }
    }

    impl SpillCodec for AggregateGroupKey {
        fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
            w.write_all(&(self.len() as u32).to_le_bytes())
                .map_err(SpillError::Io)?;
            let mut t = 4;
            for part in self {
                t += part.encode(w)?;
            }
            Ok(t)
        }

        fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
            Self::decode_with_budget(r, &mut SpillDecodeBudget::new(DEFAULT_SPILL_DECODE_BYTES))
        }
        fn decode_with_budget<R: Read>(
            r: &mut R,
            budget: &mut SpillDecodeBudget,
        ) -> Result<Option<Self>, SpillError> {
            let Some(nb) = read_spill_header(r)? else {
                return Ok(None);
            };
            let n = u32::from_le_bytes(nb) as usize;
            budget.charge_elements::<GroupKeyPart>(n)?;
            let mut parts = Vec::with_capacity(n);
            for _ in 0..n {
                let part = GroupKeyPart::decode_with_budget(r, budget)?
                    .ok_or_else(|| SpillError::Codec("truncated group key".to_string()))?;
                parts.push(part);
            }
            Ok(Some(parts))
        }
    }

    fn w_vec_option_bytes<W: Write, T>(
        w: &mut W,
        v: &[Option<T>],
        encode: impl Fn(&T) -> Vec<u8>,
    ) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for item in v {
            match item {
                None => t += w_u8(w, 0)?,
                Some(inner) => {
                    t += w_u8(w, 1)?;
                    let bytes = encode(inner);
                    w.write_all(&(bytes.len() as u32).to_le_bytes())?;
                    w.write_all(&bytes)?;
                    t += 4 + bytes.len();
                }
            }
        }
        Ok(t)
    }

    fn r_vec_option_bytes<R: Read, T>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
        decode: impl Fn(Vec<u8>) -> Option<T>,
    ) -> std::io::Result<Vec<Option<T>>> {
        let mut nb = [0u8; 4];
        r.read_exact(&mut nb)?;
        let n = u32::from_le_bytes(nb) as usize;
        budget.charge_elements::<Option<T>>(n)?;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            if r_u8(r)? == 0 {
                out.push(None);
            } else {
                let mut lb = [0u8; 4];
                r.read_exact(&mut lb)?;
                let len = u32::from_le_bytes(lb) as usize;
                budget.charge_bytes(len)?;
                let mut buf = vec![0u8; len];
                r.read_exact(&mut buf)?;
                let item = decode(buf).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "invalid spilled statistical sketch state",
                    )
                })?;
                out.push(Some(item));
            }
        }
        Ok(out)
    }

    fn w_vec_histogram_slots<W: Write>(
        w: &mut W,
        slots: &[reddb_engine::query::runtime::aggregation::HistogramSlotState],
    ) -> std::io::Result<usize> {
        use reddb_engine::query::runtime::aggregation::HistogramSlotState;
        let len_u32 = u32::try_from(slots.len()).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "histogram spill slot count exceeds u32",
            )
        })?;
        w.write_all(&len_u32.to_le_bytes())?;
        let mut total = 4usize;
        for slot in slots {
            match slot {
                HistogramSlotState::Empty => {
                    total += w_u8(w, 0)?;
                }
                HistogramSlotState::Configured(hist) => {
                    total += w_u8(w, 1)?;
                    let bytes = hist.encode_binary();
                    let blen = u32::try_from(bytes.len()).map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "histogram spill payload exceeds u32",
                        )
                    })?;
                    w.write_all(&blen.to_le_bytes())?;
                    w.write_all(&bytes)?;
                    total += 4 + bytes.len();
                }
                HistogramSlotState::Populated(hist) => {
                    total += w_u8(w, 2)?;
                    let bytes = hist.encode_binary();
                    let blen = u32::try_from(bytes.len()).map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "histogram spill payload exceeds u32",
                        )
                    })?;
                    w.write_all(&blen.to_le_bytes())?;
                    w.write_all(&bytes)?;
                    total += 4 + bytes.len();
                }
                HistogramSlotState::Failed(msg) => {
                    total += w_u8(w, 3)?;
                    let bytes = msg.as_bytes();
                    let blen = u32::try_from(bytes.len()).map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "histogram spill error exceeds u32",
                        )
                    })?;
                    w.write_all(&blen.to_le_bytes())?;
                    w.write_all(bytes)?;
                    total += 4 + bytes.len();
                }
            }
        }
        Ok(total)
    }

    fn r_vec_histogram_slots<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Vec<reddb_engine::query::runtime::aggregation::HistogramSlotState>> {
        use reddb_engine::query::runtime::aggregation::HistogramSlotState;
        use reddb_engine::query::runtime::histogram::ExplicitBucketHistogram;
        let n = r_len(r)?;
        budget.charge_elements::<HistogramSlotState>(n)?;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let tag = r_u8(r)?;
            match tag {
                0 => out.push(HistogramSlotState::Empty),
                1 | 2 => {
                    let len = r_len(r)?;
                    budget.charge_bytes(len)?;
                    let mut buf = vec![0u8; len];
                    r.read_exact(&mut buf)?;
                    let hist = ExplicitBucketHistogram::decode_binary(&buf).map_err(|err| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("invalid spilled histogram state: {err}"),
                        )
                    })?;
                    out.push(if tag == 1 {
                        HistogramSlotState::Configured(hist)
                    } else {
                        HistogramSlotState::Populated(hist)
                    });
                }
                3 => {
                    let len = r_len(r)?;
                    budget.charge_bytes(len)?;
                    let mut buf = vec![0u8; len];
                    r.read_exact(&mut buf)?;
                    let msg = String::from_utf8(buf).map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "invalid UTF-8 in spilled histogram error",
                        )
                    })?;
                    out.push(HistogramSlotState::Failed(msg));
                }
                _ => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("unknown spilled histogram slot tag: {tag}"),
                    ));
                }
            }
        }
        Ok(out)
    }

    impl SpillCodec for AggregateGroup {
        fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
            let mut t = 0;
            t += w_vec_val(w, &self.group_values).map_err(SpillError::Io)?;
            let s = &self.state;
            let (sums, sum_ints, sum_has_float) = s.spill_sums();
            t += w_u64(w, s.count).map_err(SpillError::Io)?;
            t += w_vec_f64(w, sums).map_err(SpillError::Io)?;
            t += w_vec_i128(w, sum_ints).map_err(SpillError::Io)?;
            t += w_vec_bool(w, sum_has_float).map_err(SpillError::Io)?;
            t += w_vec_u64(w, &s.sum_agg_counts).map_err(SpillError::Io)?;
            t += w_vec_f64(w, &s.sum_squares).map_err(SpillError::Io)?;
            t += w_vec_u64(w, &s.count_only).map_err(SpillError::Io)?;
            t += w_vec_option_val(w, &s.mins).map_err(SpillError::Io)?;
            t += w_vec_option_val(w, &s.maxs).map_err(SpillError::Io)?;
            t += w_vec_vec_f64(w, &s.all_values).map_err(SpillError::Io)?;
            t += w_vec_vec_str(w, &s.concat_values).map_err(SpillError::Io)?;
            t += w_vec_option_val(w, &s.first_values).map_err(SpillError::Io)?;
            t += w_vec_option_val(w, &s.last_values).map_err(SpillError::Io)?;
            t += w_vec_vec_val(w, &s.array_values).map_err(SpillError::Io)?;
            t += w_vec_option_set_str(w, &s.distinct_sets).map_err(SpillError::Io)?;
            t += w_sum_distinct_sets(w, &s.sum_distinct_values)?;
            t += w_vec_option_bytes(w, &s.approx_hlls, |hll| hll.as_bytes().to_vec())
                .map_err(SpillError::Io)?;
            t += w_vec_option_bytes(w, &s.merged_hlls, |hll| hll.as_bytes().to_vec())
                .map_err(SpillError::Io)?;
            t += w_vec_option_bytes(w, &s.approx_tdigests, |td| td.to_bytes())
                .map_err(SpillError::Io)?;
            t += w_vec_option_bytes(w, &s.merged_tdigests, |td| td.to_bytes())
                .map_err(SpillError::Io)?;
            t += w_vec_option_bytes(w, &s.approx_top_k, |tk| tk.to_bytes())
                .map_err(SpillError::Io)?;
            t += w_vec_histogram_slots(w, &s.histogram_states).map_err(SpillError::Io)?;
            t += w_vec_histogram_slots(w, &s.merged_histograms).map_err(SpillError::Io)?;
            Ok(t)
        }

        fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
            Self::decode_with_budget(r, &mut SpillDecodeBudget::new(DEFAULT_SPILL_DECODE_BYTES))
        }
        fn decode_with_budget<R: Read>(
            r: &mut R,
            budget: &mut SpillDecodeBudget,
        ) -> Result<Option<Self>, SpillError> {
            // Detect clean EOF on the first field's length prefix.
            let Some(nb) = read_spill_header(r)? else {
                return Ok(None);
            };
            let gv_n = u32::from_le_bytes(nb) as usize;
            budget.charge_elements::<Value>(gv_n)?;
            let mut group_values = Vec::with_capacity(gv_n);
            for _ in 0..gv_n {
                group_values.push(r_val(r, budget).map_err(SpillError::Io)?);
            }
            let mut state = SlottedAggState::with_spilled_sums(
                r_u64(r).map_err(SpillError::Io)?,
                r_vec_f64(r, budget).map_err(SpillError::Io)?,
                r_vec_i128(r, budget).map_err(SpillError::Io)?,
                r_vec_bool(r, budget).map_err(SpillError::Io)?,
            )
            .map_err(|msg| {
                SpillError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, msg))
            })?;
            state.sum_agg_counts = r_vec_u64(r, budget).map_err(SpillError::Io)?;
            state.sum_squares = r_vec_f64(r, budget).map_err(SpillError::Io)?;
            state.count_only = r_vec_u64(r, budget).map_err(SpillError::Io)?;
            state.mins = r_vec_option_val(r, budget).map_err(SpillError::Io)?;
            state.maxs = r_vec_option_val(r, budget).map_err(SpillError::Io)?;
            state.all_values = r_vec_vec_f64(r, budget).map_err(SpillError::Io)?;
            state.concat_values = r_vec_vec_str(r, budget).map_err(SpillError::Io)?;
            state.first_values = r_vec_option_val(r, budget).map_err(SpillError::Io)?;
            state.last_values = r_vec_option_val(r, budget).map_err(SpillError::Io)?;
            state.array_values = r_vec_vec_val(r, budget).map_err(SpillError::Io)?;
            state.distinct_sets = r_vec_option_set_str(r, budget).map_err(SpillError::Io)?;
            state.sum_distinct_values = r_sum_distinct_sets(r, budget)?;
            state.approx_hlls = r_vec_option_bytes(r, budget, |b| {
                reddb_engine::query::runtime::sketches::HyperLogLog::from_bytes(b)
            })
            .map_err(SpillError::Io)?;
            state.merged_hlls = r_vec_option_bytes(r, budget, |b| {
                reddb_engine::query::runtime::sketches::HyperLogLog::from_bytes(b)
            })
            .map_err(SpillError::Io)?;
            state.approx_tdigests = r_vec_option_bytes(r, budget, |b| {
                reddb_engine::query::runtime::sketches::TDigest::from_bytes(&b)
            })
            .map_err(SpillError::Io)?;
            state.merged_tdigests = r_vec_option_bytes(r, budget, |b| {
                reddb_engine::query::runtime::sketches::TDigest::from_bytes(&b)
            })
            .map_err(SpillError::Io)?;
            state.approx_top_k = r_vec_option_bytes(r, budget, |b| {
                reddb_engine::query::runtime::sketches::SpaceSavingTopK::from_bytes(&b)
            })
            .map_err(SpillError::Io)?;
            state.histogram_states = r_vec_histogram_slots(r, budget).map_err(SpillError::Io)?;
            state.merged_histograms = r_vec_histogram_slots(r, budget).map_err(SpillError::Io)?;
            Ok(Some(AggregateGroup {
                group_values,
                state,
            }))
        }
    }

    // ── Mergeable ────────────────────────────────────────────────────────────

    impl Mergeable for AggregateGroup {
        fn merge(&mut self, other: Self) {
            // group_values identical (same GROUP BY key) — keep self's copy.
            let s = &mut self.state;
            let o = other.state;
            s.merge_with_host(&super::NativeAggregateHost, o);
        }
    }
}

// ── Fast path — parallel single-column numeric GROUP BY ───────────────────
//
// Serves queries shaped as:
//   SELECT <col>, COUNT(*), AVG(<num_col>), SUM(<num_col>)
//   FROM <table> GROUP BY <col> [ORDER BY <col>]
// with no WHERE, HAVING, LIMIT, OFFSET, or extra projections.
//
// Wins three ways versus the generic loop in `execute_aggregate_query`:
//   1. No `Vec<Value>` / `Vec<GroupKeyPart>` allocation per row — each worker
//      groups by `SingleGroupKey` directly.
//   2. Numeric aggregate slots are plain Vec<f64>/Vec<u64>, not the full
//      general-purpose slotted state with spill codecs.
//   3. Segments are folded in parallel via `SegmentManager::fold_entities_parallel`.
//
// Returns `Ok(None)` when the query doesn't fit or runtime values need the
// generic key/value semantics.
#[derive(Clone, PartialEq, Eq, Hash)]
enum SingleGroupKey {
    Null,
    Bool(bool),
    Int(i64),
    BigInt(i64),
    UInt(u64),
    Uuid([u8; 16]),
    Text(std::sync::Arc<str>),
}

impl SingleGroupKey {
    #[inline]
    fn from_value(value: &Value) -> Option<Self> {
        match value {
            Value::Null => Some(Self::Null),
            Value::Boolean(b) => Some(Self::Bool(*b)),
            Value::Integer(n) => Some(Self::Int(*n)),
            Value::BigInt(n) => Some(Self::BigInt(*n)),
            Value::UnsignedInteger(n) => Some(Self::UInt(*n)),
            Value::Uuid(bytes) => Some(Self::Uuid(*bytes)),
            Value::Text(s) => Some(Self::Text(s.clone())),
            _ => None,
        }
    }

    #[inline]
    fn into_value(self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Bool(b) => Value::Boolean(b),
            Self::Int(n) => Value::Integer(n),
            Self::BigInt(n) => Value::BigInt(n),
            Self::UInt(n) => Value::UnsignedInteger(n),
            Self::Uuid(bytes) => Value::Uuid(bytes),
            Self::Text(s) => Value::text(s),
        }
    }
}

struct FastEntityAccessor {
    name: String,
    schema_idx: Option<u16>,
    fallback: super::filter_compiled::EntityFieldKind,
}

impl FastEntityAccessor {
    fn get_value<'a>(
        &'a self,
        entity: &'a crate::storage::unified::entity::UnifiedEntity,
    ) -> Option<std::borrow::Cow<'a, Value>> {
        if let Some(idx) = self.schema_idx {
            if let Some(row) = entity.data.as_row() {
                if row.named.is_none()
                    && row
                        .schema
                        .as_ref()
                        .and_then(|schema| schema.get(idx as usize))
                        .is_some_and(|name| name == &self.name)
                {
                    if let Some(value) = row.columns.get(idx as usize) {
                        return Some(std::borrow::Cow::Borrowed(value));
                    }
                }
            }
        }

        super::filter_compiled::resolve_kind(&self.fallback, entity)
    }
}

enum FastAggOutput {
    Group {
        output_name: String,
    },
    CountStar {
        output_name: String,
    },
    Sum {
        output_name: String,
        slot: usize,
        accessor: FastEntityAccessor,
    },
    Avg {
        output_name: String,
        slot: usize,
        accessor: FastEntityAccessor,
    },
}

impl FastAggOutput {
    fn output_name(&self) -> &str {
        match self {
            Self::Group { output_name }
            | Self::CountStar { output_name }
            | Self::Sum { output_name, .. }
            | Self::Avg { output_name, .. } => output_name,
        }
    }
}

const INLINE_NUMERIC_SLOTS: usize = 4;
const RADIX_AGG_BITS: u32 = 7;
const RADIX_AGG_PARTITIONS: usize = 1 << RADIX_AGG_BITS;
const RADIX_AGG_MIN_ROWS: usize = 65_536;
const SINGLE_SEG_DIRECT_GROUP_BY_DISABLE_ENV: &str = "REDDB_DISABLE_SINGLE_SEG_DIRECT_GROUP_BY";

#[cfg(test)]
thread_local! {
    static TEST_SINGLE_SEG_DIRECT_GROUP_BY_OVERRIDE: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
    static TEST_SINGLE_SEG_DIRECT_GROUP_BY_HITS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    static TEST_RADIX_GROUP_BY_HITS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
struct ScopedSingleSegDirectGroupByOverride {
    prev: Option<bool>,
}

#[cfg(test)]
impl ScopedSingleSegDirectGroupByOverride {
    fn force(enabled: bool) -> Self {
        let prev = TEST_SINGLE_SEG_DIRECT_GROUP_BY_OVERRIDE.with(|c| c.replace(Some(enabled)));
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for ScopedSingleSegDirectGroupByOverride {
    fn drop(&mut self) {
        TEST_SINGLE_SEG_DIRECT_GROUP_BY_OVERRIDE.with(|c| c.set(self.prev));
    }
}

#[cfg(test)]
fn reset_single_seg_group_by_route_counters() {
    TEST_SINGLE_SEG_DIRECT_GROUP_BY_HITS.with(|c| c.set(0));
    TEST_RADIX_GROUP_BY_HITS.with(|c| c.set(0));
}

#[cfg(test)]
fn single_seg_group_by_route_counters() -> (usize, usize) {
    (
        TEST_SINGLE_SEG_DIRECT_GROUP_BY_HITS.with(|c| c.get()),
        TEST_RADIX_GROUP_BY_HITS.with(|c| c.get()),
    )
}

#[inline]
fn parse_disable_single_seg_direct_group_by_flag(raw: Option<&str>) -> bool {
    raw.map(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
    .unwrap_or(false)
}

/// Returns `true` when single-segment resident `GROUP BY` queries should route
/// directly to the single-pass `FastSingleGroupTable` path instead of 2-stage
/// radix scatter/gather.
///
/// Active by default; set `REDDB_DISABLE_SINGLE_SEG_DIRECT_GROUP_BY=1` (or
/// `true`/`yes`/`on`) to disable for A/B validation or rollback.
#[inline]
fn single_seg_direct_group_by_enabled() -> bool {
    #[cfg(test)]
    if let Some(forced) = TEST_SINGLE_SEG_DIRECT_GROUP_BY_OVERRIDE.with(|c| c.get()) {
        return forced;
    }
    static DISABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    !*DISABLED.get_or_init(|| {
        let raw = std::env::var(SINGLE_SEG_DIRECT_GROUP_BY_DISABLE_ENV).ok();
        parse_disable_single_seg_direct_group_by_flag(raw.as_deref())
    })
}

/// Exact `i128` + `f64` inline numeric aggregate accumulator — avoids per-group
/// heap `Vec` allocations for the common case of <= 4 numeric aggregates
/// (`COUNT`, `SUM`, `AVG`), preserving exact `> 2^53` integers and floating-point
/// result types, and falling back to boxed vectors only when > 4 slots are needed.
struct FastNumericGroupState {
    rows: u64,
    sums: [f64; INLINE_NUMERIC_SLOTS],
    sum_ints: [i128; INLINE_NUMERIC_SLOTS],
    has_float: [bool; INLINE_NUMERIC_SLOTS],
    counts: [u64; INLINE_NUMERIC_SLOTS],
    extra: Option<Box<(Vec<f64>, Vec<i128>, Vec<bool>, Vec<u64>)>>,
}

impl FastNumericGroupState {
    #[inline]
    fn new(numeric_slots: usize) -> Self {
        let extra = if numeric_slots > INLINE_NUMERIC_SLOTS {
            let extra_len = numeric_slots - INLINE_NUMERIC_SLOTS;
            Some(Box::new((
                vec![0.0; extra_len],
                vec![0i128; extra_len],
                vec![false; extra_len],
                vec![0u64; extra_len],
            )))
        } else {
            None
        };
        Self {
            rows: 0,
            sums: [0.0; INLINE_NUMERIC_SLOTS],
            sum_ints: [0; INLINE_NUMERIC_SLOTS],
            has_float: [false; INLINE_NUMERIC_SLOTS],
            counts: [0; INLINE_NUMERIC_SLOTS],
            extra,
        }
    }

    #[inline]
    fn add_slot_value(&mut self, slot: usize, value: &Value) {
        if slot < INLINE_NUMERIC_SLOTS {
            if add_exact_sum_value(
                &mut self.sums[slot],
                &mut self.sum_ints[slot],
                &mut self.has_float[slot],
                value,
            )
            .is_some()
            {
                self.counts[slot] += 1;
            }
        } else if let Some(extra) = self.extra.as_mut() {
            let idx = slot - INLINE_NUMERIC_SLOTS;
            if idx < extra.0.len()
                && add_exact_sum_value(
                    &mut extra.0[idx],
                    &mut extra.1[idx],
                    &mut extra.2[idx],
                    value,
                )
                .is_some()
            {
                extra.3[idx] += 1;
            }
        }
    }

    #[inline]
    fn add_slot_int(&mut self, slot: usize, val: i128) {
        if slot < INLINE_NUMERIC_SLOTS {
            add_exact_sum_int(
                &mut self.sums[slot],
                &mut self.sum_ints[slot],
                &mut self.has_float[slot],
                val,
            );
            self.counts[slot] += 1;
        } else if let Some(extra) = self.extra.as_mut() {
            let idx = slot - INLINE_NUMERIC_SLOTS;
            if idx < extra.0.len() {
                add_exact_sum_int(&mut extra.0[idx], &mut extra.1[idx], &mut extra.2[idx], val);
                extra.3[idx] += 1;
            }
        }
    }

    #[inline]
    fn add_slot_float(&mut self, slot: usize, val: f64) {
        if slot < INLINE_NUMERIC_SLOTS {
            add_exact_sum_float(
                &mut self.sums[slot],
                self.sum_ints[slot],
                &mut self.has_float[slot],
                val,
            );
            self.counts[slot] += 1;
        } else if let Some(extra) = self.extra.as_mut() {
            let idx = slot - INLINE_NUMERIC_SLOTS;
            if idx < extra.0.len() {
                add_exact_sum_float(&mut extra.0[idx], extra.1[idx], &mut extra.2[idx], val);
                extra.3[idx] += 1;
            }
        }
    }

    #[inline]
    fn slot_exact_sum(&self, slot: usize) -> Value {
        if slot < INLINE_NUMERIC_SLOTS {
            if self.counts[slot] == 0 {
                Value::Null
            } else {
                exact_sum_to_value(self.sums[slot], self.sum_ints[slot], self.has_float[slot])
            }
        } else if let Some(extra) = self.extra.as_ref() {
            let idx = slot - INLINE_NUMERIC_SLOTS;
            if extra.3.get(idx).copied().unwrap_or(0) == 0 {
                Value::Null
            } else {
                exact_sum_to_value(extra.0[idx], extra.1[idx], extra.2[idx])
            }
        } else {
            Value::Null
        }
    }

    #[inline]
    fn slot_avg_value(&self, slot: usize) -> Value {
        if slot < INLINE_NUMERIC_SLOTS {
            let count = self.counts[slot];
            if count == 0 {
                Value::Null
            } else {
                let total = if self.has_float[slot] {
                    self.sums[slot]
                } else {
                    self.sum_ints[slot] as f64
                };
                Value::Float(total / count as f64)
            }
        } else if let Some(extra) = self.extra.as_ref() {
            let idx = slot - INLINE_NUMERIC_SLOTS;
            let count = extra.3.get(idx).copied().unwrap_or(0);
            if count == 0 {
                Value::Null
            } else {
                let total = if extra.2[idx] {
                    extra.0[idx]
                } else {
                    extra.1[idx] as f64
                };
                Value::Float(total / count as f64)
            }
        } else {
            Value::Null
        }
    }

    #[inline]
    fn merge(&mut self, other: Self) {
        self.rows += other.rows;
        for i in 0..INLINE_NUMERIC_SLOTS {
            merge_exact_sum(
                &mut self.sums[i],
                &mut self.sum_ints[i],
                &mut self.has_float[i],
                other.sums[i],
                other.sum_ints[i],
                other.has_float[i],
            );
            self.counts[i] += other.counts[i];
        }
        if let (Some(dst), Some(src)) = (self.extra.as_mut(), other.extra) {
            for idx in 0..dst.0.len().min(src.0.len()) {
                merge_exact_sum(
                    &mut dst.0[idx],
                    &mut dst.1[idx],
                    &mut dst.2[idx],
                    src.0[idx],
                    src.1[idx],
                    src.2[idx],
                );
                dst.3[idx] += src.3[idx];
            }
        }
    }
}

struct FastNumericGroupAccumulator {
    groups: crate::runtime::fast_hash::FastHashMap<SingleGroupKey, FastNumericGroupState>,
    unsupported_value: bool,
    scanned: u32,
}

/// Compact scatter entry for L1/L2 cache-resident radix-partitioned aggregation.
struct RadixAggEntry {
    key: SingleGroupKey,
    vals: [f64; INLINE_NUMERIC_SLOTS],
    int_vals: [i128; INLINE_NUMERIC_SLOTS],
    valid_mask: u8,
    float_mask: u8,
}

struct RadixScatterAccumulator {
    /// Per-partition chunk list so parallel fold merges do zero copies/hashing
    /// (just moving `Vec<RadixAggEntry>` chunk pointers).
    partitions: Vec<Vec<Vec<RadixAggEntry>>>,
    unsupported_value: bool,
    scanned: u32,
}

impl RadixScatterAccumulator {
    fn new() -> Self {
        Self {
            partitions: (0..RADIX_AGG_PARTITIONS).map(|_| Vec::new()).collect(),
            unsupported_value: false,
            scanned: 0,
        }
    }

    #[inline]
    fn push(&mut self, partition: usize, entry: RadixAggEntry) {
        let chunks = &mut self.partitions[partition];
        if chunks.is_empty() {
            chunks.push(Vec::with_capacity(64));
        }
        if let Some(buf) = chunks.last_mut() {
            buf.push(entry);
        }
    }

    fn merge(&mut self, other: Self) {
        self.unsupported_value |= other.unsupported_value;
        if self.unsupported_value {
            return;
        }
        for (dst, mut src) in self.partitions.iter_mut().zip(other.partitions) {
            dst.append(&mut src);
        }
    }
}

/// Resolve the live morsel-driven HTAP execution plan for `row_count` from the
/// attached [`crate::RedDBRuntime`]'s `HardwareEnvelope` + `HardwareGovernor`
/// (`M-12` / `M-14` Pillar 5).
///
/// Under `HardwareGreedMode::Yielding` or small scans (`< 8,192` rows) this
/// returns `workers = 1` so OLTP tail latency is never disturbed; under
/// `Balanced`/`Greedy` it scales smoothly across `effective_vcpus` (`1..=32`).
pub(super) fn resolve_htap_morsel_plan(
    db: &RedDB,
    row_count: usize,
) -> crate::utils::hardware_envelope::MorselExecutionPlan {
    if let Some(rt) = db.runtime.get().and_then(|weak| weak.upgrade()) {
        return rt
            .auto_tuning_plan()
            .morsel_execution_plan(row_count, rt.hardware_governor().mode());
    }
    let workers = crate::storage::query::batch::default_htap_workers();
    let plan = crate::utils::hardware_envelope::MorselExecutionPlan::new(
        workers,
        crate::utils::hardware_envelope::HTAP_DEFAULT_MORSEL_ROWS,
        crate::utils::hardware_envelope::HTAP_MIN_PARALLEL_ROWS,
    );
    if plan.should_parallelize(row_count) {
        plan
    } else {
        crate::utils::hardware_envelope::MorselExecutionPlan::single_threaded()
    }
}

#[cfg(test)]
thread_local! {
    static FAST_SINGLE_COL_NUMERIC_AGG_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn fast_single_col_numeric_agg_hits() -> u64 {
    FAST_SINGLE_COL_NUMERIC_AGG_HITS.with(std::cell::Cell::get)
}

#[derive(Clone, Copy)]
struct FastOrderByClause {
    schema_col_idx: usize,
    ascending: bool,
    nulls_first: bool,
}

#[derive(Clone)]
enum FastGroupOrderBy {
    None,
    GroupKey { ascending: bool, nulls_first: bool },
    Projected(Vec<FastOrderByClause>),
}

#[inline]
fn offset_limit_window(len: usize, offset: Option<u64>, limit: Option<u64>) -> (usize, usize) {
    let start = offset
        .map(|off| usize::try_from(off).unwrap_or(usize::MAX))
        .unwrap_or(0)
        .min(len);
    let remaining = len - start;
    let take = limit
        .map(|lim| usize::try_from(lim).unwrap_or(usize::MAX))
        .unwrap_or(remaining)
        .min(remaining);
    (start, start + take)
}

fn trim_vec_offset_limit<T>(items: &mut Vec<T>, offset: Option<u64>, limit: Option<u64>) {
    let (start, end) = offset_limit_window(items.len(), offset, limit);
    if start > 0 || end < items.len() {
        items.truncate(end);
        if start > 0 {
            items.drain(0..start);
        }
    }
}

fn sort_and_trim_fast_projected_rows(
    rows: &mut Vec<Vec<Value>>,
    clauses: &[FastOrderByClause],
    offset: Option<u64>,
    limit: Option<u64>,
) {
    if !clauses.is_empty() && rows.len() >= 2 {
        rows.sort_by(|left, right| {
            for clause in clauses {
                let ord =
                    reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed(
                        &Some,
                        left.get(clause.schema_col_idx),
                        right.get(clause.schema_col_idx),
                        clause.ascending,
                        clause.nulls_first,
                    );
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    trim_vec_offset_limit(rows, offset, limit);
}

fn try_execute_parallel_single_col_numeric_aggs(
    db: &RedDB,
    query: &TableQuery,
) -> RedDBResult<Option<UnifiedResult>> {
    let result = try_execute_parallel_single_col_numeric_aggs_inner(db, query)?;
    #[cfg(test)]
    if result.is_some() {
        FAST_SINGLE_COL_NUMERIC_AGG_HITS.with(|hits| hits.set(hits.get() + 1));
    }
    Ok(result)
}

fn try_execute_parallel_single_col_numeric_aggs_inner(
    db: &RedDB,
    query: &TableQuery,
) -> RedDBResult<Option<UnifiedResult>> {
    if query.limit_param.is_some()
        || query.offset_param.is_some()
        || query.distinct
        || !query.distinct_on.is_empty()
        || !query.grouping_sets.is_empty()
        || query.sessionize.is_some()
        || query.having.is_some()
        || query.having_expr.is_some()
        || query.expand.is_some()
    {
        return Ok(None);
    }
    let group_exprs = effective_table_group_by_exprs(query);
    if group_exprs.len() != 1 {
        return Ok(None);
    }
    let projections = effective_table_projections(query);
    if projections.len() < 2 {
        return Ok(None);
    }

    let group_col = match &group_exprs[0] {
        Expr::Column {
            field: FieldRef::TableColumn { column, .. },
            ..
        } => column.clone(),
        _ => return Ok(None),
    };

    let manager = db
        .store()
        .get_collection(query.table.as_str())
        .ok_or_else(|| RedDBError::NotFound(query.table.clone()))?;
    if db.collection_has_timed_visibility(query.table.as_str()) {
        return Ok(None);
    }
    let has_backing = manager.has_backing();

    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let schema_cols = manager.column_schema();
    let Some(conditions) = fast_integer_conditions(
        db,
        query,
        table_name,
        table_alias,
        schema_cols.as_deref().map(|cols| cols.as_slice()),
    ) else {
        return Ok(None);
    };

    let mut outputs = Vec::with_capacity(projections.len());
    let mut saw_group_projection = false;
    let mut saw_aggregate_projection = false;
    let mut numeric_slots = 0usize;
    for projection in &projections {
        if projection_matches_group_col(projection, &group_col) {
            saw_group_projection = true;
            outputs.push(FastAggOutput::Group {
                output_name: projection_name(projection),
            });
            continue;
        }

        let Some(output) = build_fast_numeric_agg_output(
            projection,
            table_name,
            table_alias,
            schema_cols.as_deref().map(|cols| cols.as_slice()),
            &mut numeric_slots,
        ) else {
            return Ok(None);
        };
        saw_aggregate_projection = true;
        outputs.push(output);
    }
    if !saw_group_projection || !saw_aggregate_projection {
        return Ok(None);
    }

    // Pre-build shared columnar output schema ONCE so Stage-2 workers can
    // materialize `UnifiedRecord::with_schema` directly in parallel when
    // no ORDER BY is requested.
    let mut schema_names: Vec<std::sync::Arc<str>> = Vec::with_capacity(outputs.len() + 1);
    let mut output_slots: Vec<usize> = Vec::with_capacity(outputs.len());
    for output in &outputs {
        let name = output.output_name();
        if let Some(pos) = schema_names
            .iter()
            .position(|existing| existing.as_ref() == name)
        {
            output_slots.push(pos);
        } else {
            output_slots.push(schema_names.len());
            schema_names.push(std::sync::Arc::from(name));
        }
    }
    let output_schema = std::sync::Arc::new(schema_names);
    let schema_len = output_schema.len();

    let Some(order_by) = fast_group_order_by(
        query,
        &group_col,
        table_name,
        table_alias,
        &outputs,
        &output_slots,
    ) else {
        return Ok(None);
    };

    let field = FieldRef::TableColumn {
        table: String::new(),
        column: group_col.clone(),
    };
    let Some(group_accessor) = build_fast_entity_accessor(
        &field,
        table_name,
        table_alias,
        schema_cols.as_deref().map(|cols| cols.as_slice()),
    ) else {
        return Ok(None);
    };

    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    cancel.check()?;
    let max_groups = crate::runtime::materialization_limit::max_materialized_rows(db)?;
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let hasher = crate::runtime::fast_hash::SeededFastBuildHasher::new();
    let morsel_plan = resolve_htap_morsel_plan(db, manager.count());
    // Single-segment resident collections (`!has_backing` with `<= 1` non-empty
    // resident segment) cannot fan out Stage-1 across multiple segments in
    // `scan_fold_parallel_mut`; routing them straight to the single-pass
    // `FastSingleGroupTable` avoids radix scatter allocations and OS thread
    // spawning while keeping multi-segment resident and paged/backed parallel
    // execution untouched.
    let single_seg_resident_direct = !has_backing
        && single_seg_direct_group_by_enabled()
        && manager.has_at_most_one_resident_segment();
    // Both radix finish paths spawn threads. Keep WASM, Yielding / small
    // scans (`morsel_plan.workers == 1`), and single-segment resident scans
    // strictly on the serial direct path.
    let use_radix = !cfg!(target_family = "wasm")
        && morsel_plan.workers > 1
        && numeric_slots <= INLINE_NUMERIC_SLOTS
        && manager.count() >= RADIX_AGG_MIN_ROWS
        && !single_seg_resident_direct;

    // Backed zero-allocation projected streaming fast path (`B-35c`):
    // Streams only the requested group + numeric columns straight out of pinned
    // B-tree leaf pages without materializing `RER2` frames, `UnifiedEntity`,
    // `HashMap`, or unused columns (e.g. 200B+ `payload`), while merging any
    // resident overlay rows and preserving exact MVCC, moderation, SSI, and
    // `ReadLimitExceeded` semantics.
    if has_backing {
        if numeric_slots > INLINE_NUMERIC_SLOTS
            || !matches!(
                group_accessor.fallback,
                super::filter_compiled::EntityFieldKind::RowField(_)
                    | super::filter_compiled::EntityFieldKind::RowFieldFast { .. }
            )
        {
            return Ok(None);
        }
        let mut agg_col_names = [""; reddb_engine::storage::entity_codec::MAX_PROJECTED_AGG_SLOTS];
        let mut agg_col_indices =
            [None; reddb_engine::storage::entity_codec::MAX_PROJECTED_AGG_SLOTS];
        let mut slot_is_float = [false; INLINE_NUMERIC_SLOTS];
        let contract = db.collection_contract(table_name);
        let mut agg_accessors: Vec<(usize, &FastEntityAccessor)> =
            Vec::with_capacity(numeric_slots);
        for output in &outputs {
            match output {
                FastAggOutput::Sum { slot, accessor, .. }
                | FastAggOutput::Avg { slot, accessor, .. } => {
                    if !matches!(
                        accessor.fallback,
                        super::filter_compiled::EntityFieldKind::RowField(_)
                            | super::filter_compiled::EntityFieldKind::RowFieldFast { .. }
                    ) {
                        return Ok(None);
                    }
                    agg_col_names[*slot] = accessor.name.as_str();
                    agg_col_indices[*slot] = accessor.schema_idx.map(usize::from);
                    if let Some(c) = contract.as_ref() {
                        if let Some(col) = c
                            .declared_columns
                            .iter()
                            .find(|col| col.name == accessor.name)
                        {
                            let dt = col.data_type.trim().to_ascii_lowercase();
                            if matches!(
                                dt.as_str(),
                                "float"
                                    | "double"
                                    | "real"
                                    | "float32"
                                    | "float64"
                                    | "double precision"
                                    | "decimal"
                                    | "numeric"
                            ) {
                                slot_is_float[*slot] = true;
                            }
                        }
                    }
                    agg_accessors.push((*slot, accessor));
                }
                FastAggOutput::Group { .. } | FastAggOutput::CountStar { .. } => {}
            }
        }
        // A condition on a summed column shares its slot, so the query also
        // shares the cached projection of the same query without a condition.
        let mut projected_slots = numeric_slots;
        let mut compared_slots = 0u8;
        let mut ranges = Vec::with_capacity(conditions.len());
        for condition in &conditions {
            let name = condition.accessor.name.as_str();
            let slot = match agg_col_names[..projected_slots]
                .iter()
                .position(|column| *column == name)
            {
                Some(slot) => slot,
                None if projected_slots < agg_col_names.len() => {
                    let slot = projected_slots;
                    agg_col_names[slot] = name;
                    agg_col_indices[slot] = condition.accessor.schema_idx.map(usize::from);
                    projected_slots += 1;
                    slot
                }
                None => return Ok(None),
            };
            compared_slots |= 1u8 << slot;
            ranges.push(crate::storage::elastic_projection::ProjectedRange {
                slot,
                low: condition.low,
                high: condition.high,
            });
        }
        let spec = reddb_engine::storage::entity_codec::GroupAggProjectionSpec {
            group_col_name: group_accessor.name.as_str(),
            group_col_idx: group_accessor.schema_idx.map(usize::from),
            agg_col_names,
            agg_col_indices,
            agg_slot_count: projected_slots,
            compared_slots,
            exact_slots: 0,
        };
        let budget_active = crate::runtime::function_budget::active();
        if budget_active {
            crate::runtime::function_budget::charge(0)?;
        }

        // B-71b: Existing covering BTREE ordered streaming aggregation.
        // Runs ahead of elastic/full projected scans ONLY when an existing
        // covering BTREE index exists (zero auto-index creation), every MVCC,
        // SSI, policy, TTL, masking, moderation, branch, and completeness proof
        // passes, and the cost gate + runtime prefix posting budget confirm
        // covering streaming beats elastic/hash.
        if ranges.is_empty()
            && numeric_slots <= crate::runtime::paged_btree_index::COVERING_BTREE_MAX_AGG_SLOTS
        {
            if let Some(rt) = db.runtime.get().and_then(|weak| weak.upgrade()) {
                if let Some(res) = try_execute_covering_btree_ordered_agg(
                    db,
                    &rt,
                    &manager,
                    snapshot.as_ref(),
                    query,
                    &group_col,
                    &outputs,
                    &output_slots,
                    &output_schema,
                    schema_len,
                    &order_by,
                    &agg_col_names[..numeric_slots],
                    max_groups,
                    budget_active,
                    &cancel,
                )? {
                    return Ok(Some(res));
                }
            }
        }

        // Stage 2 Elastic Journal-Repaired Narrow SQL Projection (`M-14`):
        // On repeated unfiltered backed GROUP BY queries when elastic memory is
        // enabled (`> 256 MiB`, non-Serverless, no RLS/masking/TTL/branch/tx-writes),
        // scans clean `64 B` cache-line rows out of shared `64 KiB` `ElasticTile`
        // slabs (parallel exact-`i128` fold when `>= 16k` rows on multi-core, or
        // tight linear serial scan) without touching `backing.source`, B-tree
        // leaves, or `RER2` decoding. Any miss, first observation, or pressure
        // freeze falls straight through to the exact projected reader below.
        if projected_slots <= crate::storage::elastic_projection::MAX_ELASTIC_AGG_SLOTS {
            if let Some(rt) = db.runtime.get().and_then(|weak| weak.upgrade()) {
                if !rt.is_rls_enabled(table_name) {
                    let proj_cache = std::sync::Arc::clone(&rt.inner.memory_accounting)
                        .elastic_sql_projections();
                    let req = crate::storage::elastic_projection::ElasticProjectionRequest {
                        collection: table_name,
                        group_col_name: group_accessor.name.as_str(),
                        group_col_idx: group_accessor.schema_idx.map(usize::from),
                        agg_col_names: &agg_col_names[..projected_slots],
                        agg_col_indices: &agg_col_indices[..projected_slots],
                        schema_fingerprint: crate::storage::elastic_projection::schema_fingerprint(
                            schema_cols.as_deref().map(|cols| cols.as_slice()),
                        ),
                        ddl_epoch: rt.ddl_epoch(),
                    };
                    let mut elastic_table = FastSingleGroupTable::new(
                        manager.count().min(max_groups).min(1024),
                        numeric_slots,
                        slot_is_float,
                        max_groups,
                        hasher,
                    );
                    let mut elastic_bail = false;
                    let mut elastic_scanned = 0u32;
                    match proj_cache.try_execute_backed_agg(
                        &manager,
                        snapshot.as_ref(),
                        &req,
                        numeric_slots,
                        &ranges,
                        morsel_plan.workers,
                        !budget_active,
                        max_groups,
                        &cancel,
                        |row| {
                            if budget_active {
                                crate::runtime::function_budget::charge(1)?;
                            }
                            if cancel.is_active() && (elastic_scanned & 255) == 0 {
                                cancel.check()?;
                            }
                            elastic_scanned = elastic_scanned.wrapping_add(1);
                            match crate::storage::elastic_projection::row_in_ranges(
                                &row.raw, &ranges,
                            ) {
                                Some(true) => {}
                                Some(false) => return Ok(true),
                                None => {
                                    elastic_bail = true;
                                    return Ok(false);
                                }
                            }
                            if !elastic_table.update_borrowed_group(
                                row.group_value,
                                &row.agg_f64,
                                numeric_slots,
                            )? {
                                elastic_bail = true;
                                return Ok(false);
                            }
                            Ok(true)
                        },
                    )? {
                        crate::storage::elastic_projection::ElasticProjectionScanOutcome::Handled(
                            Some(folded),
                        ) => {
                            let mut groups: Vec<(
                                SingleGroupKey,
                                crate::storage::elastic_projection::ElasticParallelIntGroupState,
                            )> = folded
                                .into_iter()
                                .map(|(k, st)| {
                                    let sk = match k {
                                        crate::storage::elastic_projection::ElasticFoldGroupKey::Null => SingleGroupKey::Null,
                                        crate::storage::elastic_projection::ElasticFoldGroupKey::Bool(b) => SingleGroupKey::Bool(b),
                                        crate::storage::elastic_projection::ElasticFoldGroupKey::Int(n) => SingleGroupKey::Int(n),
                                        crate::storage::elastic_projection::ElasticFoldGroupKey::BigInt(n) => SingleGroupKey::BigInt(n),
                                        crate::storage::elastic_projection::ElasticFoldGroupKey::UInt(u) => SingleGroupKey::UInt(u),
                                        crate::storage::elastic_projection::ElasticFoldGroupKey::Text(s) => SingleGroupKey::Text(s),
                                    };
                                    (sk, st)
                                })
                                .collect();
                            let build_elastic_values =
                                |key: SingleGroupKey,
                                 state: crate::storage::elastic_projection::ElasticParallelIntGroupState| {
                                    let mut group_val = Some(key.into_value());
                                    let mut values = vec![Value::Null; schema_len];
                                    for (output, &col_idx) in outputs.iter().zip(output_slots.iter())
                                    {
                                        values[col_idx] = match output {
                                            FastAggOutput::Group { .. } => group_val
                                                .take()
                                                .unwrap_or_else(|| values[col_idx].clone()),
                                            FastAggOutput::CountStar { .. } => {
                                                Value::Integer(state.rows as i64)
                                            }
                                            FastAggOutput::Sum { slot, .. } => {
                                                if state.counts[*slot] == 0 {
                                                    Value::Null
                                                } else if slot_is_float[*slot] {
                                                    Value::Float(state.sums[*slot] as f64)
                                                } else if let Ok(n) = i64::try_from(state.sums[*slot])
                                                {
                                                    Value::Integer(n)
                                                } else {
                                                    Value::Float(state.sums[*slot] as f64)
                                                }
                                            }
                                            FastAggOutput::Avg { slot, .. } => {
                                                let count = state.counts[*slot];
                                                if count == 0 {
                                                    Value::Null
                                                } else {
                                                    Value::Float(
                                                        state.sums[*slot] as f64 / count as f64,
                                                    )
                                                }
                                            }
                                        };
                                    }
                                    values
                                };
                            let records = match &order_by {
                                FastGroupOrderBy::None => {
                                    trim_vec_offset_limit(&mut groups, query.offset, query.limit);
                                    groups
                                        .into_iter()
                                        .map(|(key, state)| {
                                            UnifiedRecord::with_schema(
                                                std::sync::Arc::clone(&output_schema),
                                                build_elastic_values(key, state),
                                            )
                                        })
                                        .collect()
                                }
                                FastGroupOrderBy::GroupKey {
                                    ascending,
                                    nulls_first,
                                } => {
                                    groups.sort_by(|(left, _), (right, _)| {
                                        compare_single_group_key(
                                            left,
                                            right,
                                            *ascending,
                                            *nulls_first,
                                        )
                                    });
                                    trim_vec_offset_limit(&mut groups, query.offset, query.limit);
                                    groups
                                        .into_iter()
                                        .map(|(key, state)| {
                                            UnifiedRecord::with_schema(
                                                std::sync::Arc::clone(&output_schema),
                                                build_elastic_values(key, state),
                                            )
                                        })
                                        .collect()
                                }
                                FastGroupOrderBy::Projected(clauses) => {
                                    let mut rows: Vec<Vec<Value>> = groups
                                        .into_iter()
                                        .map(|(key, state)| build_elastic_values(key, state))
                                        .collect();
                                    sort_and_trim_fast_projected_rows(
                                        &mut rows,
                                        clauses,
                                        query.offset,
                                        query.limit,
                                    );
                                    rows.into_iter()
                                        .map(|values| {
                                            UnifiedRecord::with_schema(
                                                std::sync::Arc::clone(&output_schema),
                                                values,
                                            )
                                        })
                                        .collect()
                                }
                            };
                            return Ok(Some(UnifiedResult {
                                columns: outputs
                                    .iter()
                                    .map(|output| output.output_name().to_string())
                                    .collect(),
                                records,
                                stats: Default::default(),
                                pre_serialized_json: None,
                            }));
                        }
                        crate::storage::elastic_projection::ElasticProjectionScanOutcome::Handled(
                            None,
                        ) => {
                            if budget_active {
                                crate::runtime::function_budget::charge(0)?;
                            }
                            if !elastic_bail {
                                return Ok(Some(elastic_table.into_result(
                                    &outputs,
                                    &output_slots,
                                    &output_schema,
                                    schema_len,
                                    &order_by,
                                    query.offset,
                                    query.limit,
                                )));
                            }
                        }
                        crate::storage::elastic_projection::ElasticProjectionScanOutcome::Fallback => {}
                    }
                }
            }
        }

        let mut table = FastSingleGroupTable::new(
            manager.count().min(max_groups).min(1024),
            numeric_slots,
            slot_is_float,
            max_groups,
            hasher,
        );
        let mut bail = false;
        let mut abort_err: Option<RedDBError> = None;
        let mut scanned = 0u32;
        let scan_res = manager.try_scan_projected_for_group_agg(
            snapshot.as_ref(),
            usize::MAX,
            &spec,
            |item| {
                if budget_active {
                    if let Err(err) = crate::runtime::function_budget::charge(1) {
                        abort_err = Some(err);
                        return false;
                    }
                }
                if cancel.is_active() && (scanned & 255) == 0 {
                    if let Err(err) = cancel.check() {
                        abort_err = Some(err);
                        return false;
                    }
                }
                scanned = scanned.wrapping_add(1);
                match item {
                    reddb_engine::storage::manager::ProjectedGroupScanItem::Projected(row) => {
                        if !ranges
                            .iter()
                            .all(|range| range.admits_projected(row.agg_values[range.slot]))
                        {
                            return true;
                        }
                        match table.update_borrowed_group(
                            row.group_value,
                            &row.agg_values,
                            numeric_slots,
                        ) {
                            Ok(true) => true,
                            Ok(false) => {
                                bail = true;
                                false
                            }
                            Err(err) => {
                                abort_err = Some(err);
                                false
                            }
                        }
                    }
                    reddb_engine::storage::manager::ProjectedGroupScanItem::Entity(entity) => {
                        for condition in &conditions {
                            match condition.admits(entity) {
                                Some(true) => {}
                                Some(false) => return true,
                                None => {
                                    bail = true;
                                    return false;
                                }
                            }
                        }
                        let Some(group_val) = group_accessor.get_value(entity) else {
                            bail = true;
                            return false;
                        };
                        let mut agg_cows: [Option<std::borrow::Cow<'_, Value>>;
                            reddb_engine::storage::entity_codec::MAX_PROJECTED_AGG_SLOTS] =
                            Default::default();
                        for &(slot, accessor) in &agg_accessors {
                            agg_cows[slot] = accessor.get_value(entity);
                        }
                        let mut agg_refs =
                            [None; reddb_engine::storage::entity_codec::MAX_PROJECTED_AGG_SLOTS];
                        for (slot, val) in agg_cows.iter().enumerate().take(numeric_slots) {
                            agg_refs[slot] = val.as_deref();
                        }
                        match table.update_value_group_exact(
                            group_val.as_ref(),
                            &agg_refs,
                            numeric_slots,
                        ) {
                            Ok(true) => true,
                            Ok(false) => {
                                bail = true;
                                false
                            }
                            Err(err) => {
                                abort_err = Some(err);
                                false
                            }
                        }
                    }
                }
            },
        );
        if let Some(err) = abort_err {
            return Err(err);
        }
        scan_res.map_err(RedDBError::from)?;
        if budget_active {
            crate::runtime::function_budget::charge(0)?;
        }
        if bail {
            return Ok(None);
        }
        return Ok(Some(table.into_result(
            &outputs,
            &output_slots,
            &output_schema,
            schema_len,
            &order_by,
            query.offset,
            query.limit,
        )));
    }

    // Direct single-pass L1/L2-resident fast path for small/medium resident tables
    // (< 65,536 rows) and single-segment resident tables (`!has_backing` with
    // `<= 1` non-empty resident segment): avoids 2-stage radix scatter
    // allocations, OS thread spawning, and per-row Cow/Arc<str> clones, and
    // supports unordered, `ORDER BY group`, and projected `ORDER BY`.
    if !use_radix && numeric_slots <= INLINE_NUMERIC_SLOTS {
        if let (Some(row_schema_arc), Some(g_idx_u16)) =
            (schema_cols.as_ref(), group_accessor.schema_idx)
        {
            let g_idx = g_idx_u16 as usize;
            let row_schema_len = row_schema_arc.len();
            let mut agg_cols: Vec<(usize, usize)> = Vec::with_capacity(numeric_slots);
            let mut all_direct = true;
            for output in &outputs {
                match output {
                    FastAggOutput::Sum { slot, accessor, .. }
                    | FastAggOutput::Avg { slot, accessor, .. } => {
                        if let Some(ci) = accessor.schema_idx {
                            agg_cols.push((*slot, ci as usize));
                        } else {
                            all_direct = false;
                            break;
                        }
                    }
                    FastAggOutput::Group { .. } | FastAggOutput::CountStar { .. } => {}
                }
            }
            all_direct &= conditions
                .iter()
                .all(|condition| condition.accessor.schema_idx.is_some());
            if all_direct {
                let mut table = FastSingleGroupTable::new(
                    manager.count().min(max_groups).min(1024),
                    numeric_slots,
                    [false; INLINE_NUMERIC_SLOTS],
                    max_groups,
                    hasher,
                );
                let mut bail = false;
                let mut cancel_err: Option<RedDBError> = None;
                let mut limit_err: Option<RedDBError> = None;
                let mut scanned = 0u32;
                manager.scan_for_each(snapshot.as_ref(), |entity| {
                    if cancel.is_active() && (scanned & 255) == 0 {
                        if let Err(err) = cancel.check() {
                            cancel_err = Some(err);
                            return false;
                        }
                    }
                    scanned = scanned.wrapping_add(1);
                    let Some(row) = entity.data.as_row() else {
                        bail = true;
                        return false;
                    };
                    if row.named.is_some()
                        || row.columns.len() != row_schema_len
                        || !row
                            .schema
                            .as_ref()
                            .is_none_or(|s| std::sync::Arc::ptr_eq(s, row_schema_arc))
                    {
                        bail = true;
                        return false;
                    }
                    for condition in &conditions {
                        match condition.admits(entity) {
                            Some(true) => {}
                            Some(false) => return true,
                            None => {
                                bail = true;
                                return false;
                            }
                        }
                    }
                    let mut agg_refs =
                        [None; reddb_engine::storage::entity_codec::MAX_PROJECTED_AGG_SLOTS];
                    for &(slot, col_idx) in &agg_cols {
                        agg_refs[slot] = Some(&row.columns[col_idx]);
                    }
                    match table.update_value_group_exact(
                        &row.columns[g_idx],
                        &agg_refs,
                        numeric_slots,
                    ) {
                        Ok(true) => true,
                        Ok(false) => {
                            bail = true;
                            false
                        }
                        Err(err) => {
                            limit_err = Some(err);
                            false
                        }
                    }
                });
                if let Some(err) = cancel_err {
                    return Err(err);
                }
                if let Some(err) = limit_err {
                    return Err(err);
                }
                if !bail {
                    #[cfg(test)]
                    if single_seg_resident_direct {
                        TEST_SINGLE_SEG_DIRECT_GROUP_BY_HITS.with(|c| c.set(c.get() + 1));
                    }
                    return Ok(Some(table.into_result(
                        &outputs,
                        &output_slots,
                        &output_schema,
                        schema_len,
                        &order_by,
                        query.offset,
                        query.limit,
                    )));
                }
            }
        }
    }

    // The parallel paths below read every row and know no conditions.
    if !conditions.is_empty() {
        return Ok(None);
    }

    // When a tight `stream.executor.max_materialized_rows` ceiling is smaller
    // than the table size, yield to the streaming pushdown/generic executor so
    // group admission terminates immediately at `limit + 1` instead of scanning
    // all remaining rows in parallel first.
    if max_groups < manager.count() {
        return Ok(None);
    }

    if use_radix && matches!(order_by, FastGroupOrderBy::None) {
        #[cfg(test)]
        TEST_RADIX_GROUP_BY_HITS.with(|c| c.set(c.get() + 1));
        // Maor Kern L1/L2 cache-resident 2-stage radix-partitioned aggregation
        // with parallel Stage-2 columnar output materialization:
        // Stage 1: scatter compact entries sequentially into 128 L1-sized partitions.
        // Stage 2: each worker thread owns a disjoint slice of partitions, aggregates
        //          in one L1-hot FastHashMap (~18 KiB), and materializes columnar
        //          UnifiedRecords directly in parallel (zero intermediate Vec copy!).
        let cancelled_flag = std::sync::atomic::AtomicBool::new(false);
        let cancel_ref = &cancel;
        let cancelled_ref = &cancelled_flag;
        let scattered = manager.scan_fold_parallel_mut(
            snapshot.as_ref(),
            RadixScatterAccumulator::new,
            |local, entity| {
                if local.unsupported_value {
                    return;
                }
                if cancel_ref.is_active() {
                    local.scanned = local.scanned.wrapping_add(1);
                    if (local.scanned & 255) == 0
                        && (cancelled_ref.load(std::sync::atomic::Ordering::Acquire)
                            || cancel_ref.check().is_err())
                    {
                        cancelled_ref.store(true, std::sync::atomic::Ordering::Release);
                        local.unsupported_value = true;
                        return;
                    }
                }
                let Some(value_cow) = group_accessor.get_value(entity) else {
                    local.unsupported_value = true;
                    return;
                };
                let Some(key) = SingleGroupKey::from_value(value_cow.as_ref()) else {
                    local.unsupported_value = true;
                    return;
                };
                let hash = hasher.hash_val(&key);
                let partition = (hash >> (64 - RADIX_AGG_BITS)) as usize;
                let mut vals = [0.0f64; INLINE_NUMERIC_SLOTS];
                let mut int_vals = [0i128; INLINE_NUMERIC_SLOTS];
                let mut valid_mask = 0u8;
                let mut float_mask = 0u8;
                for output in &outputs {
                    match output {
                        FastAggOutput::Sum { slot, accessor, .. }
                        | FastAggOutput::Avg { slot, accessor, .. } => {
                            if let Some(v) = accessor.get_value(entity) {
                                match v.as_ref() {
                                    Value::Integer(n) | Value::BigInt(n) => {
                                        int_vals[*slot] = i128::from(*n);
                                        vals[*slot] = *n as f64;
                                        valid_mask |= 1u8 << *slot;
                                    }
                                    Value::UnsignedInteger(u) => {
                                        int_vals[*slot] = i128::from(*u);
                                        vals[*slot] = *u as f64;
                                        valid_mask |= 1u8 << *slot;
                                    }
                                    Value::Boolean(b) => {
                                        let n = i128::from(*b);
                                        int_vals[*slot] = n;
                                        vals[*slot] = n as f64;
                                        valid_mask |= 1u8 << *slot;
                                    }
                                    Value::Float(f) => {
                                        vals[*slot] = *f;
                                        valid_mask |= 1u8 << *slot;
                                        float_mask |= 1u8 << *slot;
                                    }
                                    Value::Decimal(raw) => {
                                        vals[*slot] = reddb_types::types::decimal_to_f64(*raw);
                                        valid_mask |= 1u8 << *slot;
                                        float_mask |= 1u8 << *slot;
                                    }
                                    _ => {}
                                }
                            }
                        }
                        FastAggOutput::Group { .. } | FastAggOutput::CountStar { .. } => {}
                    }
                }
                local.push(
                    partition,
                    RadixAggEntry {
                        key,
                        vals,
                        int_vals,
                        valid_mask,
                        float_mask,
                    },
                );
            },
            |mut a, b| {
                a.merge(b);
                a
            },
        );
        if cancelled_flag.load(std::sync::atomic::Ordering::Acquire) {
            cancel.check()?;
        }
        if scattered.unsupported_value {
            return Ok(None);
        }

        let partitions = scattered.partitions;
        let workers = morsel_plan.workers.clamp(1, RADIX_AGG_PARTITIONS);
        let next_part = std::sync::atomic::AtomicUsize::new(0);
        let outputs_ref = &outputs;
        let output_slots_ref = &output_slots;
        let output_schema_ref = &output_schema;
        let mut part_batches: Vec<Vec<UnifiedRecord>> = Vec::with_capacity(workers);
        let mut total_groups = 0usize;
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(workers);
            for _ in 0..workers {
                let next_part_ref = &next_part;
                let partitions_ref = &partitions;
                let handle = scope.spawn(move || {
                    let mut map = crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(
                        512, hasher,
                    );
                    let mut out = Vec::new();
                    loop {
                        if cancel_ref.is_active()
                            && (cancelled_ref.load(std::sync::atomic::Ordering::Acquire)
                                || cancel_ref.check().is_err())
                        {
                            cancelled_ref.store(true, std::sync::atomic::Ordering::Release);
                            return out;
                        }
                        let part_idx =
                            next_part_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if part_idx >= partitions_ref.len() {
                            break;
                        }
                        let part_chunks = &partitions_ref[part_idx];
                        let total_entries: usize = part_chunks.iter().map(Vec::len).sum();
                        if total_entries == 0 {
                            continue;
                        }
                        map.clear();
                        for chunk in part_chunks {
                            for entry in chunk {
                                let state = map
                                    .entry(entry.key.clone())
                                    .or_insert_with(|| FastNumericGroupState::new(numeric_slots));
                                state.rows += 1;
                                let mut mask = entry.valid_mask;
                                while mask != 0 {
                                    let slot = mask.trailing_zeros() as usize;
                                    if (entry.float_mask & (1u8 << slot)) != 0 {
                                        state.add_slot_float(slot, entry.vals[slot]);
                                    } else {
                                        state.add_slot_int(slot, entry.int_vals[slot]);
                                    }
                                    mask &= mask - 1;
                                }
                            }
                        }
                        out.reserve(map.len());
                        for (key, state) in map.drain() {
                            let mut group_val = Some(key.into_value());
                            let mut values = vec![Value::Null; schema_len];
                            for (output, &col_idx) in
                                outputs_ref.iter().zip(output_slots_ref.iter())
                            {
                                values[col_idx] = match output {
                                    FastAggOutput::Group { .. } => {
                                        group_val.take().unwrap_or_else(|| values[col_idx].clone())
                                    }
                                    FastAggOutput::CountStar { .. } => {
                                        Value::Integer(state.rows as i64)
                                    }
                                    FastAggOutput::Sum { slot, .. } => state.slot_exact_sum(*slot),
                                    FastAggOutput::Avg { slot, .. } => state.slot_avg_value(*slot),
                                };
                            }
                            out.push(UnifiedRecord::with_schema(
                                std::sync::Arc::clone(output_schema_ref),
                                values,
                            ));
                        }
                    }
                    out
                });
                handles.push(handle);
            }
            for handle in handles {
                if let Ok(part_out) = handle.join() {
                    total_groups += part_out.len();
                    part_batches.push(part_out);
                }
            }
        });
        if cancelled_flag.load(std::sync::atomic::Ordering::Acquire) {
            cancel.check()?;
        }

        crate::runtime::materialization_limit::guard(db, "aggregation", total_groups)?;
        let mut records = Vec::with_capacity(total_groups);
        for mut batch in part_batches {
            records.append(&mut batch);
        }
        trim_vec_offset_limit(&mut records, query.offset, query.limit);
        return Ok(Some(UnifiedResult {
            columns: outputs
                .iter()
                .map(|output| output.output_name().to_string())
                .collect(),
            records,
            stats: Default::default(),
            pre_serialized_json: None,
        }));
    }

    let mut groups: Vec<(SingleGroupKey, FastNumericGroupState)> = if use_radix {
        #[cfg(test)]
        TEST_RADIX_GROUP_BY_HITS.with(|c| c.set(c.get() + 1));
        // Maor Kern L1/L2 cache-resident radix-partitioned aggregation:
        // Stage 1 (consume): parallel workers scatter compact entries sequentially
        // into 256 radix partitions (zero random HashMap probes in DRAM, zero
        // giant HashMap merge).
        let cancelled_flag = std::sync::atomic::AtomicBool::new(false);
        let cancel_ref = &cancel;
        let cancelled_ref = &cancelled_flag;
        let scattered = manager.scan_fold_parallel_mut(
            snapshot.as_ref(),
            RadixScatterAccumulator::new,
            |local, entity| {
                if local.unsupported_value {
                    return;
                }
                if cancel_ref.is_active() {
                    local.scanned = local.scanned.wrapping_add(1);
                    if (local.scanned & 255) == 0
                        && (cancelled_ref.load(std::sync::atomic::Ordering::Acquire)
                            || cancel_ref.check().is_err())
                    {
                        cancelled_ref.store(true, std::sync::atomic::Ordering::Release);
                        local.unsupported_value = true;
                        return;
                    }
                }
                let Some(value_cow) = group_accessor.get_value(entity) else {
                    local.unsupported_value = true;
                    return;
                };
                let Some(key) = SingleGroupKey::from_value(value_cow.as_ref()) else {
                    local.unsupported_value = true;
                    return;
                };
                let hash = hasher.hash_val(&key);
                let partition = (hash >> (64 - RADIX_AGG_BITS)) as usize;
                let mut vals = [0.0f64; INLINE_NUMERIC_SLOTS];
                let mut int_vals = [0i128; INLINE_NUMERIC_SLOTS];
                let mut valid_mask = 0u8;
                let mut float_mask = 0u8;
                for output in &outputs {
                    match output {
                        FastAggOutput::Sum { slot, accessor, .. }
                        | FastAggOutput::Avg { slot, accessor, .. } => {
                            if let Some(v) = accessor.get_value(entity) {
                                match v.as_ref() {
                                    Value::Integer(n) | Value::BigInt(n) => {
                                        int_vals[*slot] = i128::from(*n);
                                        vals[*slot] = *n as f64;
                                        valid_mask |= 1u8 << *slot;
                                    }
                                    Value::UnsignedInteger(u) => {
                                        int_vals[*slot] = i128::from(*u);
                                        vals[*slot] = *u as f64;
                                        valid_mask |= 1u8 << *slot;
                                    }
                                    Value::Boolean(b) => {
                                        let n = i128::from(*b);
                                        int_vals[*slot] = n;
                                        vals[*slot] = n as f64;
                                        valid_mask |= 1u8 << *slot;
                                    }
                                    Value::Float(f) => {
                                        vals[*slot] = *f;
                                        valid_mask |= 1u8 << *slot;
                                        float_mask |= 1u8 << *slot;
                                    }
                                    Value::Decimal(raw) => {
                                        vals[*slot] = reddb_types::types::decimal_to_f64(*raw);
                                        valid_mask |= 1u8 << *slot;
                                        float_mask |= 1u8 << *slot;
                                    }
                                    _ => {}
                                }
                            }
                        }
                        FastAggOutput::Group { .. } | FastAggOutput::CountStar { .. } => {}
                    }
                }
                local.push(
                    partition,
                    RadixAggEntry {
                        key,
                        vals,
                        int_vals,
                        valid_mask,
                        float_mask,
                    },
                );
            },
            |mut a, b| {
                a.merge(b);
                a
            },
        );
        if cancelled_flag.load(std::sync::atomic::Ordering::Acquire) {
            cancel.check()?;
        }
        if scattered.unsupported_value {
            return Ok(None);
        }

        // Stage 2 (finish): work-stealing morsel aggregation across all
        // `effective_vcpus` (`1..=32`) using one L1/L2-hot FastHashMap per thread.
        let partitions = scattered.partitions;
        let workers = morsel_plan.workers.clamp(1, RADIX_AGG_PARTITIONS);
        let next_part = std::sync::atomic::AtomicUsize::new(0);
        let mut results = Vec::new();
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(workers);
            for _ in 0..workers {
                let next_part_ref = &next_part;
                let partitions_ref = &partitions;
                let handle = scope.spawn(move || {
                    let mut map = crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(
                        256, hasher,
                    );
                    let mut out = Vec::new();
                    loop {
                        if cancel_ref.is_active()
                            && (cancelled_ref.load(std::sync::atomic::Ordering::Acquire)
                                || cancel_ref.check().is_err())
                        {
                            cancelled_ref.store(true, std::sync::atomic::Ordering::Release);
                            return out;
                        }
                        let part_idx =
                            next_part_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if part_idx >= partitions_ref.len() {
                            break;
                        }
                        let part_chunks = &partitions_ref[part_idx];
                        let total_entries: usize = part_chunks.iter().map(Vec::len).sum();
                        if total_entries == 0 {
                            continue;
                        }
                        map.clear();
                        for chunk in part_chunks {
                            for entry in chunk {
                                let state = map
                                    .entry(entry.key.clone())
                                    .or_insert_with(|| FastNumericGroupState::new(numeric_slots));
                                state.rows += 1;
                                let mut mask = entry.valid_mask;
                                while mask != 0 {
                                    let slot = mask.trailing_zeros() as usize;
                                    if (entry.float_mask & (1u8 << slot)) != 0 {
                                        state.add_slot_float(slot, entry.vals[slot]);
                                    } else {
                                        state.add_slot_int(slot, entry.int_vals[slot]);
                                    }
                                    mask &= mask - 1;
                                }
                            }
                        }
                        out.reserve(map.len());
                        out.extend(map.drain());
                    }
                    out
                });
                handles.push(handle);
            }
            for handle in handles {
                if let Ok(mut part_out) = handle.join() {
                    results.append(&mut part_out);
                }
            }
        });
        if cancelled_flag.load(std::sync::atomic::Ordering::Acquire) {
            cancel.check()?;
        }
        results
    } else if morsel_plan.workers <= 1 || single_seg_resident_direct {
        // Stress-first governor guard (`M-12`): when `Yielding`, below the
        // `8,192`-row threshold, or scanning a single resident segment, stay
        // strictly single-threaded instead of waking the Rayon pool inside
        // `scan_fold_parallel_mut`.
        let mut local = FastNumericGroupAccumulator {
            groups: crate::runtime::fast_hash::FastHashMap::with_hasher(hasher),
            unsupported_value: false,
            scanned: 0,
        };
        let mut cancel_err: Option<RedDBError> = None;
        manager.scan_for_each(snapshot.as_ref(), |entity| {
            if cancel.is_active() {
                local.scanned = local.scanned.wrapping_add(1);
                if (local.scanned & 255) == 0 {
                    if let Err(err) = cancel.check() {
                        cancel_err = Some(err);
                        return false;
                    }
                }
            }
            let Some(value_cow) = group_accessor.get_value(entity) else {
                local.unsupported_value = true;
                return false;
            };
            let Some(key) = SingleGroupKey::from_value(value_cow.as_ref()) else {
                local.unsupported_value = true;
                return false;
            };
            let group = local
                .groups
                .entry(key)
                .or_insert_with(|| FastNumericGroupState::new(numeric_slots));
            group.rows += 1;

            for output in &outputs {
                match output {
                    FastAggOutput::Sum { slot, accessor, .. }
                    | FastAggOutput::Avg { slot, accessor, .. } => {
                        let Some(value) = accessor.get_value(entity) else {
                            continue;
                        };
                        group.add_slot_value(*slot, value.as_ref());
                    }
                    FastAggOutput::Group { .. } | FastAggOutput::CountStar { .. } => {}
                }
            }
            true
        });
        if let Some(err) = cancel_err {
            return Err(err);
        }
        if local.unsupported_value {
            return Ok(None);
        }
        local.groups.into_iter().collect()
    } else {
        let cancelled_flag = std::sync::atomic::AtomicBool::new(false);
        let cancel_ref = &cancel;
        let cancelled_ref = &cancelled_flag;
        let acc = manager.scan_fold_parallel_mut(
            snapshot.as_ref(),
            || FastNumericGroupAccumulator {
                groups: crate::runtime::fast_hash::FastHashMap::with_hasher(hasher),
                unsupported_value: false,
                scanned: 0,
            },
            |local, entity| {
                if local.unsupported_value {
                    return;
                }
                if cancel_ref.is_active() {
                    local.scanned = local.scanned.wrapping_add(1);
                    if (local.scanned & 255) == 0
                        && (cancelled_ref.load(std::sync::atomic::Ordering::Acquire)
                            || cancel_ref.check().is_err())
                    {
                        cancelled_ref.store(true, std::sync::atomic::Ordering::Release);
                        local.unsupported_value = true;
                        return;
                    }
                }
                let Some(value_cow) = group_accessor.get_value(entity) else {
                    local.unsupported_value = true;
                    return;
                };
                let Some(key) = SingleGroupKey::from_value(value_cow.as_ref()) else {
                    local.unsupported_value = true;
                    return;
                };
                let group = local
                    .groups
                    .entry(key)
                    .or_insert_with(|| FastNumericGroupState::new(numeric_slots));
                group.rows += 1;

                for output in &outputs {
                    match output {
                        FastAggOutput::Sum { slot, accessor, .. }
                        | FastAggOutput::Avg { slot, accessor, .. } => {
                            let Some(value) = accessor.get_value(entity) else {
                                continue;
                            };
                            group.add_slot_value(*slot, value.as_ref());
                        }
                        FastAggOutput::Group { .. } | FastAggOutput::CountStar { .. } => {}
                    }
                }
            },
            |mut a, b| {
                a.unsupported_value |= b.unsupported_value;
                for (key, state) in b.groups {
                    match a.groups.get_mut(&key) {
                        Some(existing) => existing.merge(state),
                        None => {
                            a.groups.insert(key, state);
                        }
                    }
                }
                a
            },
        );
        if cancelled_flag.load(std::sync::atomic::Ordering::Acquire) {
            cancel.check()?;
        }

        if acc.unsupported_value {
            return Ok(None);
        }
        acc.groups.into_iter().collect()
    };

    // Issue #769 — same materialization ceiling as the generic path,
    // enforced on the parallel single-column fast path before we
    // project or trim the per-group records.
    crate::runtime::materialization_limit::guard(db, "aggregation", groups.len())?;

    let build_row_values = |key: SingleGroupKey, state: FastNumericGroupState| {
        let mut group_value = Some(key.into_value());
        let mut values = vec![Value::Null; schema_len];
        for (output, &col_idx) in outputs.iter().zip(output_slots.iter()) {
            values[col_idx] = match output {
                FastAggOutput::Group { .. } => group_value
                    .take()
                    .unwrap_or_else(|| values[col_idx].clone()),
                FastAggOutput::CountStar { .. } => Value::Integer(state.rows as i64),
                FastAggOutput::Sum { slot, .. } => state.slot_exact_sum(*slot),
                FastAggOutput::Avg { slot, .. } => state.slot_avg_value(*slot),
            };
        }
        values
    };

    let records = match &order_by {
        FastGroupOrderBy::None => {
            trim_vec_offset_limit(&mut groups, query.offset, query.limit);
            groups
                .into_iter()
                .map(|(key, state)| {
                    UnifiedRecord::with_schema(
                        std::sync::Arc::clone(&output_schema),
                        build_row_values(key, state),
                    )
                })
                .collect()
        }
        FastGroupOrderBy::GroupKey {
            ascending,
            nulls_first,
        } => {
            groups.sort_by(|(left, _), (right, _)| {
                compare_single_group_key(left, right, *ascending, *nulls_first)
            });
            trim_vec_offset_limit(&mut groups, query.offset, query.limit);
            groups
                .into_iter()
                .map(|(key, state)| {
                    UnifiedRecord::with_schema(
                        std::sync::Arc::clone(&output_schema),
                        build_row_values(key, state),
                    )
                })
                .collect()
        }
        FastGroupOrderBy::Projected(clauses) => {
            let mut rows: Vec<Vec<Value>> = groups
                .into_iter()
                .map(|(key, state)| build_row_values(key, state))
                .collect();
            sort_and_trim_fast_projected_rows(&mut rows, clauses, query.offset, query.limit);
            rows.into_iter()
                .map(|values| {
                    UnifiedRecord::with_schema(std::sync::Arc::clone(&output_schema), values)
                })
                .collect()
        }
    };

    Ok(Some(UnifiedResult {
        columns: outputs
            .iter()
            .map(|output| output.output_name().to_string())
            .collect(),
        records,
        stats: Default::default(),
        pre_serialized_json: None,
    }))
}

fn covering_btree_query_allowed(
    db: &RedDB,
    rt: &crate::RedDBRuntime,
    snapshot: Option<&crate::runtime::impl_core::SnapshotContext>,
    query: &TableQuery,
    index_store: &IndexStore,
) -> bool {
    let table_name = query.table.as_str();
    // Strict safety proof gates: never bypass TTL, RLS, masking, moderation,
    // VCS branching, AS OF time-travel, SSI read-set tracking, active
    // transaction snapshots, or concurrent writers.
    !(query.as_of.is_some()
        || db.collection_has_timed_visibility(table_name)
        || rt.is_rls_enabled(table_name)
        || crate::runtime::masking::active_table_has_masking(table_name)
        || rt
            .collection_moderate_policy(table_name)
            .is_some_and(|p| p.sync_gate)
        || rt.vcs_is_versioned(table_name).unwrap_or(true)
        || !super::runtime_indexes_queryable(table_name, index_store)
        || index_store.indexed_mutation_active_for(table_name)
        || !index_store.await_insert_publications(table_name, snapshot.map(|ctx| &ctx.snapshot))
        || snapshot.is_some_and(|ctx| {
            ctx.branch.is_some()
                || ctx.serializable_reader.is_some()
                || !ctx.own_xids.is_empty()
                || ctx
                    .manager
                    .snapshot_hides_real_writers_of(&ctx.snapshot, table_name)
                || ctx.index_is_behind(table_name)
                || ctx
                    .manager
                    .real_writer_of_began_after(&ctx.snapshot, table_name)
        }))
}

#[allow(clippy::too_many_arguments)]
fn try_execute_covering_btree_ordered_agg(
    db: &RedDB,
    rt: &crate::RedDBRuntime,
    manager: &crate::storage::unified::SegmentManager,
    snapshot: Option<&crate::runtime::impl_core::SnapshotContext>,
    query: &TableQuery,
    group_col: &str,
    outputs: &[FastAggOutput],
    output_slots: &[usize],
    output_schema: &std::sync::Arc<Vec<std::sync::Arc<str>>>,
    schema_len: usize,
    order_by: &FastGroupOrderBy,
    agg_cols: &[&str],
    max_groups: usize,
    budget_active: bool,
    cancel: &crate::runtime::query_budget::QueryCancellationHandle,
) -> RedDBResult<Option<UnifiedResult>> {
    use crate::runtime::paged_btree_index::{
        record_covering_btree_skip, CoveringBtreeAggRequest, CoveringBtreeSkipReason,
    };

    let (ascending, nulls_first) = match order_by {
        FastGroupOrderBy::GroupKey {
            ascending,
            nulls_first,
        } => (*ascending, *nulls_first),
        _ => return Ok(None),
    };

    let table_name = query.table.as_str();
    let index_store = rt.index_store_ref();

    if !covering_btree_query_allowed(db, rt, snapshot, query, index_store) {
        record_covering_btree_skip(CoveringBtreeSkipReason::SafetyGate);
        return Ok(None);
    }

    let elastic_enabled = std::sync::Arc::clone(&rt.inner.memory_accounting)
        .elastic_slab_pool()
        .is_enabled();

    let req = CoveringBtreeAggRequest {
        table: table_name,
        group_col,
        agg_cols,
        ascending,
        nulls_first,
        offset: query.offset,
        limit: query.limit,
        max_groups,
        elastic_enabled,
        budget_active,
    };

    let Some(groups) = index_store.try_covering_btree_ordered_agg(rt, manager, &req, cancel)?
    else {
        return Ok(None);
    };

    if budget_active {
        crate::runtime::function_budget::charge(0)?;
    }

    let records = groups
        .into_iter()
        .map(|group| {
            let mut group_val = Some(group.key);
            let mut values = vec![Value::Null; schema_len];
            for (output, &col_idx) in outputs.iter().zip(output_slots.iter()) {
                values[col_idx] = match output {
                    FastAggOutput::Group { .. } => {
                        group_val.take().unwrap_or_else(|| values[col_idx].clone())
                    }
                    FastAggOutput::CountStar { .. } => Value::Integer(group.rows as i64),
                    FastAggOutput::Sum { slot, .. } => group.sums[*slot].clone(),
                    FastAggOutput::Avg { slot, .. } => group.avgs[*slot].clone(),
                };
            }
            UnifiedRecord::with_schema(std::sync::Arc::clone(output_schema), values)
        })
        .collect();

    Ok(Some(UnifiedResult {
        columns: outputs
            .iter()
            .map(|output| output.output_name().to_string())
            .collect(),
        records,
        stats: Default::default(),
        pre_serialized_json: None,
    }))
}

#[derive(Clone, Copy)]
enum SubtreeAggOutputKind {
    GroupKey,
    CountStar,
    CountCol,
    Sum,
    Avg,
    Min,
    Max,
}

enum SubtreeFilterShape {
    /// Leading-column inclusive range (`WHERE r BETWEEN lo AND hi` or `WHERE r = val`).
    SingleRange {
        col: String,
        low: Value,
        high: Value,
    },
    /// Compound prefix equality + inclusive range on column 1
    /// (`WHERE k = val AND v BETWEEN lo AND hi`).
    PrefixAndRange {
        prefix_col: String,
        prefix_val: Value,
        range_col: String,
        low: Value,
        high: Value,
    },
}

/// Extract either a closed inclusive single-column range (`SingleRange`) OR a
/// compound `(prefix_col = val) AND (range_col BETWEEN lo AND hi)` predicate
/// (`PrefixAndRange`) suitable for covering BTREE subtree range aggregation (`B-74b` / `B-74c`).
///
/// Fails closed (`None`) on any third column, strict inequality, `OR`/`NOT`/
/// `LIKE`/`IS NULL`, non-comparable bounds, or mixed canonical families.
fn extract_subtree_filter_shape(
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> Option<SubtreeFilterShape> {
    use reddb_rql::ast::CompareOp;

    let match_table_col = |field: &FieldRef| -> Option<String> {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if !table.is_empty() && table != table_name && table != table_alias {
            return None;
        }
        Some(column.clone())
    };

    // Flatten AND-conjuncts into per-column `(low, high, is_eq)` bounds.
    struct ColBound {
        col: String,
        low: Option<Value>,
        high: Option<Value>,
        exact_eq: Option<Value>,
    }

    fn merge_low(a: Option<Value>, b: Option<Value>) -> Option<Option<Value>> {
        match (a, b) {
            (None, other) | (other, None) => Some(other),
            (Some(x), Some(y)) => {
                let kx = reddb_types::value_to_canonical_key(&x)?;
                let ky = reddb_types::value_to_canonical_key(&y)?;
                if kx.family() != ky.family() {
                    return None;
                }
                Some(Some(if kx >= ky { x } else { y }))
            }
        }
    }

    fn merge_high(a: Option<Value>, b: Option<Value>) -> Option<Option<Value>> {
        match (a, b) {
            (None, other) | (other, None) => Some(other),
            (Some(x), Some(y)) => {
                let kx = reddb_types::value_to_canonical_key(&x)?;
                let ky = reddb_types::value_to_canonical_key(&y)?;
                if kx.family() != ky.family() {
                    return None;
                }
                Some(Some(if kx <= ky { x } else { y }))
            }
        }
    }

    fn collect_conjuncts(
        filter: &Filter,
        match_col: &impl Fn(&FieldRef) -> Option<String>,
        cols: &mut Vec<ColBound>,
    ) -> Option<()> {
        match filter {
            Filter::And(left, right) => {
                collect_conjuncts(left, match_col, cols)?;
                collect_conjuncts(right, match_col, cols)?;
                Some(())
            }
            Filter::Between { field, low, high } => {
                if matches!(low, Value::Null) || matches!(high, Value::Null) {
                    return None;
                }
                let col = match_col(field)?;
                if let Some(entry) = cols.iter_mut().find(|c| c.col == col) {
                    entry.low = merge_low(entry.low.take(), Some(low.clone()))?;
                    entry.high = merge_high(entry.high.take(), Some(high.clone()))?;
                    entry.exact_eq = None;
                } else {
                    if cols.len() >= 2 {
                        return None;
                    }
                    cols.push(ColBound {
                        col,
                        low: Some(low.clone()),
                        high: Some(high.clone()),
                        exact_eq: None,
                    });
                }
                Some(())
            }
            Filter::Compare { field, op, value } => {
                if matches!(value, Value::Null) {
                    return None;
                }
                let col = match_col(field)?;
                let (add_lo, add_hi, eq_val) = match op {
                    CompareOp::Ge => (Some(value.clone()), None, None),
                    CompareOp::Le => (None, Some(value.clone()), None),
                    CompareOp::Eq => (
                        Some(value.clone()),
                        Some(value.clone()),
                        Some(value.clone()),
                    ),
                    _ => return None,
                };
                if let Some(entry) = cols.iter_mut().find(|c| c.col == col) {
                    entry.low = merge_low(entry.low.take(), add_lo)?;
                    entry.high = merge_high(entry.high.take(), add_hi)?;
                    if eq_val.is_none() || entry.exact_eq.as_ref() != eq_val.as_ref() {
                        entry.exact_eq = None;
                    }
                } else {
                    if cols.len() >= 2 {
                        return None;
                    }
                    cols.push(ColBound {
                        col,
                        low: add_lo,
                        high: add_hi,
                        exact_eq: eq_val,
                    });
                }
                Some(())
            }
            _ => None,
        }
    }

    let mut cols: Vec<ColBound> = Vec::with_capacity(2);
    collect_conjuncts(filter, &match_table_col, &mut cols)?;
    match cols.len() {
        1 => {
            let only = cols.pop()?;
            Some(SubtreeFilterShape::SingleRange {
                col: only.col,
                low: only.low?,
                high: only.high?,
            })
        }
        2 => {
            let second = cols.pop()?;
            let first = cols.pop()?;
            // Exactly one column must be a point equality prefix (or if both are
            // equalities, prefer the first), and the other must have a closed
            // inclusive `[low, high]` range (to exclude NULLs cleanly).
            if let (Some(prefix_val), Some(low), Some(high)) = (
                first.exact_eq.clone(),
                second.low.clone(),
                second.high.clone(),
            ) {
                Some(SubtreeFilterShape::PrefixAndRange {
                    prefix_col: first.col,
                    prefix_val,
                    range_col: second.col,
                    low,
                    high,
                })
            } else if let (Some(prefix_val), Some(low), Some(high)) =
                (second.exact_eq, first.low, first.high)
            {
                Some(SubtreeFilterShape::PrefixAndRange {
                    prefix_col: second.col,
                    prefix_val,
                    range_col: first.col,
                    low,
                    high,
                })
            } else {
                None
            }
        }
        _ => None,
    }
}

fn declared_col_matches_bound_family(data_type: &str, value: &Value) -> bool {
    use reddb_types::CanonicalKeyFamily;
    let Some(key) = reddb_types::value_to_canonical_key(value) else {
        return false;
    };
    let dt = data_type.trim().to_ascii_lowercase();
    match key.family() {
        CanonicalKeyFamily::Integer => matches!(
            dt.as_str(),
            "int" | "integer" | "bigint" | "smallint" | "tinyint" | "int64" | "int32"
        ),
        CanonicalKeyFamily::UnsignedInteger => matches!(
            dt.as_str(),
            "uint" | "uint64" | "uint32" | "unsigned" | "unsigned integer"
        ),
        CanonicalKeyFamily::Float => matches!(
            dt.as_str(),
            "float" | "double" | "real" | "float32" | "float64" | "double precision"
        ),
        CanonicalKeyFamily::Text => matches!(dt.as_str(), "text" | "varchar" | "string" | "char"),
        _ => false,
    }
}

/// Extract a closed inclusive single-column range predicate (`BETWEEN`, `>= AND <=`,
/// or `=`) suitable for covering BTREE subtree range aggregation (`B-74b`).
///
/// Fails closed (`None`) on any compound predicate touching a second column,
/// strict inequality, `OR`/`NOT`/`LIKE`/`IS NULL`, non-comparable bounds, or
/// mixed canonical families.
fn extract_subtree_inclusive_range(
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> Option<(String, Option<Value>, Option<Value>)> {
    use reddb_rql::ast::CompareOp;

    let match_table_col = |field: &FieldRef| -> Option<String> {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if !table.is_empty() && table != table_name && table != table_alias {
            return None;
        }
        Some(column.clone())
    };

    match filter {
        Filter::Between { field, low, high } => {
            if matches!(low, Value::Null) || matches!(high, Value::Null) {
                return None;
            }
            let col = match_table_col(field)?;
            Some((col, Some(low.clone()), Some(high.clone())))
        }
        Filter::Compare { field, op, value } => {
            if matches!(value, Value::Null) {
                return None;
            }
            let col = match_table_col(field)?;
            match op {
                CompareOp::Ge => Some((col, Some(value.clone()), None)),
                CompareOp::Le => Some((col, None, Some(value.clone()))),
                CompareOp::Eq => Some((col, Some(value.clone()), Some(value.clone()))),
                _ => None,
            }
        }
        Filter::And(left, right) => {
            let (l_col, l_low, l_high) =
                extract_subtree_inclusive_range(left, table_name, table_alias)?;
            let (r_col, r_low, r_high) =
                extract_subtree_inclusive_range(right, table_name, table_alias)?;
            if l_col != r_col {
                return None;
            }
            let merged_low = match (l_low, r_low) {
                (None, other) | (other, None) => other,
                (Some(a), Some(b)) => {
                    let ka = reddb_types::value_to_canonical_key(&a)?;
                    let kb = reddb_types::value_to_canonical_key(&b)?;
                    if ka.family() != kb.family() {
                        return None;
                    }
                    Some(if ka >= kb { a } else { b })
                }
            };
            let merged_high = match (l_high, r_high) {
                (None, other) | (other, None) => other,
                (Some(a), Some(b)) => {
                    let ka = reddb_types::value_to_canonical_key(&a)?;
                    let kb = reddb_types::value_to_canonical_key(&b)?;
                    if ka.family() != kb.family() {
                        return None;
                    }
                    Some(if ka <= kb { a } else { b })
                }
            };
            Some((l_col, merged_low, merged_high))
        }
        _ => None,
    }
}

/// Opt-in SQL execution of ungrouped range numeric aggregates (`COUNT(*)`,
/// `COUNT(col)`, `SUM(col)`, `AVG(col)`, `MIN(col)`, `MAX(col)`) over an
/// EXISTING covering paged BTREE index using the pure in-RAM adjunct subtree
/// summary (`B-74b` / `B-74c`: supports both `WHERE r BETWEEN lo AND hi` and
/// compound `WHERE k = ? AND v BETWEEN lo AND hi`).
///
/// Strictly **default-OFF** (`REDDB_BTREE_SUBTREE_SUMMARY=1` opt-in). Never
/// creates indexes, never writes to disk, and fails closed to stock SQL
/// execution on any unsupported shape, active transaction, RLS/TTL/masking/
/// moderation/VCS/secret/snapshot policy, or summary fallback reason.
fn try_execute_btree_subtree_range_agg(
    db: &RedDB,
    query: &TableQuery,
    index_store: &IndexStore,
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<Option<UnifiedResult>> {
    use crate::runtime::paged_btree_index::{
        as_slices, btree_subtree_summary_enabled, encode_compound_prefix_range_bounds,
        encode_prefix_between_bounds,
        subtree_summary::{
            record_subtree_fallback, NumericOrderedValue, SubtreeFallbackReason,
            SubtreeSummaryConfig,
        },
        SubtreeRangeAggRequest,
    };
    use reddb_rql::ast::TableSource;

    if !btree_subtree_summary_enabled() {
        return Ok(None);
    }
    if exists.is_some()
        || !matches!(query.source, None | Some(TableSource::Name(_)))
        || query.as_of.is_some()
        || query.expand.is_some()
        || query.sessionize.is_some()
        || query.distinct
        || !query.distinct_on.is_empty()
        || !query.grouping_sets.is_empty()
        || query.limit_param.is_some()
        || query.offset_param.is_some()
        || query.limit == Some(0)
        || query.offset.is_some_and(|o| o > 0)
        || !query.order_by.is_empty()
        || !effective_table_group_by_exprs(query).is_empty()
        || effective_table_having_filter(query).is_some()
        || crate::runtime::function_budget::stored_function_active()
    {
        return Ok(None);
    }

    let Some(filter) = super::bound_table_filter(db, query) else {
        return Ok(None);
    };

    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let Some(contract) = db.collection_contract(table_name) else {
        return Ok(None);
    };
    if contract.declared_model != crate::catalog::CollectionModel::TABLE
        || contract.declared_columns.is_empty()
        || contract
            .declared_columns
            .iter()
            .any(|col| col.data_type.eq_ignore_ascii_case("secret"))
    {
        return Ok(None);
    }

    let Some(filter_shape) = extract_subtree_filter_shape(&filter, table_name, table_alias) else {
        return Ok(None);
    };

    let (prefix_col_opt, range_col, lower_owned, upper_owned) = match filter_shape {
        SubtreeFilterShape::SingleRange { col, low, high } => {
            let Some(decl) = contract.declared_columns.iter().find(|c| c.name == col) else {
                return Ok(None);
            };
            if !declared_col_matches_bound_family(&decl.data_type, &low)
                || !declared_col_matches_bound_family(&decl.data_type, &high)
            {
                return Ok(None);
            }
            let (Some(low_key), Some(high_key)) = (
                reddb_types::value_to_canonical_key(&low),
                reddb_types::value_to_canonical_key(&high),
            ) else {
                return Ok(None);
            };
            if low_key.family() != high_key.family() || low_key > high_key {
                return Ok(None);
            }
            let Some((lo, hi)) = encode_prefix_between_bounds(Some(&low), Some(&high)) else {
                return Ok(None);
            };
            (None, col, lo, hi)
        }
        SubtreeFilterShape::PrefixAndRange {
            prefix_col,
            prefix_val,
            range_col,
            low,
            high,
        } => {
            let Some(prefix_decl) = contract
                .declared_columns
                .iter()
                .find(|c| c.name == prefix_col)
            else {
                return Ok(None);
            };
            let Some(range_decl) = contract
                .declared_columns
                .iter()
                .find(|c| c.name == range_col)
            else {
                return Ok(None);
            };
            if !declared_col_matches_bound_family(&prefix_decl.data_type, &prefix_val)
                || !declared_col_matches_bound_family(&range_decl.data_type, &low)
                || !declared_col_matches_bound_family(&range_decl.data_type, &high)
            {
                return Ok(None);
            }
            let (Some(low_key), Some(high_key)) = (
                reddb_types::value_to_canonical_key(&low),
                reddb_types::value_to_canonical_key(&high),
            ) else {
                return Ok(None);
            };
            if low_key.family() != high_key.family() || low_key > high_key {
                return Ok(None);
            }
            let Some((lo, hi)) =
                encode_compound_prefix_range_bounds(&prefix_val, Some(&low), Some(&high))
            else {
                return Ok(None);
            };
            (Some(prefix_col), range_col, lo, hi)
        }
    };

    let projections = effective_table_projections(query);
    if projections.is_empty() {
        return Ok(None);
    }
    let mut outputs: Vec<(String, SubtreeAggOutputKind)> = Vec::with_capacity(projections.len());
    let mut agg_col: Option<String> = None;
    let mut need_sum = false;
    let mut need_extremes = false;
    for projection in &projections {
        let Projection::Function(func, args) = projection else {
            return Ok(None);
        };
        if aggregate_filter_projection(args).is_some() {
            return Ok(None);
        }
        let func_name = base_function_name(func);
        let Some(col_key) = aggregate_argument_key(args) else {
            return Ok(None);
        };
        let output_name = aggregate_output_name(projection, func_name, &col_key);
        let kind = match func_name {
            "COUNT" if projection_is_count_star(args) => SubtreeAggOutputKind::CountStar,
            "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" => {
                let Some((field, col_name)) = projection_simple_field_arg(args) else {
                    return Ok(None);
                };
                if let FieldRef::TableColumn { table, .. } = &field {
                    if !table.is_empty() && table != table_name && table != table_alias {
                        return Ok(None);
                    }
                }
                if !contract
                    .declared_columns
                    .iter()
                    .any(|col| col.name == col_name)
                {
                    return Ok(None);
                }
                if let Some(existing) = agg_col.as_deref() {
                    if existing != col_name {
                        return Ok(None);
                    }
                } else {
                    agg_col = Some(col_name);
                }
                match func_name {
                    "COUNT" => SubtreeAggOutputKind::CountCol,
                    "SUM" => {
                        need_sum = true;
                        SubtreeAggOutputKind::Sum
                    }
                    "AVG" => {
                        need_sum = true;
                        SubtreeAggOutputKind::Avg
                    }
                    "MIN" => {
                        need_extremes = true;
                        SubtreeAggOutputKind::Min
                    }
                    "MAX" => {
                        need_extremes = true;
                        SubtreeAggOutputKind::Max
                    }
                    _ => return Ok(None),
                }
            }
            _ => return Ok(None),
        };
        outputs.push((output_name, kind));
    }

    // Strict safety proof gates: never bypass TTL, RLS, masking, moderation,
    // VCS versioning, AS OF, SSI read-set tracking, active transactions, or
    // concurrent writers.
    if crate::runtime::masking::active_table_has_masking(table_name)
        || db.collection_has_timed_visibility(table_name)
    {
        return Ok(None);
    }
    let Some(rt) = db.runtime.get().and_then(|weak| weak.upgrade()) else {
        return Ok(None);
    };
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    if rt.current_xid().is_some()
        || rt.inner.transaction_state.has_active_transactions()
        || index_store.indexed_mutation_active_for(table_name)
    {
        record_subtree_fallback(SubtreeFallbackReason::ActiveTransaction);
        return Ok(None);
    }
    if rt.is_rls_enabled(table_name)
        || rt
            .collection_moderate_policy(table_name)
            .is_some_and(|p| p.sync_gate)
        || rt.vcs_is_versioned(table_name).unwrap_or(true)
        || !super::runtime_indexes_queryable(table_name, index_store)
        || !index_store
            .await_insert_publications(table_name, snapshot.as_ref().map(|ctx| &ctx.snapshot))
        || snapshot.as_ref().is_some_and(|ctx| {
            ctx.branch.is_some()
                || ctx.serializable_reader.is_some()
                || !ctx.own_xids.is_empty()
                || ctx
                    .manager
                    .snapshot_hides_real_writers_of(&ctx.snapshot, table_name)
                || ctx.index_is_behind(table_name)
                || ctx
                    .manager
                    .real_writer_of_began_after(&ctx.snapshot, table_name)
        })
    {
        return Ok(None);
    }

    let agg_col_name = agg_col.as_deref().unwrap_or(range_col.as_str());
    let req = SubtreeRangeAggRequest {
        table: table_name,
        index_name: None,
        prefix_col: prefix_col_opt.as_deref(),
        range_col: Some(range_col.as_str()),
        agg_col: agg_col_name,
        lower: as_slices(&lower_owned),
        upper: as_slices(&upper_owned),
        need_extremes,
        need_sum,
        config: SubtreeSummaryConfig::default(),
    };

    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    cancel.check()?;

    let Ok(res) = index_store.paged_btree_subtree_range_agg(&rt, &req, &cancel)? else {
        return Ok(None);
    };
    if !res.telemetry.used_summary {
        return Ok(None);
    }
    #[cfg(test)]
    crate::runtime::paged_btree_index::record_last_subtree_agg_telemetry(res.telemetry);

    let mut schema_names: Vec<std::sync::Arc<str>> = Vec::with_capacity(outputs.len());
    let mut output_slots: Vec<usize> = Vec::with_capacity(outputs.len());
    for (name, _) in &outputs {
        if let Some(pos) = schema_names
            .iter()
            .position(|existing| existing.as_ref() == name.as_str())
        {
            output_slots.push(pos);
        } else {
            output_slots.push(schema_names.len());
            schema_names.push(std::sync::Arc::from(name.as_str()));
        }
    }
    let output_schema = std::sync::Arc::new(schema_names);
    let mut values = vec![Value::Null; output_schema.len()];
    for ((_, kind), &slot) in outputs.iter().zip(output_slots.iter()) {
        values[slot] = match kind {
            SubtreeAggOutputKind::GroupKey => Value::Null,
            SubtreeAggOutputKind::CountStar => Value::Integer(res.summary.count as i64),
            SubtreeAggOutputKind::CountCol => Value::Integer(res.summary.non_null_count as i64),
            SubtreeAggOutputKind::Sum => {
                if res.summary.non_null_count == 0 {
                    Value::Null
                } else {
                    res.summary.sum.to_value()
                }
            }
            SubtreeAggOutputKind::Avg => res.summary.avg().map_or(Value::Null, Value::Float),
            SubtreeAggOutputKind::Min => res
                .summary
                .min
                .map_or(Value::Null, NumericOrderedValue::to_value),
            SubtreeAggOutputKind::Max => res
                .summary
                .max
                .map_or(Value::Null, NumericOrderedValue::to_value),
        };
    }

    Ok(Some(UnifiedResult {
        columns: outputs.into_iter().map(|(name, _)| name).collect(),
        records: vec![UnifiedRecord::with_schema(output_schema, values)],
        stats: Default::default(),
        pre_serialized_json: None,
    }))
}

/// Opt-in SQL execution of grouped `GROUP BY k` numeric aggregates (with
/// optional `WHERE v BETWEEN lo AND hi`, `ORDER BY k [ASC|DESC]`, `LIMIT`, and
/// `OFFSET`) over an EXISTING covering `(k, v)` paged BTREE index using the
/// pure in-RAM adjunct subtree summary (`B-74c`).
///
/// Strictly **default-OFF** (`REDDB_BTREE_SUBTREE_SUMMARY=1` opt-in). Never
/// creates indexes, never writes to disk, skips interior leaves of large groups
/// while cleanly bypassing `<= 2`-leaf small groups, and fails closed to stock
/// SQL execution on any unsupported shape or safety gate.
fn try_execute_btree_subtree_grouped_agg(
    db: &RedDB,
    query: &TableQuery,
    index_store: &IndexStore,
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<Option<UnifiedResult>> {
    use crate::runtime::paged_btree_index::{
        btree_subtree_summary_enabled, encode_single_bound,
        subtree_summary::{
            record_subtree_fallback, NumericOrderedValue, SubtreeFallbackReason,
            SubtreeSummaryConfig,
        },
        SubtreeGroupedAggRequest,
    };
    use reddb_rql::ast::TableSource;

    if !btree_subtree_summary_enabled() {
        return Ok(None);
    }
    if exists.is_some()
        || !matches!(query.source, None | Some(TableSource::Name(_)))
        || query.as_of.is_some()
        || query.expand.is_some()
        || query.sessionize.is_some()
        || query.distinct
        || !query.distinct_on.is_empty()
        || !query.grouping_sets.is_empty()
        || query.limit_param.is_some()
        || query.offset_param.is_some()
        || effective_table_having_filter(query).is_some()
        || crate::runtime::function_budget::stored_function_active()
    {
        return Ok(None);
    }

    let group_exprs = effective_table_group_by_exprs(query);
    if group_exprs.len() != 1 {
        return Ok(None);
    }
    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let group_col = match &group_exprs[0] {
        Expr::Column {
            field: FieldRef::TableColumn { table, column },
            ..
        } if table.is_empty() || table == table_name || table == table_alias => column.clone(),
        _ => return Ok(None),
    };

    let Some(contract) = db.collection_contract(table_name) else {
        return Ok(None);
    };
    if contract.declared_model != crate::catalog::CollectionModel::TABLE
        || contract.declared_columns.is_empty()
        || contract
            .declared_columns
            .iter()
            .any(|col| col.data_type.eq_ignore_ascii_case("secret"))
        || !contract
            .declared_columns
            .iter()
            .any(|col| col.name == group_col)
    {
        return Ok(None);
    }

    // Optional `WHERE v BETWEEN lo AND hi` on column 1 of `(k, v)`.
    let (range_col_opt, v_range_owned): (Option<String>, Option<(Vec<u8>, Vec<u8>)>) =
        if let Some(filter) = super::bound_table_filter(db, query) {
            let Some((r_col, Some(low_val), Some(high_val))) =
                extract_subtree_inclusive_range(&filter, table_name, table_alias)
            else {
                return Ok(None);
            };
            if r_col == group_col {
                return Ok(None);
            }
            let Some(range_decl) = contract.declared_columns.iter().find(|c| c.name == r_col)
            else {
                return Ok(None);
            };
            if !declared_col_matches_bound_family(&range_decl.data_type, &low_val)
                || !declared_col_matches_bound_family(&range_decl.data_type, &high_val)
            {
                return Ok(None);
            }
            let (Some(low_key), Some(high_key)) = (
                reddb_types::value_to_canonical_key(&low_val),
                reddb_types::value_to_canonical_key(&high_val),
            ) else {
                return Ok(None);
            };
            if low_key.family() != high_key.family() || low_key > high_key {
                return Ok(None);
            }
            let (Some(lo_bytes), Some(hi_bytes)) = (
                encode_single_bound(&low_val),
                encode_single_bound(&high_val),
            ) else {
                return Ok(None);
            };
            (Some(r_col), Some((lo_bytes, hi_bytes)))
        } else {
            (None, None)
        };

    let projections = effective_table_projections(query);
    if projections.is_empty() {
        return Ok(None);
    }
    let mut outputs: Vec<(String, SubtreeAggOutputKind)> = Vec::with_capacity(projections.len());
    let mut agg_col: Option<String> = None;
    let mut group_aliases: Vec<String> = Vec::new();
    let mut saw_agg = false;
    let mut need_sum = false;
    let mut need_extremes = false;

    for projection in &projections {
        if projection_matches_group_col(projection, &group_col) {
            let out_name = projection_name(projection);
            group_aliases.push(out_name.clone());
            outputs.push((out_name, SubtreeAggOutputKind::GroupKey));
            continue;
        }
        let Projection::Function(func, args) = projection else {
            return Ok(None);
        };
        if aggregate_filter_projection(args).is_some() {
            return Ok(None);
        }
        let func_name = base_function_name(func);
        let Some(col_key) = aggregate_argument_key(args) else {
            return Ok(None);
        };
        let output_name = aggregate_output_name(projection, func_name, &col_key);
        let kind = match func_name {
            "COUNT" if projection_is_count_star(args) => SubtreeAggOutputKind::CountStar,
            "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" => {
                let Some((field, col_name)) = projection_simple_field_arg(args) else {
                    return Ok(None);
                };
                if let FieldRef::TableColumn { table, .. } = &field {
                    if !table.is_empty() && table != table_name && table != table_alias {
                        return Ok(None);
                    }
                }
                if !contract
                    .declared_columns
                    .iter()
                    .any(|col| col.name == col_name)
                {
                    return Ok(None);
                }
                if let Some(existing) = agg_col.as_deref() {
                    if existing != col_name {
                        return Ok(None);
                    }
                } else {
                    agg_col = Some(col_name);
                }
                match func_name {
                    "COUNT" => SubtreeAggOutputKind::CountCol,
                    "SUM" => {
                        need_sum = true;
                        SubtreeAggOutputKind::Sum
                    }
                    "AVG" => {
                        need_sum = true;
                        SubtreeAggOutputKind::Avg
                    }
                    "MIN" => {
                        need_extremes = true;
                        SubtreeAggOutputKind::Min
                    }
                    "MAX" => {
                        need_extremes = true;
                        SubtreeAggOutputKind::Max
                    }
                    _ => return Ok(None),
                }
            }
            _ => return Ok(None),
        };
        saw_agg = true;
        outputs.push((output_name, kind));
    }
    if !saw_agg {
        return Ok(None);
    }

    // Validate optional `ORDER BY` (empty or single clause on `group_col` / alias).
    let (ascending, nulls_first) = if query.order_by.is_empty() {
        (true, true)
    } else if query.order_by.len() == 1 {
        let clause = &query.order_by[0];
        let matches_group = match &clause.expr {
            Some(Expr::Column {
                field: FieldRef::TableColumn { table, column },
                ..
            }) => {
                (table.is_empty() || table == table_name || table == table_alias)
                    && (column == &group_col
                        || (table.is_empty() && group_aliases.iter().any(|a| a == column)))
            }
            None => match &clause.field {
                FieldRef::TableColumn { table, column } => {
                    (table.is_empty() || table == table_name || table == table_alias)
                        && (column == &group_col
                            || (table.is_empty() && group_aliases.iter().any(|a| a == column)))
                }
                _ => false,
            },
            Some(_) => false,
        };
        if !matches_group {
            return Ok(None);
        }
        (clause.ascending, clause.nulls_first)
    } else {
        return Ok(None);
    };

    // Strict safety proof gates: never bypass TTL, RLS, masking, moderation,
    // VCS versioning, AS OF, SSI read-set tracking, active transactions, or
    // concurrent writers.
    if crate::runtime::masking::active_table_has_masking(table_name)
        || db.collection_has_timed_visibility(table_name)
    {
        return Ok(None);
    }
    let Some(rt) = db.runtime.get().and_then(|weak| weak.upgrade()) else {
        return Ok(None);
    };
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    if rt.current_xid().is_some()
        || rt.inner.transaction_state.has_active_transactions()
        || index_store.indexed_mutation_active_for(table_name)
    {
        record_subtree_fallback(SubtreeFallbackReason::ActiveTransaction);
        return Ok(None);
    }
    if rt.is_rls_enabled(table_name)
        || rt
            .collection_moderate_policy(table_name)
            .is_some_and(|p| p.sync_gate)
        || rt.vcs_is_versioned(table_name).unwrap_or(true)
        || !super::runtime_indexes_queryable(table_name, index_store)
        || !index_store
            .await_insert_publications(table_name, snapshot.as_ref().map(|ctx| &ctx.snapshot))
        || snapshot.as_ref().is_some_and(|ctx| {
            ctx.branch.is_some()
                || ctx.serializable_reader.is_some()
                || !ctx.own_xids.is_empty()
                || ctx
                    .manager
                    .snapshot_hides_real_writers_of(&ctx.snapshot, table_name)
                || ctx.index_is_behind(table_name)
                || ctx
                    .manager
                    .real_writer_of_began_after(&ctx.snapshot, table_name)
        })
    {
        return Ok(None);
    }

    let max_groups = crate::runtime::materialization_limit::max_materialized_rows(db)?;
    let offset = query.offset.map(|o| o as usize).unwrap_or(0);
    let limit = query.limit.map(|l| l as usize);
    let agg_col_name = agg_col
        .as_deref()
        .or(range_col_opt.as_deref())
        .unwrap_or(group_col.as_str());
    let v_range_slices = v_range_owned
        .as_ref()
        .map(|(lo, hi)| (lo.as_slice(), hi.as_slice()));

    let req = SubtreeGroupedAggRequest {
        table: table_name,
        group_col: group_col.as_str(),
        range_col: range_col_opt.as_deref(),
        v_range: v_range_slices,
        agg_col: agg_col_name,
        ascending,
        nulls_first,
        offset,
        limit,
        max_groups,
        need_extremes,
        need_sum,
        config: SubtreeSummaryConfig::default(),
    };

    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    cancel.check()?;

    let Ok(res) = index_store.paged_btree_subtree_grouped_agg(&rt, &req, &cancel)? else {
        return Ok(None);
    };
    if !res.telemetry.used_summary {
        return Ok(None);
    }
    #[cfg(test)]
    crate::runtime::paged_btree_index::record_last_subtree_agg_telemetry(res.telemetry);

    let mut schema_names: Vec<std::sync::Arc<str>> = Vec::with_capacity(outputs.len());
    let mut output_slots: Vec<usize> = Vec::with_capacity(outputs.len());
    for (name, _) in &outputs {
        if let Some(pos) = schema_names
            .iter()
            .position(|existing| existing.as_ref() == name.as_str())
        {
            output_slots.push(pos);
        } else {
            output_slots.push(schema_names.len());
            schema_names.push(std::sync::Arc::from(name.as_str()));
        }
    }
    let output_schema = std::sync::Arc::new(schema_names);
    let schema_len = output_schema.len();

    let records = res
        .groups
        .into_iter()
        .map(|(group_val, summary)| {
            let mut values = vec![Value::Null; schema_len];
            for ((_, kind), &slot) in outputs.iter().zip(output_slots.iter()) {
                values[slot] = match kind {
                    SubtreeAggOutputKind::GroupKey => group_val.clone(),
                    SubtreeAggOutputKind::CountStar => Value::Integer(summary.count as i64),
                    SubtreeAggOutputKind::CountCol => Value::Integer(summary.non_null_count as i64),
                    SubtreeAggOutputKind::Sum => {
                        if summary.non_null_count == 0 {
                            Value::Null
                        } else {
                            summary.sum.to_value()
                        }
                    }
                    SubtreeAggOutputKind::Avg => summary.avg().map_or(Value::Null, Value::Float),
                    SubtreeAggOutputKind::Min => summary
                        .min
                        .map_or(Value::Null, NumericOrderedValue::to_value),
                    SubtreeAggOutputKind::Max => summary
                        .max
                        .map_or(Value::Null, NumericOrderedValue::to_value),
                };
            }
            UnifiedRecord::with_schema(std::sync::Arc::clone(&output_schema), values)
        })
        .collect();

    Ok(Some(UnifiedResult {
        columns: outputs.into_iter().map(|(name, _)| name).collect(),
        records,
        stats: Default::default(),
        pre_serialized_json: None,
    }))
}

fn projection_matches_group_col(projection: &Projection, group_col: &str) -> bool {
    match projection {
        Projection::Column(name) => name == group_col,
        Projection::Alias(name, _) => name == group_col,
        Projection::Field(FieldRef::TableColumn { column, .. }, _) => column == group_col,
        _ => false,
    }
}

/// `low <= column <= high` on a column that is declared as an integer.
struct FastIntegerCondition {
    accessor: FastEntityAccessor,
    low: i64,
    high: i64,
}

impl FastIntegerCondition {
    /// `None` when the stored value is no integer: only the full reader
    /// compares those.
    #[inline]
    fn admits(&self, entity: &crate::storage::UnifiedEntity) -> Option<bool> {
        let value = self.accessor.get_value(entity);
        crate::storage::elastic_projection::ProjectedRange {
            slot: 0,
            low: self.low,
            high: self.high,
        }
        .admits_value(value.as_deref())
    }
}

/// The conditions of `query` as integer ranges, one per column. No conditions
/// give an empty list; any condition of another form gives `None`.
fn fast_integer_conditions(
    db: &RedDB,
    query: &TableQuery,
    table_name: &str,
    table_alias: &str,
    schema_cols: Option<&[String]>,
) -> Option<Vec<FastIntegerCondition>> {
    use super::filter_compiled::EntityFieldKind;

    if query.filter.is_none() && query.where_expr.is_none() {
        return Some(Vec::new());
    }
    if db
        .runtime
        .get()
        .and_then(|weak| weak.upgrade())
        .is_some_and(|rt| rt.is_rls_enabled(table_name))
    {
        return None;
    }
    let filter = super::bound_table_filter(db, query)?;
    let contract = db.collection_contract(table_name)?;
    let mut conditions: Vec<FastIntegerCondition> = Vec::new();
    let mut pending = vec![&filter];
    while let Some(part) = pending.pop() {
        if let Filter::And(left, right) = part {
            pending.push(right);
            pending.push(left);
            continue;
        }
        let (field, low, high) = table_scan::bounds(part)?;
        let accessor = build_fast_entity_accessor(field, table_name, table_alias, schema_cols)?;
        if !matches!(
            accessor.fallback,
            EntityFieldKind::RowField(_) | EntityFieldKind::RowFieldFast { .. }
        ) {
            return None;
        }
        let declared = contract
            .declared_columns
            .iter()
            .find(|column| column.name == accessor.name)?;
        if !matches!(
            declared.data_type.trim().to_ascii_lowercase().as_str(),
            "int" | "integer" | "bigint" | "smallint" | "tinyint" | "int64" | "int32"
        ) {
            return None;
        }
        if let Some(known) = conditions
            .iter_mut()
            .find(|known| known.accessor.name == accessor.name)
        {
            known.low = known.low.max(low);
            known.high = known.high.min(high);
        } else {
            conditions.push(FastIntegerCondition {
                accessor,
                low,
                high,
            });
        }
    }
    Some(conditions)
}

fn build_fast_numeric_agg_output(
    projection: &Projection,
    table_name: &str,
    table_alias: &str,
    schema_cols: Option<&[String]>,
    next_numeric_slot: &mut usize,
) -> Option<FastAggOutput> {
    let Projection::Function(name, args) = projection else {
        return None;
    };
    let func_name = base_function_name(name).to_uppercase();
    if func_name == "COUNT" && projection_is_count_star(args) {
        return Some(FastAggOutput::CountStar {
            output_name: projection_name(projection),
        });
    }
    if func_name != "SUM" && func_name != "AVG" {
        return None;
    }

    let (field, _col_name) = projection_simple_field_arg(args)?;
    let accessor = build_fast_entity_accessor(&field, table_name, table_alias, schema_cols)?;
    let slot = *next_numeric_slot;
    *next_numeric_slot += 1;
    let output_name = projection_name(projection);
    match func_name.as_str() {
        "SUM" => Some(FastAggOutput::Sum {
            output_name,
            slot,
            accessor,
        }),
        "AVG" => Some(FastAggOutput::Avg {
            output_name,
            slot,
            accessor,
        }),
        _ => None,
    }
}

/// Zero-allocation conservative check for whether an untyped entity could
/// introduce a `Value::Secret` column when materialized into a `UnifiedRecord`.
///
/// Ordinary schemaless tables and `CREATE HYPERTABLE` rows store plain typed
/// values in `row.columns` / `row.named` with no `RDOC` binary body, so this
/// avoids materializing a full `UnifiedRecord` + `HashMap` on every scanned row.
#[inline]
fn entity_may_contain_secret(entity: &crate::storage::UnifiedEntity) -> bool {
    match &entity.data {
        crate::storage::EntityData::Row(row) => {
            if row.columns.iter().any(|v| matches!(v, Value::Secret(_))) {
                return true;
            }
            if row
                .named
                .as_ref()
                .is_some_and(|m| m.values().any(|v| matches!(v, Value::Secret(_))))
            {
                return true;
            }
            matches!(
                row.get_field("body"),
                Some(Value::Json(bytes))
                    if bytes.starts_with(reddb_types::document_body_codec::MAGIC)
            )
        }
        crate::storage::EntityData::TimeSeries(_) => false,
        _ => true,
    }
}

pub(crate) fn is_scalar_count_query(query: &TableQuery) -> bool {
    effective_table_group_by_exprs(query).is_empty()
        && matches!(effective_table_projections(query).as_slice(),
        [Projection::Function(name, args)] if base_function_name(name) == "COUNT" && projection_is_count_star(args))
}

// The pruning helper returns a superset for OR and !=. A reduction cannot
// recheck individual rows, so only admit intersections of exact intervals.
fn exact_time_predicate(filter: &Filter) -> bool {
    match filter {
        Filter::And(left, right) => exact_time_predicate(left) && exact_time_predicate(right),
        Filter::Between { .. } => true,
        Filter::Compare { op, .. } => *op != reddb_rql::ast::CompareOp::Ne,
        _ => false,
    }
}

fn columnar_range_state(
    db: &RedDB,
    query: &TableQuery,
    manager: &std::sync::Arc<crate::storage::unified::SegmentManager>,
    filter: Option<&Filter>,
    projections: &[Projection],
    plan: &CompiledAggPlan,
) -> RedDBResult<Option<SlottedAggState>> {
    use crate::storage::timeseries::chunk::{
        aggregate_column_block_range, record_ts_clock_count_batch,
    };

    let registry = db.hypertables();
    let Some(proof) = registry.sql_projection(&query.table) else {
        return Ok(None);
    };
    let Some(spec) = registry.get(&query.table) else {
        return Ok(None);
    };
    if spec.time_column != proof.time_column
        || spec.default_ttl_ns.is_some()
        || !proof.source.ptr_eq(&std::sync::Arc::downgrade(manager))
    {
        return Ok(None);
    }
    let (start, end) = match filter {
        None => (0, u64::MAX),
        Some(filter) if exact_time_predicate(filter) => {
            let Some(bounds) = super::helpers::sealed_time_filter(&spec, query, filter) else {
                return Ok(None);
            };
            (bounds.start_ns, bounds.end_ns)
        }
        _ => return Ok(None),
    };
    if !proof.range_covered_by_sealed_blocks(start, end) {
        return Ok(None);
    }
    let mut need_sum = false;
    for projection in projections {
        let Projection::Function(name, args) = projection else {
            return Ok(None);
        };
        match base_function_name(name) {
            "COUNT" if projection_is_count_star(args) => {}
            "SUM" if proof.sum_exact => {
                let Some((FieldRef::TableColumn { table, column }, _)) =
                    projection_simple_field_arg(args)
                else {
                    return Ok(None);
                };
                let alias = query.alias.as_deref().unwrap_or(&query.table);
                if column != "value" || (!table.is_empty() && table != alias) {
                    return Ok(None);
                }
                need_sum = true;
            }
            _ => return Ok(None),
        }
    }
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    if let Some(revision) = proof.backing_revision {
        // This proof covers a clean immutable base only. Pin its identity
        // while checking the revision, visibility and absence of an overlay.
        // A changed table needs no lock to be refused. For an unchanged one,
        // reading the rows is the way out when the lock is not free in time.
        if manager.clean_backing_cut().is_none() {
            return Ok(None);
        }
        let store = db.store();
        let Some(_publication) = store.lock_for_saved_answer(manager.count()) else {
            return Ok(None);
        };
        let Some(_pin) = manager.clean_backing_cut() else {
            return Ok(None);
        };
        if manager.backing_revision() != revision
            || manager.count() as u64 != proof.rows
            || snapshot.as_ref().is_some_and(|ctx| {
                ctx.serializable_reader.is_some()
                    || ctx.branch.is_some()
                    || !ctx.own_xids.is_empty()
                    || proof.writer_range.is_some_and(|(lo, hi)| {
                        !ctx.manager.snapshot_covers_count(&ctx.snapshot, lo, hi)
                    })
            })
        {
            return Ok(None);
        }
    } else if manager
        .resident_row_count(snapshot.as_ref())
        .is_none_or(|scan| scan.resident != 0 || scan.matched != proof.rows)
        || manager.checkpoint_revisions() != proof.revisions
    {
        return Ok(None);
    }
    let mut state = SlottedAggState::new(plan);
    let mut sum = 0.0;
    let mut clock_resolved = 0u64;
    let mut clock_fallback = 0u64;
    let morsel_plan = resolve_htap_morsel_plan(db, proof.rows as usize);
    if !cfg!(target_family = "wasm") && morsel_plan.workers > 1 && proof.blocks.len() >= 2 {
        #[cfg(not(target_family = "wasm"))]
        {
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

            let mut upgraded = Vec::with_capacity(proof.blocks.len());
            for block in &proof.blocks {
                let Some(sealed) = block.upgrade() else {
                    return Ok(None);
                };
                upgraded.push(sealed);
            }
            let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
            cancel.check()?;
            let active_workers = morsel_plan.workers.min(upgraded.len()).max(1);
            let cursor = AtomicUsize::new(0);
            let failed = AtomicBool::new(false);
            let cancelled = AtomicBool::new(false);
            let partials: Vec<(u64, f64, u64, u64)> = std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(active_workers);
                for _ in 0..active_workers {
                    let cursor_ref = &cursor;
                    let failed_ref = &failed;
                    let cancelled_ref = &cancelled;
                    let cancel_ref = &cancel;
                    let blocks_ref = &upgraded;
                    let registry_ref = &registry;
                    handles.push(scope.spawn(move || {
                        let mut local_count = 0u64;
                        let mut local_sum = 0.0f64;
                        let mut local_resolved = 0u64;
                        let mut local_fallback = 0u64;
                        loop {
                            if failed_ref.load(Ordering::Acquire)
                                || cancelled_ref.load(Ordering::Acquire)
                            {
                                break;
                            }
                            if cancel_ref.is_active() && cancel_ref.check().is_err() {
                                cancelled_ref.store(true, Ordering::Release);
                                break;
                            }
                            let idx = cursor_ref.fetch_add(1, Ordering::Relaxed);
                            if idx >= blocks_ref.len() {
                                break;
                            }
                            if need_sum {
                                match aggregate_column_block_range(
                                    &blocks_ref[idx].bytes,
                                    start,
                                    end,
                                    true,
                                ) {
                                    Ok((count, partial)) => {
                                        local_count += count as u64;
                                        local_sum += partial.unwrap_or_default();
                                    }
                                    Err(_) => {
                                        failed_ref.store(true, Ordering::Release);
                                        break;
                                    }
                                }
                            } else {
                                match registry_ref.count_sealed_block_range(
                                    &blocks_ref[idx],
                                    start,
                                    end,
                                ) {
                                    Ok((count, resolved, fallback)) => {
                                        local_count += count as u64;
                                        local_resolved += u64::from(resolved);
                                        local_fallback += u64::from(fallback);
                                    }
                                    Err(_) => {
                                        failed_ref.store(true, Ordering::Release);
                                        break;
                                    }
                                }
                            }
                        }
                        (local_count, local_sum, local_resolved, local_fallback)
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| h.join().expect("columnar range morsel worker panicked"))
                    .collect()
            });
            if cancelled.load(Ordering::Acquire) {
                cancel.check()?;
            }
            if failed.load(Ordering::Acquire) {
                return Ok(None);
            }
            for (c, s, r, f) in partials {
                state.count += c;
                sum += s;
                clock_resolved += r;
                clock_fallback += f;
            }
        }
    } else {
        for block in &proof.blocks {
            let Some(sealed) = block.upgrade() else {
                return Ok(None);
            };
            crate::runtime::query_budget::charge(0)?;
            if need_sum {
                let Ok((count, partial)) =
                    aggregate_column_block_range(&sealed.bytes, start, end, true)
                else {
                    return Ok(None);
                };
                state.count += count as u64;
                sum += partial.unwrap_or_default();
            } else {
                let Ok((count, resolved, fallback)) =
                    registry.count_sealed_block_range(&sealed, start, end)
                else {
                    return Ok(None);
                };
                state.count += count as u64;
                clock_resolved += u64::from(resolved);
                clock_fallback += u64::from(fallback);
            }
        }
    }
    record_ts_clock_count_batch(clock_resolved, clock_fallback);
    crate::runtime::query_budget::charge(0)?;
    if need_sum {
        use reddb_file::physical_metadata::SealedValueTypes;
        // The answer has the type that the rows give: a whole number, unless
        // one of the summed values is a FLOAT.
        let has_float = match proof.value_types {
            Some(SealedValueTypes::Integers) => false,
            Some(SealedValueTypes::Floats) => true,
            // The whole table has a FLOAT.
            Some(SealedValueTypes::Mixed) if filter.is_none() => true,
            // Only the rows can tell 1 + 2 from 0.5 + 2.5.
            Some(SealedValueTypes::Mixed) if state.count > 0 && sum.fract() == 0.0 => {
                return Ok(None);
            }
            Some(SealedValueTypes::Mixed) => true,
            // A file of an older version. Until the background has read the
            // types once, the answer is the one that version gives.
            None => {
                if sum.fract() == 0.0 {
                    registry.want_value_types(&query.table);
                }
                true
            }
        };
        if has_float {
            state.fill_sum_float(sum, state.count);
        } else {
            state.fill_sum_int(sum as i128, state.count);
        }
    }
    Ok(Some(state))
}

/// Extract an optional series equality predicate plus an exact half-open
/// nanosecond time interval `[start_ns, end_ns)` from a pure `AND` filter tree
/// for opt-in adaptive moving-window acceleration (`B-78a`).
#[allow(clippy::type_complexity)]
fn extract_adaptive_window_predicates(
    query: &TableQuery,
    filter: &Filter,
) -> Option<(
    String,
    u64,
    u64,
    Option<(
        String,
        crate::storage::timeseries::adaptive_regions::SeriesFilterValue,
    )>,
)> {
    use crate::storage::timeseries::adaptive_regions::SeriesFilterValue;
    use reddb_rql::ast::CompareOp;

    fn collect_and<'a>(f: &'a Filter, out: &mut Vec<&'a Filter>) -> bool {
        match f {
            Filter::And(l, r) => collect_and(l, out) && collect_and(r, out),
            Filter::Compare { .. } | Filter::Between { .. } => {
                out.push(f);
                true
            }
            _ => false,
        }
    }

    let alias = query.alias.as_deref().unwrap_or(&query.table);
    let resolve_col = |field: &FieldRef| -> Option<String> {
        match field {
            FieldRef::TableColumn { table, column }
                if table.is_empty() || table == alias || table == &query.table =>
            {
                Some(column.clone())
            }
            _ => None,
        }
    };
    let parse_ts = |v: &Value| -> Option<u64> {
        match v {
            Value::Integer(n) | Value::BigInt(n) => u64::try_from(*n).ok(),
            Value::UnsignedInteger(n) => Some(*n),
            _ => None,
        }
    };

    let mut terms = Vec::new();
    if !collect_and(filter, &mut terms) {
        return None;
    }

    let mut ts_col: Option<String> = None;
    let mut lower_ns: Option<u64> = None;
    let mut upper_ns: Option<u64> = None;
    let mut series_eq: Option<(String, SeriesFilterValue)> = None;

    for term in terms {
        match term {
            Filter::Between { field, low, high } => {
                let col = resolve_col(field)?;
                if let Some(ref existing) = ts_col {
                    if *existing != col {
                        return None;
                    }
                } else {
                    ts_col = Some(col);
                }
                let lo = parse_ts(low)?;
                let hi = parse_ts(high)?.checked_add(1)?;
                lower_ns = Some(lower_ns.map_or(lo, |cur| cur.max(lo)));
                upper_ns = Some(upper_ns.map_or(hi, |cur| cur.min(hi)));
            }
            Filter::Compare { field, op, value } => {
                let col = resolve_col(field)?;
                match op {
                    CompareOp::Eq => {
                        if series_eq.is_some() {
                            return None;
                        }
                        let sv = SeriesFilterValue::from_value(value)?;
                        series_eq = Some((col, sv));
                    }
                    CompareOp::Ge => {
                        if let Some(ref existing) = ts_col {
                            if *existing != col {
                                return None;
                            }
                        } else {
                            ts_col = Some(col);
                        }
                        let lo = parse_ts(value)?;
                        lower_ns = Some(lower_ns.map_or(lo, |cur| cur.max(lo)));
                    }
                    CompareOp::Gt => {
                        if let Some(ref existing) = ts_col {
                            if *existing != col {
                                return None;
                            }
                        } else {
                            ts_col = Some(col);
                        }
                        let lo = parse_ts(value)?.checked_add(1)?;
                        lower_ns = Some(lower_ns.map_or(lo, |cur| cur.max(lo)));
                    }
                    CompareOp::Lt => {
                        if let Some(ref existing) = ts_col {
                            if *existing != col {
                                return None;
                            }
                        } else {
                            ts_col = Some(col);
                        }
                        let hi = parse_ts(value)?;
                        upper_ns = Some(upper_ns.map_or(hi, |cur| cur.min(hi)));
                    }
                    CompareOp::Le => {
                        if let Some(ref existing) = ts_col {
                            if *existing != col {
                                return None;
                            }
                        } else {
                            ts_col = Some(col);
                        }
                        let hi = parse_ts(value)?.checked_add(1)?;
                        upper_ns = Some(upper_ns.map_or(hi, |cur| cur.min(hi)));
                    }
                    _ => return None,
                }
            }
            _ => return None,
        }
    }

    let ts_col = ts_col?;
    let start_ns = lower_ns?;
    let end_ns = upper_ns?;
    if end_ns <= start_ns {
        return None;
    }
    if let Some((ref scol, _)) = series_eq {
        if *scol == ts_col {
            return None;
        }
    }
    Some((ts_col, start_ns, end_ns, series_eq))
}

fn adaptive_moving_window_state(
    db: &RedDB,
    query: &TableQuery,
    filter: Option<&Filter>,
    projections: &[Projection],
    plan: &CompiledAggPlan,
) -> RedDBResult<Option<SlottedAggState>> {
    use crate::storage::timeseries::adaptive_regions::{
        evaluate_window, AdaptiveWindowKind, AdaptiveWindowQuery, AdaptiveWindowValue,
        NumericValueKind,
    };

    let Some(filter) = filter else {
        return Ok(None);
    };
    let Some((ts_column, start_ns, end_ns, series_eq)) =
        extract_adaptive_window_predicates(query, filter)
    else {
        return Ok(None);
    };

    let alias = query.alias.as_deref().unwrap_or(&query.table);
    let mut common_value_col: Option<String> = None;
    for projection in projections {
        let Projection::Function(name, args) = projection else {
            return Ok(None);
        };
        if aggregate_filter_projection(args).is_some() {
            return Ok(None);
        }
        match base_function_name(name) {
            "COUNT" if projection_is_count_star(args) => {}
            "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" => {
                let Some((FieldRef::TableColumn { table, column }, _)) =
                    projection_simple_field_arg(args)
                else {
                    return Ok(None);
                };
                if !table.is_empty() && table != alias && table != query.table {
                    return Ok(None);
                }
                if let Some(ref existing) = common_value_col {
                    if *existing != column {
                        return Ok(None);
                    }
                } else {
                    common_value_col = Some(column);
                }
            }
            _ => return Ok(None),
        }
    }
    let Some(value_column) = common_value_col else {
        return Ok(None);
    };

    let (series_column, series_value) = match series_eq {
        Some((c, v)) => (Some(c), Some(v)),
        None => (None, None),
    };
    let req = AdaptiveWindowQuery {
        table: query.table.clone(),
        tenant: crate::runtime::impl_core::current_tenant(),
        ts_column,
        series_column,
        series_value,
        value_column,
        start_ns,
        end_ns,
        kind: AdaptiveWindowKind::Numeric,
    };
    let Some(outcome) = evaluate_window(db, &req)? else {
        return Ok(None);
    };
    let AdaptiveWindowValue::Numeric(num) = outcome.value else {
        return Ok(None);
    };

    let mut state = SlottedAggState::new(plan);
    state.count = num.n;
    for slot in &plan.proj_slots {
        match *slot {
            ProjSlot::CountStar | ProjSlot::Shared => {}
            ProjSlot::CountOnly(idx) => {
                state.count_only[idx] = num.n;
            }
            ProjSlot::SumCount(idx) => {
                if matches!(num.value_kind, NumericValueKind::Float) {
                    state.set_sum_float(idx, num.total as f64, num.n);
                } else {
                    state.set_sum_int(idx, num.total, num.n);
                }
            }
            ProjSlot::Min(idx) => {
                state.mins[idx] = num.minimum.map(|v| num.value_kind.to_value(v));
            }
            ProjSlot::Max(idx) => {
                state.maxs[idx] = num.maximum.map(|v| num.value_kind.to_value(v));
            }
            _ => return Ok(None),
        }
    }
    Ok(Some(state))
}

fn projection_is_count_star(args: &[Projection]) -> bool {
    if args.len() != 1 {
        return false;
    }
    match &args[0] {
        Projection::All => true,
        Projection::Column(value) => value == "*" || value == "LIT:*",
        _ => false,
    }
}

fn projection_simple_field_arg(args: &[Projection]) -> Option<(FieldRef, String)> {
    if args.len() != 1 {
        return None;
    }
    match &args[0] {
        Projection::Column(column) if !column.starts_with("LIT:") && column != "*" => Some((
            FieldRef::TableColumn {
                table: String::new(),
                column: column.clone(),
            },
            column.clone(),
        )),
        Projection::Field(field @ FieldRef::TableColumn { column, .. }, _) => {
            Some((field.clone(), column.clone()))
        }
        _ => None,
    }
}

fn build_fast_entity_accessor(
    field: &FieldRef,
    table_name: &str,
    table_alias: &str,
    schema_cols: Option<&[String]>,
) -> Option<FastEntityAccessor> {
    let kind = super::filter_compiled::classify_field(field, table_name, table_alias);
    if matches!(
        kind,
        super::filter_compiled::EntityFieldKind::DocumentPath(_)
            | super::filter_compiled::EntityFieldKind::Unknown
    ) {
        return None;
    }

    let schema_idx = match (&kind, field) {
        (
            super::filter_compiled::EntityFieldKind::RowField(name),
            FieldRef::TableColumn { table, column },
        ) if column == name
            && (table.is_empty() || table == table_name || table == table_alias) =>
        {
            schema_cols
                .and_then(|cols| cols.iter().position(|candidate| candidate == name))
                .and_then(|idx| u16::try_from(idx).ok())
        }
        _ => None,
    };

    let name = match &kind {
        super::filter_compiled::EntityFieldKind::RowField(name)
        | super::filter_compiled::EntityFieldKind::RowFieldFast { name, .. } => name.clone(),
        _ => field_ref_name(field),
    };

    Some(FastEntityAccessor {
        name,
        schema_idx,
        fallback: kind,
    })
}

fn resolve_fast_order_clause(
    clause: &OrderByClause,
    group_col: &str,
    table_name: &str,
    table_alias: &str,
    outputs: &[FastAggOutput],
    output_slots: &[usize],
) -> Option<(usize, bool)> {
    let matches_table = |t: &str| t.is_empty() || t == table_name || t == table_alias;
    let resolve_name = |table: &str, col: &str| -> Option<(usize, bool)> {
        if !matches_table(table) {
            return None;
        }
        if table.is_empty() {
            if let Some(idx) = outputs
                .iter()
                .position(|output| output.output_name() == col)
                .or_else(|| {
                    outputs
                        .iter()
                        .position(|output| output.output_name().eq_ignore_ascii_case(col))
                })
            {
                return Some((
                    output_slots[idx],
                    matches!(outputs[idx], FastAggOutput::Group { .. }),
                ));
            }
        }
        if col == group_col {
            if let Some(idx) = outputs
                .iter()
                .position(|output| matches!(output, FastAggOutput::Group { .. }))
            {
                return Some((output_slots[idx], true));
            }
        }
        None
    };

    match &clause.expr {
        Some(Expr::FunctionCall { name, args, .. }) => {
            let func = base_function_name(name).to_ascii_uppercase();
            if func == "COUNT" {
                let is_star = args.is_empty()
                    || matches!(
                        args.as_slice(),
                        [Expr::Column {
                            field: FieldRef::TableColumn { table, column },
                            ..
                        }] if matches_table(table) && column == "*"
                    );
                if !is_star {
                    return None;
                }
                let idx = outputs
                    .iter()
                    .position(|output| matches!(output, FastAggOutput::CountStar { .. }))?;
                return Some((output_slots[idx], false));
            }
            if func == "SUM" || func == "AVG" {
                let [Expr::Column {
                    field: FieldRef::TableColumn { table, column },
                    ..
                }] = args.as_slice()
                else {
                    return None;
                };
                if !matches_table(table) {
                    return None;
                }
                let idx = outputs
                    .iter()
                    .position(|output| match (func.as_str(), output) {
                        ("SUM", FastAggOutput::Sum { accessor, .. }) => accessor.name == *column,
                        ("AVG", FastAggOutput::Avg { accessor, .. }) => accessor.name == *column,
                        _ => false,
                    })?;
                return Some((output_slots[idx], false));
            }
            None
        }
        Some(Expr::Column { field, .. }) => match field {
            FieldRef::TableColumn { table, column } => resolve_name(table, column),
            _ => None,
        },
        None => match &clause.field {
            FieldRef::TableColumn { table, column } => resolve_name(table, column),
            _ => None,
        },
        Some(_) => None,
    }
}

fn fast_group_order_by(
    query: &TableQuery,
    group_col: &str,
    table_name: &str,
    table_alias: &str,
    outputs: &[FastAggOutput],
    output_slots: &[usize],
) -> Option<FastGroupOrderBy> {
    if query.order_by.is_empty() {
        return Some(FastGroupOrderBy::None);
    }
    let mut resolved = Vec::with_capacity(query.order_by.len());
    let mut single_is_group_key = false;
    for clause in &query.order_by {
        let (schema_col_idx, is_group_key) = resolve_fast_order_clause(
            clause,
            group_col,
            table_name,
            table_alias,
            outputs,
            output_slots,
        )?;
        if query.order_by.len() == 1 {
            single_is_group_key = is_group_key;
        }
        resolved.push(FastOrderByClause {
            schema_col_idx,
            ascending: clause.ascending,
            nulls_first: clause.nulls_first,
        });
    }
    if resolved.len() == 1 && single_is_group_key {
        let only = resolved[0];
        Some(FastGroupOrderBy::GroupKey {
            ascending: only.ascending,
            nulls_first: only.nulls_first,
        })
    } else {
        Some(FastGroupOrderBy::Projected(resolved))
    }
}

fn compare_single_group_key(
    left: &SingleGroupKey,
    right: &SingleGroupKey,
    ascending: bool,
    nulls_first: bool,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let ord = match (left, right) {
        (SingleGroupKey::Null, SingleGroupKey::Null) => return Ordering::Equal,
        (SingleGroupKey::Null, _) => {
            return if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        (_, SingleGroupKey::Null) => {
            return if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            };
        }
        (SingleGroupKey::Bool(a), SingleGroupKey::Bool(b)) => a.cmp(b),
        (
            SingleGroupKey::Int(a) | SingleGroupKey::BigInt(a),
            SingleGroupKey::Int(b) | SingleGroupKey::BigInt(b),
        ) => a.cmp(b),
        (SingleGroupKey::UInt(a), SingleGroupKey::UInt(b)) => a.cmp(b),
        (SingleGroupKey::Uuid(a), SingleGroupKey::Uuid(b)) => a.cmp(b),
        (SingleGroupKey::Text(a), SingleGroupKey::Text(b)) => a.cmp(b),
        (a, b) => single_group_key_rank(a).cmp(&single_group_key_rank(b)),
    };
    if ascending {
        ord
    } else {
        ord.reverse()
    }
}

fn single_group_key_rank(key: &SingleGroupKey) -> u8 {
    match key {
        SingleGroupKey::Null => 0,
        SingleGroupKey::Bool(_) => 1,
        SingleGroupKey::Int(_) | SingleGroupKey::BigInt(_) => 2,
        SingleGroupKey::UInt(_) => 3,
        SingleGroupKey::Uuid(_) => 4,
        SingleGroupKey::Text(_) => 5,
    }
}

/// Zero-allocation-on-hit single-column group accumulator shared by the
/// resident direct loop and the backed leaf-projected streaming path (`B-35c`).
///
/// Probing `text_groups` by `&str` (`Arc<str>: Borrow<str>`) avoids allocating
/// or refcount-bumping an `Arc<str>` on every row, and `int_groups` avoids
/// enum discriminant hashing for integer group columns.
struct FastSingleGroupTable {
    text_groups: crate::runtime::fast_hash::FastHashMap<std::sync::Arc<str>, FastNumericGroupState>,
    int_groups: crate::runtime::fast_hash::FastHashMap<i64, FastNumericGroupState>,
    other_groups: crate::runtime::fast_hash::FastHashMap<SingleGroupKey, FastNumericGroupState>,
    numeric_slots: usize,
    slot_is_float: [bool; INLINE_NUMERIC_SLOTS],
    max_groups: usize,
}

impl FastSingleGroupTable {
    fn new(
        capacity_hint: usize,
        numeric_slots: usize,
        slot_is_float: [bool; INLINE_NUMERIC_SLOTS],
        max_groups: usize,
        hasher: crate::runtime::fast_hash::SeededFastBuildHasher,
    ) -> Self {
        Self {
            text_groups: crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(
                capacity_hint.min(256),
                hasher,
            ),
            int_groups: crate::runtime::fast_hash::FastHashMap::with_hasher(hasher),
            other_groups: crate::runtime::fast_hash::FastHashMap::with_hasher(hasher),
            numeric_slots,
            slot_is_float,
            max_groups,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.text_groups.len() + self.int_groups.len() + self.other_groups.len()
    }

    /// Accumulate projected `f64` aggregate values from backed leaf scans.
    ///
    /// Returns `false` (requesting clean fallback to the exact `Value` path) if a
    /// non-float-declared slot encounters a fractional, non-finite, or `>= 2^52`
    /// value where IEEE-754 `f64` could round exact 64-bit integers (`B-90a`).
    #[inline]
    fn accumulate_projected_f64(
        state: &mut FastNumericGroupState,
        agg_values: &[Option<f64>; reddb_engine::storage::entity_codec::MAX_PROJECTED_AGG_SLOTS],
        slot_is_float: &[bool; INLINE_NUMERIC_SLOTS],
        agg_slot_count: usize,
    ) -> bool {
        const EXACT_INT_F64_BAIL_THRESHOLD: f64 = 4_503_599_627_370_496.0; // 2^52
        for (slot, val) in agg_values.iter().enumerate().take(agg_slot_count) {
            if let Some(num) = *val {
                if !slot_is_float[slot]
                    && (!num.is_finite()
                        || num.fract() != 0.0
                        || num.abs() >= EXACT_INT_F64_BAIL_THRESHOLD)
                {
                    return false;
                }
            }
        }
        state.rows += 1;
        for (slot, val) in agg_values.iter().enumerate().take(agg_slot_count) {
            if let Some(num) = *val {
                if slot_is_float[slot] {
                    state.add_slot_float(slot, num);
                } else {
                    state.add_slot_int(slot, num as i128);
                }
            }
        }
        true
    }

    #[inline]
    fn accumulate_exact_values(
        state: &mut FastNumericGroupState,
        agg_values: &[Option<&Value>; reddb_engine::storage::entity_codec::MAX_PROJECTED_AGG_SLOTS],
        agg_slot_count: usize,
    ) {
        state.rows += 1;
        for (slot, val) in agg_values.iter().enumerate().take(agg_slot_count) {
            if let Some(v) = *val {
                state.add_slot_value(slot, v);
            }
        }
    }

    #[inline]
    fn get_or_insert_other(
        &mut self,
        key: SingleGroupKey,
    ) -> Result<&mut FastNumericGroupState, RedDBError> {
        let next_len = self.len() + 1;
        let state = match self.other_groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(occ) => occ.into_mut(),
            std::collections::hash_map::Entry::Vacant(vac) => {
                crate::runtime::materialization_limit::check(
                    "aggregation",
                    next_len,
                    self.max_groups,
                )?;
                vac.insert(FastNumericGroupState::new(self.numeric_slots))
            }
        };
        Ok(state)
    }

    #[inline]
    fn get_or_insert_borrowed_group(
        &mut self,
        group: reddb_file::native_value::BorrowedGroupValue<'_>,
    ) -> Result<Option<&mut FastNumericGroupState>, RedDBError> {
        use reddb_file::native_value::BorrowedGroupValue;
        match group {
            BorrowedGroupValue::Text(s) => {
                if self.text_groups.contains_key(s) {
                    return Ok(self.text_groups.get_mut(s));
                }
                crate::runtime::materialization_limit::check(
                    "aggregation",
                    self.len() + 1,
                    self.max_groups,
                )?;
                Ok(Some(
                    self.text_groups
                        .entry(std::sync::Arc::from(s))
                        .or_insert_with(|| FastNumericGroupState::new(self.numeric_slots)),
                ))
            }
            BorrowedGroupValue::Int(n) => {
                if self.int_groups.contains_key(&n) {
                    return Ok(self.int_groups.get_mut(&n));
                }
                crate::runtime::materialization_limit::check(
                    "aggregation",
                    self.len() + 1,
                    self.max_groups,
                )?;
                Ok(Some(self.int_groups.entry(n).or_insert_with(|| {
                    FastNumericGroupState::new(self.numeric_slots)
                })))
            }
            BorrowedGroupValue::Null => Ok(Some(self.get_or_insert_other(SingleGroupKey::Null)?)),
            BorrowedGroupValue::Bool(b) => {
                Ok(Some(self.get_or_insert_other(SingleGroupKey::Bool(b))?))
            }
            BorrowedGroupValue::BigInt(n) => {
                Ok(Some(self.get_or_insert_other(SingleGroupKey::BigInt(n))?))
            }
            BorrowedGroupValue::UInt(u) => {
                Ok(Some(self.get_or_insert_other(SingleGroupKey::UInt(u))?))
            }
            BorrowedGroupValue::Uuid(u) => {
                Ok(Some(self.get_or_insert_other(SingleGroupKey::Uuid(u))?))
            }
            BorrowedGroupValue::Unsupported => Ok(None),
        }
    }

    #[inline]
    fn update_borrowed_group(
        &mut self,
        group: reddb_file::native_value::BorrowedGroupValue<'_>,
        agg_values: &[Option<f64>; reddb_engine::storage::entity_codec::MAX_PROJECTED_AGG_SLOTS],
        agg_slot_count: usize,
    ) -> Result<bool, RedDBError> {
        let slot_is_float = self.slot_is_float;
        let Some(state) = self.get_or_insert_borrowed_group(group)? else {
            return Ok(false);
        };
        Ok(Self::accumulate_projected_f64(
            state,
            agg_values,
            &slot_is_float,
            agg_slot_count,
        ))
    }

    #[inline]
    fn update_value_group_exact(
        &mut self,
        value: &Value,
        agg_values: &[Option<&Value>; reddb_engine::storage::entity_codec::MAX_PROJECTED_AGG_SLOTS],
        agg_slot_count: usize,
    ) -> Result<bool, RedDBError> {
        use reddb_file::native_value::BorrowedGroupValue;
        let borrowed = match value {
            Value::Null => BorrowedGroupValue::Null,
            Value::Boolean(b) => BorrowedGroupValue::Bool(*b),
            Value::Integer(n) => BorrowedGroupValue::Int(*n),
            Value::BigInt(n) => BorrowedGroupValue::BigInt(*n),
            Value::UnsignedInteger(u) => BorrowedGroupValue::UInt(*u),
            Value::Uuid(u) => BorrowedGroupValue::Uuid(*u),
            Value::Text(s) => BorrowedGroupValue::Text(s.as_ref()),
            _ => return Ok(false),
        };
        let Some(state) = self.get_or_insert_borrowed_group(borrowed)? else {
            return Ok(false);
        };
        Self::accumulate_exact_values(state, agg_values, agg_slot_count);
        Ok(true)
    }

    fn materialize_values(
        key: SingleGroupKey,
        state: FastNumericGroupState,
        outputs: &[FastAggOutput],
        output_slots: &[usize],
        schema_len: usize,
    ) -> Vec<Value> {
        let mut group_val = Some(key.into_value());
        let mut values = vec![Value::Null; schema_len];
        for (output, &col_idx) in outputs.iter().zip(output_slots.iter()) {
            values[col_idx] = match output {
                FastAggOutput::Group { .. } => {
                    group_val.take().unwrap_or_else(|| values[col_idx].clone())
                }
                FastAggOutput::CountStar { .. } => Value::Integer(state.rows as i64),
                FastAggOutput::Sum { slot, .. } => state.slot_exact_sum(*slot),
                FastAggOutput::Avg { slot, .. } => state.slot_avg_value(*slot),
            };
        }
        values
    }

    fn materialize_record(
        key: SingleGroupKey,
        state: FastNumericGroupState,
        outputs: &[FastAggOutput],
        output_slots: &[usize],
        output_schema: &std::sync::Arc<Vec<std::sync::Arc<str>>>,
        schema_len: usize,
    ) -> UnifiedRecord {
        let values = Self::materialize_values(key, state, outputs, output_slots, schema_len);
        UnifiedRecord::with_schema(std::sync::Arc::clone(output_schema), values)
    }

    fn drain_groups(self) -> Vec<(SingleGroupKey, FastNumericGroupState)> {
        let mut groups = Vec::with_capacity(self.len());
        for (k, st) in self.text_groups {
            groups.push((SingleGroupKey::Text(k), st));
        }
        for (k, st) in self.int_groups {
            groups.push((SingleGroupKey::Int(k), st));
        }
        for (k, st) in self.other_groups {
            groups.push((k, st));
        }
        groups
    }

    fn into_result(
        self,
        outputs: &[FastAggOutput],
        output_slots: &[usize],
        output_schema: &std::sync::Arc<Vec<std::sync::Arc<str>>>,
        schema_len: usize,
        order_by: &FastGroupOrderBy,
        offset: Option<u64>,
        limit: Option<u64>,
    ) -> UnifiedResult {
        let mut groups = self.drain_groups();
        let records = match order_by {
            FastGroupOrderBy::None => {
                trim_vec_offset_limit(&mut groups, offset, limit);
                groups
                    .into_iter()
                    .map(|(key, state)| {
                        Self::materialize_record(
                            key,
                            state,
                            outputs,
                            output_slots,
                            output_schema,
                            schema_len,
                        )
                    })
                    .collect()
            }
            FastGroupOrderBy::GroupKey {
                ascending,
                nulls_first,
            } => {
                groups.sort_by(|(left, _), (right, _)| {
                    compare_single_group_key(left, right, *ascending, *nulls_first)
                });
                trim_vec_offset_limit(&mut groups, offset, limit);
                groups
                    .into_iter()
                    .map(|(key, state)| {
                        Self::materialize_record(
                            key,
                            state,
                            outputs,
                            output_slots,
                            output_schema,
                            schema_len,
                        )
                    })
                    .collect()
            }
            FastGroupOrderBy::Projected(clauses) => {
                let mut rows: Vec<Vec<Value>> = groups
                    .into_iter()
                    .map(|(key, state)| {
                        Self::materialize_values(key, state, outputs, output_slots, schema_len)
                    })
                    .collect();
                sort_and_trim_fast_projected_rows(&mut rows, clauses, offset, limit);
                rows.into_iter()
                    .map(|values| {
                        UnifiedRecord::with_schema(std::sync::Arc::clone(output_schema), values)
                    })
                    .collect()
            }
        };
        UnifiedResult {
            columns: outputs
                .iter()
                .map(|output| output.output_name().to_string())
                .collect(),
            records,
            stats: Default::default(),
            pre_serialized_json: None,
        }
    }
}

#[cfg(test)]
mod parallel_group_by_tests {
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::collections::HashMap;

    fn mk_runtime() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory())
            .expect("in-memory runtime should open")
    }

    fn seed_cities(rt: &RedDBRuntime, total: usize, cities: &[&str]) {
        rt.execute_query("CREATE TABLE users (id INT, name TEXT, city TEXT, age INT)")
            .unwrap();
        for i in 0..total {
            let city = cities[i % cities.len()];
            rt.execute_query(&format!(
                "INSERT INTO users (id, name, city, age) VALUES ({i}, 'u{i}', '{city}', {})",
                20 + (i % 40)
            ))
            .unwrap();
        }
    }

    fn count_by_city(rt: &RedDBRuntime) -> Vec<(String, u64)> {
        let r = rt
            .execute_query("SELECT city, COUNT(*) FROM users GROUP BY city")
            .expect("group by ok");
        let mut out: Vec<(String, u64)> = r
            .result
            .records
            .iter()
            .filter_map(|rec| {
                let city = match rec.get("city")? {
                    reddb_types::Value::Text(s) => s.to_string(),
                    _ => return None,
                };
                let count = match rec
                    .get("COUNT")
                    .or_else(|| rec.get("COUNT(*)"))
                    .or_else(|| rec.get("count"))?
                {
                    reddb_types::Value::UnsignedInteger(n) => *n,
                    reddb_types::Value::Integer(n) => *n as u64,
                    _ => return None,
                };
                Some((city, count))
            })
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    fn number(value: &Value) -> f64 {
        match value {
            Value::Integer(n) => *n as f64,
            Value::UnsignedInteger(n) => *n as f64,
            Value::Float(n) => *n,
            other => panic!("expected numeric value, got {other:?}"),
        }
    }

    #[test]
    fn single_col_count_returns_correct_counts() {
        let rt = mk_runtime();
        seed_cities(&rt, 300, &["NYC", "LA", "CHI"]);
        let counts = count_by_city(&rt);
        assert_eq!(counts.len(), 3);
        for (_, n) in &counts {
            assert_eq!(*n, 100, "each city should have 100 rows (got {n})");
        }
    }

    #[test]
    fn single_col_count_many_cities() {
        let rt = mk_runtime();
        seed_cities(&rt, 1000, &["A", "B", "C", "D", "E"]);
        let counts = count_by_city(&rt);
        assert_eq!(counts.len(), 5);
        for (_, n) in &counts {
            assert_eq!(*n, 200);
        }
    }

    #[test]
    fn single_col_count_single_group() {
        let rt = mk_runtime();
        seed_cities(&rt, 50, &["NYC"]);
        let counts = count_by_city(&rt);
        assert_eq!(counts, vec![("NYC".to_string(), 50)]);
    }

    #[test]
    fn single_col_count_avg_sum_ordered_by_group_col() {
        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE users (id INT, city TEXT, age INT, score INT)")
            .unwrap();
        rt.execute_query("INSERT INTO users (id, city, age, score) VALUES (1, 'NYC', 20, 10)")
            .unwrap();
        rt.execute_query("INSERT INTO users (id, city, age, score) VALUES (2, 'LA', 40, 5)")
            .unwrap();
        rt.execute_query("INSERT INTO users (id, city, age, score) VALUES (3, 'NYC', 30, 30)")
            .unwrap();
        rt.execute_query("INSERT INTO users (id, city, age, score) VALUES (4, 'LA', 20, 15)")
            .unwrap();

        let r = rt
            .execute_query(
                "SELECT city, COUNT(*) AS cnt, AVG(age) AS avg_age, SUM(score) AS sum_score \
                 FROM users GROUP BY city ORDER BY city",
            )
            .expect("aggregate group fast path should return results");
        assert_eq!(
            r.result.columns,
            vec!["city", "cnt", "avg_age", "sum_score"]
        );
        assert_eq!(r.result.records.len(), 2);

        let first = &r.result.records[0];
        assert_eq!(first.get("city"), Some(&Value::text("LA")));
        assert_eq!(number(first.get("cnt").unwrap()), 2.0);
        assert_eq!(number(first.get("avg_age").unwrap()), 30.0);
        assert_eq!(number(first.get("sum_score").unwrap()), 20.0);

        let second = &r.result.records[1];
        assert_eq!(second.get("city"), Some(&Value::text("NYC")));
        assert_eq!(number(second.get("cnt").unwrap()), 2.0);
        assert_eq!(number(second.get("avg_age").unwrap()), 25.0);
        assert_eq!(number(second.get("sum_score").unwrap()), 40.0);
    }

    #[test]
    fn single_col_count_empty_table() {
        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE users (id INT, city TEXT)")
            .unwrap();
        let r = rt
            .execute_query("SELECT city, COUNT(*) FROM users GROUP BY city")
            .unwrap();
        assert_eq!(r.result.records.len(), 0);
    }

    #[test]
    fn fallback_when_where_clause_present() {
        // WHERE isn't supported by the fast path — it must defer to the
        // generic aggregate loop. Correctness guard: the query still
        // returns valid results (filtered groups).
        let rt = mk_runtime();
        seed_cities(&rt, 300, &["NYC", "LA", "CHI"]);
        let r = rt
            .execute_query("SELECT city, COUNT(*) FROM users WHERE age > 40 GROUP BY city")
            .expect("with WHERE ok via generic path");
        // Filter is age > 40; ages cycle 20..59; 19/40 values match; 300×19/40≈142.
        // The generic path may label the count column differently; accept
        // any numeric column that isn't the group key as the count.
        let total: u64 = r
            .result
            .records
            .iter()
            .filter_map(|rec| {
                for (k, v) in rec.iter_fields() {
                    if k.as_ref() == "city" {
                        continue;
                    }
                    match v {
                        reddb_types::Value::UnsignedInteger(n) => return Some(*n),
                        reddb_types::Value::Integer(n) => return Some(*n as u64),
                        _ => {}
                    }
                }
                None
            })
            .sum();
        assert!(
            !r.result.records.is_empty(),
            "expected at least one group record"
        );
        assert!(total > 0, "expected some rows past filter");
    }

    #[test]
    fn morsel_radix_group_by_matches_legacy_and_honors_yielding_posture() {
        use crate::utils::hardware_governor::{HardwareGreedMode, HostPressureSample, PsiMetric};

        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE events (id INT, region TEXT, score INT, weight FLOAT)")
            .unwrap();
        let regions = ["us", "eu", "ap", "sa", "af", "me", "oc", "ca"];
        // Seed 70,000 rows (>= RADIX_AGG_MIN_ROWS = 65,536) in compact multi-row batches
        // to exercise both work-stealing Stage-2 radix aggregation and Yielding fallback.
        let total_rows = 70_000usize;
        for base in (0..total_rows).step_by(1_000) {
            let end = (base + 1_000).min(total_rows);
            let values = (base..end)
                .map(|i| {
                    let r = if i % 4 == 0 {
                        regions[0]
                    } else {
                        regions[i % regions.len()]
                    };
                    let score = (i % 100) as i64;
                    let weight = ((i % 40) as f64) * 0.25;
                    format!("({i}, '{r}', {score}, {weight})")
                })
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO events (id, region, score, weight) VALUES {values}"
            ))
            .unwrap();
        }

        let extract = |sql: &str| -> Vec<(String, i64, f64, f64)> {
            let res = rt.execute_query(sql).expect("group by ok");
            let mut out: Vec<(String, i64, f64, f64)> = res
                .result
                .records
                .iter()
                .map(|rec| {
                    let Value::Text(region) = rec.get("region").unwrap() else {
                        panic!("region should be text");
                    };
                    let cnt = match rec.get("cnt").unwrap() {
                        Value::Integer(n) => *n,
                        Value::UnsignedInteger(n) => *n as i64,
                        other => panic!("unexpected cnt {other:?}"),
                    };
                    (
                        region.to_string(),
                        cnt,
                        number(rec.get("sum_score").unwrap()),
                        number(rec.get("avg_weight").unwrap()),
                    )
                })
                .collect();
            out.sort_by(|a, b| a.0.cmp(&b.0));
            out
        };

        let fast_unordered = extract(
            "SELECT region, COUNT(*) AS cnt, SUM(score) AS sum_score, AVG(weight) AS avg_weight \
             FROM events GROUP BY region",
        );
        let fast_ordered = extract(
            "SELECT region, COUNT(*) AS cnt, SUM(score) AS sum_score, AVG(weight) AS avg_weight \
             FROM events GROUP BY region ORDER BY region",
        );
        // HAVING forces the single-threaded legacy route as our correctness oracle.
        let legacy = extract(
            "SELECT region, COUNT(*) AS cnt, SUM(score) AS sum_score, AVG(weight) AS avg_weight \
             FROM events GROUP BY region HAVING COUNT(*) > 0 ORDER BY region",
        );
        assert_eq!(fast_unordered, legacy);
        assert_eq!(fast_ordered, legacy);

        // Push the live HardwareGovernor into Yielding via high CPU PSI and verify
        // resolve_htap_morsel_plan drops to 1 worker while SQL results remain identical.
        let _ = rt.hardware_governor().evaluate_sample(
            HostPressureSample {
                cpu_psi: Some(PsiMetric {
                    some_avg10: 55.0,
                    ..Default::default()
                }),
                ..Default::default()
            },
            0.25,
            2.0,
        );
        assert_eq!(rt.hardware_governor().mode(), HardwareGreedMode::Yielding);
        let yielding_plan = super::resolve_htap_morsel_plan(&rt.db(), total_rows);
        assert_eq!(yielding_plan.workers, 1);

        let yielded = extract(
            "SELECT region, COUNT(*) AS cnt, SUM(score) AS sum_score, AVG(weight) AS avg_weight \
             FROM events GROUP BY region",
        );
        assert_eq!(yielded, legacy);
    }

    #[test]
    fn b71a_limit_offset_and_order_by_fast_path_oracle_parity() {
        let rt = mk_runtime();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt.execute_query("CREATE TABLE orders (id INT, tenant_id INT, amount INT)")
            .unwrap();
        // 25 distinct non-null tenants + 1 NULL tenant group + all-NULL amount group + negative amounts.
        let mut id = 0i64;
        // Group tenant_id = NULL with mixed amounts (50, NULL, -10 -> sum 40, avg 20.0, cnt 3)
        for amt in [Some(50), None, Some(-10)] {
            id += 1;
            let amt_sql = amt.map_or("NULL".to_string(), |v| v.to_string());
            rt.execute_query(&format!(
                "INSERT INTO orders (id, tenant_id, amount) VALUES ({id}, NULL, {amt_sql})"
            ))
            .unwrap();
        }
        // Group tenant_id = 0 with ALL-NULL amounts (cnt 2, sum NULL, avg NULL)
        for _ in 0..2 {
            id += 1;
            rt.execute_query(&format!(
                "INSERT INTO orders (id, tenant_id, amount) VALUES ({id}, 0, NULL)"
            ))
            .unwrap();
        }
        // Group tenant_id = -5 with negative values (-30, -20 -> sum -50, avg -25.0, cnt 2)
        for amt in [-30, -20] {
            id += 1;
            rt.execute_query(&format!(
                "INSERT INTO orders (id, tenant_id, amount) VALUES ({id}, -5, {amt})"
            ))
            .unwrap();
        }
        // Groups 1..=25 with deterministic sums including intentional ties (t and t+10 share sum for some t)
        for t in 1..=25i64 {
            let base = if t <= 10 { (t % 5) * 100 } else { t * 17 };
            for j in 0..3i64 {
                id += 1;
                let val = base + j * 10;
                rt.execute_query(&format!(
                    "INSERT INTO orders (id, tenant_id, amount) VALUES ({id}, {t}, {val})"
                ))
                .unwrap();
            }
        }

        let extract_rows = |sql: &str, cols: &[&str]| -> Vec<Vec<Value>> {
            let res = rt
                .execute_query(sql)
                .unwrap_or_else(|e| panic!("query failed `{sql}`: {e}"));
            res.result
                .records
                .iter()
                .map(|rec| {
                    cols.iter()
                        .map(|c| rec.get(c).cloned().unwrap_or(Value::Null))
                        .collect()
                })
                .collect()
        };

        // Compare fast path (no HAVING) against reference generic path (`HAVING COUNT(*) > 0`),
        // proving BOTH exact oracle parity AND that the fast path actually executed (hit +1)!
        let cases: &[(&str, &str, &[&str])] = &[
            (
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                 FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10",
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                 FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id ASC LIMIT 10",
                &["tenant_id", "cnt", "total", "mean"],
            ),
            (
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                 FROM orders GROUP BY tenant_id ORDER BY tenant_id DESC LIMIT 10",
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                 FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id DESC LIMIT 10",
                &["tenant_id", "cnt", "total", "mean"],
            ),
            (
                "SELECT tenant_id AS tid, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM orders GROUP BY tenant_id ORDER BY tid ASC LIMIT 10 OFFSET 5",
                "SELECT tenant_id AS tid, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tid ASC LIMIT 10 OFFSET 5",
                &["tid", "cnt", "total"],
            ),
            (
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 0",
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id ASC LIMIT 0",
                &["tenant_id", "cnt", "total"],
            ),
            (
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 1",
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id ASC LIMIT 1",
                &["tenant_id", "cnt", "total"],
            ),
            (
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10 OFFSET 99",
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id ASC LIMIT 10 OFFSET 99",
                &["tenant_id", "cnt", "total"],
            ),
            (
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                 FROM orders GROUP BY tenant_id ORDER BY total DESC, tenant_id ASC LIMIT 10 OFFSET 5",
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                 FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY total DESC, tenant_id ASC LIMIT 10 OFFSET 5",
                &["tenant_id", "cnt", "total", "mean"],
            ),
            (
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                 FROM orders GROUP BY tenant_id ORDER BY SUM(amount) DESC, tenant_id ASC LIMIT 10",
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                 FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY SUM(amount) DESC, tenant_id ASC LIMIT 10",
                &["tenant_id", "cnt", "total", "mean"],
            ),
            (
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                 FROM orders GROUP BY tenant_id ORDER BY AVG(amount) ASC, tenant_id DESC LIMIT 8 OFFSET 2",
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                 FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY AVG(amount) ASC, tenant_id DESC LIMIT 8 OFFSET 2",
                &["tenant_id", "cnt", "total", "mean"],
            ),
            (
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM orders GROUP BY tenant_id ORDER BY COUNT(*) DESC, tenant_id ASC LIMIT 5",
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY COUNT(*) DESC, tenant_id ASC LIMIT 5",
                &["tenant_id", "cnt", "total"],
            ),
        ];

        for &(fast_sql, oracle_sql, cols) in cases {
            let hits_before = super::fast_single_col_numeric_agg_hits();
            let fast_rows = extract_rows(fast_sql, cols);
            let hits_after = super::fast_single_col_numeric_agg_hits();
            assert_eq!(
                hits_after - hits_before,
                1,
                "expected fast path to execute for `{fast_sql}`"
            );

            let oracle_hits_before = super::fast_single_col_numeric_agg_hits();
            let oracle_rows = extract_rows(oracle_sql, cols);
            let oracle_hits_after = super::fast_single_col_numeric_agg_hits();
            assert_eq!(
                oracle_hits_after - oracle_hits_before,
                0,
                "HAVING negative control MUST NOT enter fast path for `{oracle_sql}`"
            );

            assert_eq!(
                fast_rows, oracle_rows,
                "fast path vs generic oracle mismatch for `{fast_sql}`"
            );
        }

        // Unordered LIMIT / OFFSET also hits fast path and returns exact cardinality.
        let hits_before = super::fast_single_col_numeric_agg_hits();
        let unord = rt
            .execute_query(
                "SELECT tenant_id, COUNT(*) AS cnt FROM orders GROUP BY tenant_id LIMIT 7 OFFSET 3",
            )
            .expect("unordered limit/offset ok");
        assert_eq!(super::fast_single_col_numeric_agg_hits() - hits_before, 1);
        assert_eq!(unord.result.records.len(), 7);

        let hits_before = super::fast_single_col_numeric_agg_hits();
        let unord_zero = rt
            .execute_query(
                "SELECT tenant_id, COUNT(*) AS cnt FROM orders GROUP BY tenant_id LIMIT 0",
            )
            .expect("unordered limit 0 ok");
        assert_eq!(super::fast_single_col_numeric_agg_hits() - hits_before, 1);
        assert!(unord_zero.result.records.is_empty());

        // Real HAVING filter negative control: returns filtered groups via generic path (0 fast hits).
        let hits_before = super::fast_single_col_numeric_agg_hits();
        let having_res = extract_rows(
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id \
             HAVING SUM(amount) < 0 ORDER BY tenant_id ASC LIMIT 5",
            &["tenant_id", "total"],
        );
        assert_eq!(super::fast_single_col_numeric_agg_hits() - hits_before, 0);
        assert_eq!(
            having_res,
            vec![vec![Value::Integer(-5), Value::Integer(-50)]]
        );
    }

    #[test]
    fn b71a_empty_all_null_overflow_and_materialization_budget_parity() {
        // 1. Empty table with ORDER BY + LIMIT / OFFSET hits fast path cleanly.
        let rt_empty = mk_runtime();
        rt_empty
            .execute_query("CREATE TABLE empty_t (tenant_id INT, amount INT)")
            .unwrap();
        let hits_before = super::fast_single_col_numeric_agg_hits();
        let r = rt_empty
            .execute_query(
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total \
                 FROM empty_t GROUP BY tenant_id ORDER BY tenant_id LIMIT 10 OFFSET 2",
            )
            .unwrap();
        assert_eq!(super::fast_single_col_numeric_agg_hits() - hits_before, 1);
        assert!(r.result.records.is_empty());

        // 2. All-NULL group key and signed negative / i64-overflow sums match generic oracle.
        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE edge_t (id INT, tenant_id INT, amount BIGINT)")
            .unwrap();
        let half_max = i64::MAX / 2;
        let rows = [
            (1, "NULL", "NULL"),
            (2, "NULL", "NULL"),
            (3, "-100", "-4000000000000"),
            (4, "-100", "-5000000000000"),
            (5, "1", &half_max.to_string()),
            (6, "1", &half_max.to_string()),
            (7, "1", &half_max.to_string()),
        ];
        for (id, t, a) in rows {
            rt.execute_query(&format!(
                "INSERT INTO edge_t (id, tenant_id, amount) VALUES ({id}, {t}, {a})"
            ))
            .unwrap();
        }
        let fast_sql =
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                        FROM edge_t GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10";
        let oracle_sql = "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                          FROM edge_t GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id ASC LIMIT 10";
        let hits_before = super::fast_single_col_numeric_agg_hits();
        let fast = rt.execute_query(fast_sql).unwrap();
        assert_eq!(super::fast_single_col_numeric_agg_hits() - hits_before, 1);
        let oracle = rt.execute_query(oracle_sql).unwrap();
        assert_eq!(fast.result.records.len(), oracle.result.records.len());
        for (f, o) in fast.result.records.iter().zip(oracle.result.records.iter()) {
            for col in ["tenant_id", "cnt", "total", "mean"] {
                assert_eq!(f.get(col), o.get(col), "column `{col}` mismatch");
            }
        }
        // Verify overflow sum produced Float (not wrapped i64) and all-NULL group produced Null sum/avg.
        let null_row = fast
            .result
            .records
            .iter()
            .find(|r| r.get("tenant_id") == Some(&Value::Null))
            .expect("NULL group present");
        assert_eq!(null_row.get("cnt"), Some(&Value::Integer(2)));
        assert_eq!(null_row.get("total"), Some(&Value::Null));
        assert_eq!(null_row.get("mean"), Some(&Value::Null));
        let overflow_row = fast
            .result
            .records
            .iter()
            .find(|r| r.get("tenant_id") == Some(&Value::Integer(1)))
            .expect("overflow group present");
        assert!(
            matches!(overflow_row.get("total"), Some(Value::Float(v)) if *v > i64::MAX as f64),
            "expected Float on i64 overflow sum, got {:?}",
            overflow_row.get("total")
        );

        // 3. Tight materialization budget STILL fails closed even with LIMIT 0 / LIMIT 2!
        let rt_budget = mk_runtime();
        rt_budget
            .execute_query("CREATE TABLE budget_t (tenant_id INT, amount INT)")
            .unwrap();
        for t in 0..20i64 {
            rt_budget
                .execute_query(&format!(
                    "INSERT INTO budget_t (tenant_id, amount) VALUES ({t}, 10)"
                ))
                .unwrap();
        }
        rt_budget
            .execute_query("SET CONFIG stream.executor.max_materialized_rows = 5")
            .unwrap();
        for lim in [0, 2] {
            let err = rt_budget
                .execute_query(&format!(
                    "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total \
                     FROM budget_t GROUP BY tenant_id ORDER BY tenant_id LIMIT {lim}"
                ))
                .expect_err("tight materialization ceiling must fail closed even with small LIMIT");
            assert!(
                matches!(
                    err,
                    crate::api::RedDBError::MaterializationLimitExceeded { .. }
                ),
                "expected MaterializationLimitExceeded, got {err:?}"
            );
        }
    }

    /// The same question through the fast reader and, with `HAVING`, through
    /// the full reader.
    fn assert_filtered_group_by(rt: &RedDBRuntime, stage: &str, condition: &str, fast: u64) {
        let select = "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
                      FROM sales WHERE";
        let hits_before = super::fast_single_col_numeric_agg_hits();
        let got = rt
            .execute_query(&format!("{select} {condition} GROUP BY grp ORDER BY grp"))
            .unwrap_or_else(|e| panic!("{stage}: `{condition}`: {e}"));
        assert_eq!(
            super::fast_single_col_numeric_agg_hits() - hits_before,
            fast,
            "{stage}: `{condition}` took another path"
        );
        let want = rt
            .execute_query(&format!(
                "{select} {condition} GROUP BY grp HAVING COUNT(*) > 0 ORDER BY grp"
            ))
            .unwrap();
        let rows = |result: &crate::runtime::RuntimeQueryResult| {
            result
                .result
                .records
                .iter()
                .map(|record| {
                    ["grp", "cnt", "total", "mean"].map(|column| record.get(column).cloned())
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(rows(&got), rows(&want), "{stage}: `{condition}`");
    }

    const FILTERED_GROUP_BY_CONDITIONS: [&str; 9] = [
        "amount >= 30",
        "amount > 30 AND amount < 90",
        "amount BETWEEN 30 AND 90",
        "amount = 30",
        "amount >= 90 AND amount < 30",
        "other <= 5",
        "amount >= 30 AND other < 7",
        "grp >= 3",
        "grp >= 3 AND other >= 2",
    ];

    fn seed_filtered_group_by(rt: &RedDBRuntime, rows: i64) {
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt.execute_query(
            "CREATE TABLE sales (id INT PRIMARY KEY, grp INT, amount INT, other INT, name TEXT)",
        )
        .unwrap();
        for start in (0..rows).step_by(1000) {
            let values: Vec<String> = (start..(start + 1000).min(rows))
                .map(|id| {
                    let or_null = |null: bool, value: i64| {
                        if null {
                            "NULL".to_string()
                        } else {
                            value.to_string()
                        }
                    };
                    format!(
                        "({id}, {}, {}, {}, 'n{}')",
                        or_null(id % 251 == 0, id % 13),
                        or_null(id % 97 == 0, (id * 7) % 130 - 20),
                        or_null(id % 89 == 0, id % 11),
                        id % 5
                    )
                })
                .collect();
            rt.execute_query(&format!(
                "INSERT INTO sales (id, grp, amount, other, name) VALUES {}",
                values.join(",")
            ))
            .unwrap();
        }
    }

    #[test]
    fn filtered_group_by_in_memory_matches_the_full_reader() {
        let rt = RedDBRuntime::in_memory().unwrap();
        seed_filtered_group_by(&rt, 3_000);
        for condition in FILTERED_GROUP_BY_CONDITIONS {
            assert_filtered_group_by(&rt, "in memory", condition, 1);
        }
    }

    #[test]
    fn filtered_group_by_on_saved_rows_matches_the_full_reader() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("filtered-group-by.rdb");
        {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
            seed_filtered_group_by(&rt, 17_000);
            rt.checkpoint().unwrap();
        }
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        let stats = || rt.inner.memory_accounting.elastic_sql_projections().stats();

        // The first pass reads the saved rows, the second builds the cached
        // projection and the third reads it.
        for pass in 0..3 {
            for condition in FILTERED_GROUP_BY_CONDITIONS {
                assert_filtered_group_by(&rt, &format!("saved, pass {pass}"), condition, 1);
            }
        }
        let built = stats();
        assert!(built.hits > 0, "no query used the cache: {built:?}");

        // Changed, new and deleted rows on top of the saved ones.
        rt.execute_query("UPDATE sales SET amount = amount + 40 WHERE id < 300")
            .unwrap();
        rt.execute_query("UPDATE sales SET amount = NULL WHERE id BETWEEN 400 AND 420")
            .unwrap();
        rt.execute_query("DELETE FROM sales WHERE id BETWEEN 500 AND 700")
            .unwrap();
        rt.execute_query(
            "INSERT INTO sales (id, grp, amount, other, name) VALUES \
             (90001, 3, 30, 1, 'x'), (90002, 99, 31, 6, 'x'), (90003, NULL, NULL, NULL, 'x')",
        )
        .unwrap();
        for pass in 0..3 {
            for condition in FILTERED_GROUP_BY_CONDITIONS {
                assert_filtered_group_by(&rt, &format!("changed, pass {pass}"), condition, 1);
            }
        }

        rt.checkpoint().unwrap();
        for pass in 0..3 {
            for condition in FILTERED_GROUP_BY_CONDITIONS {
                assert_filtered_group_by(&rt, &format!("saved again, pass {pass}"), condition, 1);
            }
        }
    }

    #[test]
    fn filtered_group_by_shares_the_cache_of_the_plain_one() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("shared-projection.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        seed_filtered_group_by(&rt, 5_000);
        rt.checkpoint().unwrap();
        let stats = || rt.inner.memory_accounting.elastic_sql_projections().stats();
        let plain = "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM sales GROUP BY grp";
        for _ in 0..3 {
            rt.execute_query(plain).unwrap();
        }
        let before = stats();
        assert_eq!(before.cached_entries, 1, "{before:?}");
        rt.execute_query(
            "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM sales \
             WHERE amount >= 30 GROUP BY grp",
        )
        .unwrap();
        let after = stats();
        assert_eq!(after.cached_entries, 1, "{after:?}");
        assert_eq!(after.hits, before.hits + 1, "{after:?}");
    }

    #[test]
    fn other_conditions_keep_the_full_reader() {
        let rt = RedDBRuntime::in_memory().unwrap();
        seed_filtered_group_by(&rt, 2_000);
        for condition in [
            "name = 'n1'",
            "amount <> 30",
            "amount >= 30 OR other = 1",
            "amount IS NULL",
            "amount >= other",
            "amount >= 9007199254740993",
            "amount >= 30 AND name = 'n1'",
        ] {
            assert_filtered_group_by(&rt, "full reader", condition, 0);
        }
    }

    #[test]
    fn connections_build_a_projection_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("one-build.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        seed_filtered_group_by(&rt, 17_000);
        rt.checkpoint().unwrap();
        let sql = "SELECT grp, COUNT(*) AS cnt FROM sales WHERE amount >= 30 GROUP BY grp";
        let count = |rt: &RedDBRuntime| -> i64 {
            rt.execute_query(sql)
                .unwrap()
                .result
                .records
                .iter()
                .map(|record| match record.get("cnt") {
                    Some(reddb_types::Value::Integer(n)) => *n,
                    other => panic!("count: {other:?}"),
                })
                .sum()
        };
        let want = (0..17_000i64)
            .filter(|id| id % 97 != 0 && (id * 7) % 130 - 20 >= 30)
            .count() as i64;
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..10 {
                        assert_eq!(count(&rt), want);
                    }
                });
            }
        });
        let stats = rt.inner.memory_accounting.elastic_sql_projections().stats();
        assert_eq!(stats.cached_entries, 1, "{stats:?}");
        assert_eq!(stats.builds, 1, "{stats:?}");
    }

    #[test]
    fn cached_numbers_keep_their_value_and_type() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("typed-projection.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt.execute_query(
            "CREATE TABLE typed (id INT PRIMARY KEY, grp TEXT, price FLOAT, big BIGINT)",
        )
        .unwrap();
        for start in (0..3_000i64).step_by(1000) {
            let values: Vec<String> = (start..start + 1000)
                .map(|id| {
                    let price = match id % 4 {
                        0 => "NULL".to_string(),
                        1 => format!("{}.0", id % 50),
                        2 => format!("-{}.25", id % 50),
                        _ => format!("{}.5", id % 50),
                    };
                    let big = if id % 3 == 0 {
                        9_007_199_254_740_993 + id
                    } else {
                        id
                    };
                    format!("({id}, 'g{}', {price}, {big})", id % 7)
                })
                .collect();
            rt.execute_query(&format!(
                "INSERT INTO typed (id, grp, price, big) VALUES {}",
                values.join(",")
            ))
            .unwrap();
        }
        rt.checkpoint().unwrap();
        let ask = |tail: &str| {
            let result = rt
                .execute_query(&format!(
                    "SELECT grp, MIN(price) AS low, MAX(price) AS top, MIN(big) AS small,                      MAX(big) AS large FROM typed GROUP BY grp {tail}"
                ))
                .unwrap();
            let mut rows: Vec<String> = result
                .result
                .records
                .iter()
                .map(|record| {
                    format!(
                        "{:?}",
                        ["grp", "low", "top", "small", "large"].map(|column| record.get(column))
                    )
                })
                .collect();
            rows.sort();
            rows
        };
        let want = ask("HAVING COUNT(*) > 0");
        assert_eq!(want.len(), 7);
        for pass in 0..4 {
            assert_eq!(ask(""), want, "pass {pass}");
        }
        let stats = rt.inner.memory_accounting.elastic_sql_projections().stats();
        assert!(stats.hits > 0, "no query used the cache: {stats:?}");
    }

    #[test]
    fn a_projection_that_cannot_be_built_is_not_tried_on_every_query() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("failing-projection.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt.execute_query("CREATE TABLE prices (id INT PRIMARY KEY, grp INT, price DECIMAL)")
            .unwrap();
        for start in (0..2_000i64).step_by(1000) {
            let values: Vec<String> = (start..start + 1000)
                .map(|id| format!("({id}, {}, {}.25)", id % 5, id % 90))
                .collect();
            rt.execute_query(&format!(
                "INSERT INTO prices (id, grp, price) VALUES {}",
                values.join(",")
            ))
            .unwrap();
        }
        rt.checkpoint().unwrap();
        for _ in 0..40 {
            let result = rt
                .execute_query(
                    "SELECT grp, COUNT(*) AS cnt, SUM(price) AS total FROM prices GROUP BY grp",
                )
                .unwrap();
            assert_eq!(result.result.records.len(), 5);
        }
        let stats = rt.inner.memory_accounting.elastic_sql_projections().stats();
        assert_eq!(stats.builds, 0, "{stats:?}");
        assert!(
            (2..=7).contains(&stats.fallback_unsupported_value),
            "{stats:?}"
        );
    }

    /// Counts, sums and filtered counts per group, from the rows themselves.
    fn assert_totals_from_rows(rt: &RedDBRuntime, group_type: &str, value_type: &str, odd: usize) {
        let odd_group = "a rather long group name ".repeat(200);
        rt.execute_query("DROP TABLE IF EXISTS mixed").unwrap();
        rt.execute_query(&format!(
            "CREATE TABLE mixed (id INT PRIMARY KEY, grp {group_type}, amount {value_type})"
        ))
        .unwrap();
        let mut want: HashMap<String, (i64, i128)> = HashMap::new();
        let mut rows = Vec::new();
        for id in 0..2_500usize {
            let text = group_type == "TEXT";
            let (group, amount) = match (id == odd, text) {
                (true, true) => (odd_group.clone(), 5),
                (true, false) => ("4".to_string(), 9_007_199_254_740_993i64),
                (false, _) => ((id % 6).to_string(), (id % 90) as i64),
            };
            let total = want.entry(group.clone()).or_default();
            total.0 += 1;
            total.1 += i128::from(amount);
            let group = if text { format!("'{group}'") } else { group };
            rows.push(format!("({id}, {group}, {amount})"));
        }
        for part in rows.chunks(500) {
            rt.execute_query(&format!(
                "INSERT INTO mixed (id, grp, amount) VALUES {}",
                part.join(",")
            ))
            .unwrap();
        }
        rt.checkpoint().unwrap();
        let conditions = if value_type.starts_with("UNSIGNED") {
            vec![""]
        } else {
            vec!["", "WHERE amount >= 0"]
        };
        for condition in conditions {
            for pass in 0..4 {
                let result = rt
                    .execute_query(&format!(
                        "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM mixed \
                         {condition} GROUP BY grp"
                    ))
                    .unwrap();
                let got: HashMap<String, (i64, i128)> = result
                    .result
                    .records
                    .iter()
                    .map(|record| {
                        let number = |column: &str| match record.get(column) {
                            Some(Value::Integer(n) | Value::BigInt(n)) => i128::from(*n),
                            Some(Value::UnsignedInteger(n)) => i128::from(*n),
                            other => panic!("{column}: {other:?}"),
                        };
                        let group = match record.get("grp") {
                            Some(Value::Text(text)) => text.to_string(),
                            _ => number("grp").to_string(),
                        };
                        (group, (number("cnt") as i64, number("total")))
                    })
                    .collect();
                assert!(
                    got == want,
                    "{group_type}/{value_type}, odd row {odd}, `{condition}`, pass {pass}"
                );
            }
        }
    }

    /// One row in a block needs the full reader, all others do not.
    #[test]
    fn one_unusual_row_in_a_block_keeps_totals_exact() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("one-unusual-row.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        for odd in [0, 700, 1_023, 1_024, 2_499] {
            assert_totals_from_rows(&rt, "INT", "BIGINT", odd);
            assert_totals_from_rows(&rt, "INT", "UNSIGNED INTEGER", odd);
            assert_totals_from_rows(&rt, "TEXT", "BIGINT", odd);
        }
        let stats = rt.inner.memory_accounting.elastic_sql_projections().stats();
        assert!(stats.hits > 0, "no query used the cache: {stats:?}");
    }

    /// Every statement moves one row to another group, so all groups together
    /// keep their count and sum in every state that a reader may see.
    #[test]
    fn cached_totals_stay_constant_beside_writers() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("beside-writers.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        seed_filtered_group_by(&rt, 12_000);
        rt.checkpoint().unwrap();
        let ask = || {
            let result = rt
                .execute_query(
                    "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM sales \
                     WHERE amount >= 30 GROUP BY grp",
                )
                .unwrap();
            let sum = |column: &str| -> i64 {
                result
                    .result
                    .records
                    .iter()
                    .map(|record| match record.get(column) {
                        Some(Value::Integer(n)) => *n,
                        other => panic!("{column}: {other:?}"),
                    })
                    .sum()
            };
            (sum("cnt"), sum("total"))
        };
        let want = ask();
        let stop = AtomicBool::new(false);
        let (reads, writes) = (AtomicU64::new(0), AtomicU64::new(0));
        std::thread::scope(|scope| {
            for writer in 0..2i64 {
                let (rt, stop, writes) = (&rt, &stop, &writes);
                scope.spawn(move || {
                    let started = std::time::Instant::now();
                    let mut step = writer;
                    while !stop.load(Ordering::Relaxed)
                        && started.elapsed() < std::time::Duration::from_secs(60)
                    {
                        step += 2;
                        let id = (step * 7_919) % 12_000;
                        rt.execute_query(&format!(
                            "UPDATE sales SET grp = {} WHERE id = {id}",
                            step % 13
                        ))
                        .unwrap();
                        writes.fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
            let readers: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        let started = std::time::Instant::now();
                        while started.elapsed() < std::time::Duration::from_secs(4) {
                            let got = ask();
                            if got != want {
                                stop.store(true, Ordering::Relaxed);
                                panic!("a reader saw {got:?} instead of {want:?}");
                            }
                            reads.fetch_add(1, Ordering::Relaxed);
                        }
                    })
                })
                .collect();
            for _ in 0..3 {
                std::thread::sleep(std::time::Duration::from_secs(1));
                rt.checkpoint().unwrap();
            }
            let results: Vec<_> = readers.into_iter().map(|reader| reader.join()).collect();
            stop.store(true, Ordering::Relaxed);
            for result in results {
                result.unwrap();
            }
        });
        assert_eq!(ask(), want);
        let stats = rt.inner.memory_accounting.elastic_sql_projections().stats();
        println!(
            "{} reads beside {} updates: {stats:?}",
            reads.load(Ordering::Relaxed),
            writes.load(Ordering::Relaxed)
        );
        assert!(stats.repairs > 0, "{stats:?}");
        assert!(stats.hits > stats.fallbacks, "{stats:?}");
    }

    const ALL_AMOUNTS: &str = "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM sales \
         WHERE amount >= -1000000 GROUP BY grp";
    const LARGE_AMOUNTS: &str = "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM sales \
         WHERE amount >= 30 GROUP BY grp";

    fn run_sql(rt: &RedDBRuntime, sql: &str) -> u64 {
        rt.execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .affected_rows
    }

    /// `COUNT(*)` and `SUM(amount)` over all groups of the answer.
    fn count_and_sum(rt: &RedDBRuntime, sql: &str) -> (i64, i64) {
        let answer = rt
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let mut totals = (0, 0);
        for record in &answer.result.records {
            let number = |name: &str| match record.get(name) {
                Some(Value::Integer(number) | Value::BigInt(number)) => *number,
                Some(Value::UnsignedInteger(number)) => *number as i64,
                Some(Value::Float(number)) => *number as i64,
                other => panic!("{name}: {other:?}"),
            };
            totals.0 += number("cnt");
            totals.1 += number("total");
        }
        totals
    }

    /// Runs `work` on its own thread and connection.
    fn on_connection<T: Send + 'static>(
        connection: u64,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> std::thread::JoinHandle<T> {
        std::thread::spawn(move || {
            crate::runtime::mvcc::set_current_connection_id(connection);
            let result = work();
            crate::runtime::mvcc::clear_current_connection_id();
            result
        })
    }

    /// A change of any schema gives the queries a new key. The projection of
    /// the old one must not stay in memory.
    #[test]
    fn a_new_schema_replaces_the_cached_projections() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("new-schema.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        seed_filtered_group_by(&rt, 5_000);
        rt.checkpoint().unwrap();
        let mut answers = Vec::new();
        for turn in 0..3 {
            run_sql(&rt, &format!("CREATE TABLE other_{turn} (id INT)"));
            for _ in 0..3 {
                answers.push(count_and_sum(&rt, LARGE_AMOUNTS));
            }
            let stats = rt.inner.memory_accounting.elastic_sql_projections().stats();
            assert_eq!(stats.cached_entries, 1, "turn {turn}: {stats:?}");
        }
        answers.dedup();
        assert_eq!(answers.len(), 1, "{answers:?}");
    }

    /// A change that comes while a query repairs the cache is hidden from that
    /// query, and the next one shows it.
    #[test]
    fn a_change_during_a_repair_shows_in_the_next_query() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("change-during-repair.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        seed_filtered_group_by(&rt, 12_000);
        run_sql(&rt, "UPDATE sales SET amount = 1000 WHERE id IN (1, 2, 14)");
        rt.checkpoint().unwrap();
        let cache = || rt.inner.memory_accounting.elastic_sql_projections();
        for _ in 0..3 {
            count_and_sum(&rt, ALL_AMOUNTS);
        }
        let (rows, mut sum) = count_and_sum(&rt, ALL_AMOUNTS);
        assert!(cache().stats().hits > 0, "{:?}", cache().stats());

        // The statements of another connection, and what they add to the sum.
        let changes: [(&'static [&'static str], i64); 6] = [
            (&["UPDATE sales SET amount = 2000 WHERE id = 1"], 1_000),
            (
                &[
                    "UPDATE sales SET amount = 5000 WHERE id = 1",
                    "VACUUM sales",
                ],
                3_000,
            ),
            (
                &[
                    "BEGIN",
                    "UPDATE sales SET amount = 9000 WHERE id = 1",
                    "ROLLBACK",
                ],
                0,
            ),
            (
                &[
                    "BEGIN",
                    "DELETE FROM sales WHERE id = 1",
                    "INSERT INTO sales (id, grp, amount, other, name) VALUES (20001, 1, 4000, 1, 'n1')",
                    "COMMIT",
                ],
                -1_000,
            ),
            (
                &[
                    "BEGIN",
                    "UPDATE sales SET amount = amount - 500 WHERE id = 20001",
                    "UPDATE sales SET amount = amount + 500 WHERE id = 2",
                    "COMMIT",
                ],
                0,
            ),
            // NULL leaves the range of the condition.
            (&["UPDATE sales SET amount = NULL WHERE id = 14"], -1_000),
        ];
        for (turn, (statements, difference)) in changes.into_iter().enumerate() {
            // Something to repair.
            run_sql(&rt, "UPDATE sales SET amount = amount + 1 WHERE id = 27");
            sum += 1;
            let changed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (other, done) = (rt.clone(), std::sync::Arc::clone(&changed));
            cache().test_hooks.set_change_after_cut(move || {
                let (finished, is_finished) = std::sync::mpsc::channel();
                let writer = on_connection(73_400, move || {
                    for sql in statements {
                        run_sql(&other, sql);
                    }
                    let _ = finished.send(());
                });
                if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                    is_finished.recv_timeout(std::time::Duration::from_secs(60))
                {
                    panic!("{statements:?} waits for the reader");
                }
                writer.join().expect("the other connection");
                done.store(true, std::sync::atomic::Ordering::SeqCst);
            });
            let during = count_and_sum(&rt, ALL_AMOUNTS);
            assert!(
                changed.load(std::sync::atomic::Ordering::SeqCst),
                "turn {turn}: no repair, {:?}",
                cache().stats()
            );
            assert_eq!(during, (rows, sum), "turn {turn}: the query beside it");
            sum += difference;
            let left = i64::from(turn == 5);
            for _ in 0..2 {
                assert_eq!(
                    count_and_sum(&rt, ALL_AMOUNTS),
                    (rows - left, sum),
                    "turn {turn}: the next query"
                );
            }
        }

        // The test can fail: a query that does not wait for the change list
        // gives the old sum.
        run_sql(&rt, "UPDATE sales SET amount = amount + 1 WHERE id = 27");
        let ignore = |on| {
            cache()
                .test_hooks
                .ignore_changes
                .store(on, std::sync::atomic::Ordering::SeqCst)
        };
        ignore(true);
        assert_eq!(count_and_sum(&rt, ALL_AMOUNTS), (rows - 1, sum));
        ignore(false);
        assert_eq!(count_and_sum(&rt, ALL_AMOUNTS), (rows - 1, sum + 1));
    }

    /// Readers beside writers that never change the count or the sum of a
    /// committed state, with new segments, `VACUUM` and checkpoints between.
    #[test]
    fn the_cache_shows_whole_transactions_beside_writers() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("cache-beside-writers.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        // Few rows: a transaction reads the whole table for each statement.
        seed_filtered_group_by(&rt, 2_000);
        // Pairs of the same group: one of the two always has 100, the other 0.
        run_sql(&rt, "UPDATE sales SET grp = 1, amount = 100 WHERE id < 100");
        run_sql(
            &rt,
            "UPDATE sales SET grp = 1, amount = 0 WHERE id BETWEEN 100 AND 199",
        );
        rt.checkpoint().unwrap();
        // Rows that are only in memory.
        for start in (12_000..13_000).step_by(500) {
            let values: Vec<String> = (start..start + 500)
                .map(|id| format!("({id}, {}, 50, 1, 'n1')", id % 13))
                .collect();
            run_sql(
                &rt,
                &format!(
                    "INSERT INTO sales (id, grp, amount, other, name) VALUES {}",
                    values.join(",")
                ),
            );
        }
        let table = rt.db().store().get_collection("sales").expect("sales");
        table.force_seal().expect("seal");
        for sql in [ALL_AMOUNTS, LARGE_AMOUNTS] {
            for _ in 0..3 {
                count_and_sum(&rt, sql);
            }
        }
        let all = count_and_sum(&rt, ALL_AMOUNTS);
        let large = count_and_sum(&rt, LARGE_AMOUNTS);
        let before = rt.inner.memory_accounting.elastic_sql_projections().stats();
        assert!(before.hits > 0, "{before:?}");

        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let conflicts = std::sync::Arc::new(AtomicU64::new(0));
        // Repeats a transaction until the end and tells it which turn it is and
        // whether the last one was stored. Returns how many were.
        let transactions =
            |connection: u64, statements: fn(u64) -> Vec<String>, end: &'static str| {
                let (rt, stop, conflicts) = (rt.clone(), stop.clone(), conflicts.clone());
                on_connection(connection, move || {
                    let mut stored = 0u64;
                    while !stop.load(Ordering::Acquire) {
                        run_sql(&rt, "BEGIN");
                        let written = statements(stored)
                            .iter()
                            .try_for_each(|sql| rt.execute_query(sql).map(|_| ()))
                            .and_then(|()| rt.execute_query(end).map(|_| ()));
                        match written {
                            Ok(()) => stored += 1,
                            Err(error) => {
                                assert!(error.to_string().contains("conflict"), "{error}");
                                conflicts.fetch_add(1, Ordering::Relaxed);
                                let _ = rt.execute_query("ROLLBACK");
                            }
                        }
                    }
                    stored
                })
            };
        let writers = [
            // Moves the 100 of a pair to the other row, and later back.
            transactions(
                73_501,
                |turn| {
                    let pair = turn % 100;
                    let (from, to) = if turn / 100 % 2 == 0 {
                        (pair, pair + 100)
                    } else {
                        (pair + 100, pair)
                    };
                    vec![
                        format!("UPDATE sales SET amount = 0 WHERE id = {from}"),
                        format!("UPDATE sales SET amount = 100 WHERE id = {to}"),
                    ]
                },
                "COMMIT",
            ),
            transactions(
                73_502,
                |turn| {
                    let first = 200 + turn * 4 % 400;
                    vec![
                        format!(
                            "UPDATE sales SET amount = 1000 WHERE id BETWEEN {first} AND {}",
                            first + 3
                        ),
                        format!("DELETE FROM sales WHERE id = {}", first + 1),
                    ]
                },
                "ROLLBACK",
            ),
            // Replaces a row with a new one of the same amount and group.
            transactions(
                73_503,
                |turn| {
                    let old = 12_000 + turn;
                    vec![
                        format!("DELETE FROM sales WHERE id = {old}"),
                        format!(
                            "INSERT INTO sales (id, grp, amount, other, name) \
                             VALUES ({}, 1, 50, 1, 'n1')",
                            old + 1_000
                        ),
                    ]
                },
                "COMMIT",
            ),
        ];
        let maintenance = {
            let (rt, stop) = (rt.clone(), stop.clone());
            on_connection(73_510, move || {
                let mut turn = 0;
                while !stop.load(Ordering::Acquire) {
                    turn += 1;
                    rt.db()
                        .store()
                        .get_collection("sales")
                        .expect("sales")
                        .force_seal()
                        .expect("seal");
                    // `VACUUM` stops writers while it builds the indexes again.
                    if turn % 40 == 0 {
                        run_sql(&rt, "VACUUM sales");
                    }
                    if turn % 40 == 20 {
                        rt.checkpoint().unwrap();
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
            })
        };
        let ends = Instant::now() + Duration::from_secs(6);
        let readers: Vec<_> = (0..3)
            .map(|reader| {
                let rt = rt.clone();
                on_connection(73_520 + reader, move || {
                    let mut reads = 0;
                    let mut check = |place: &str| {
                        assert_eq!(count_and_sum(&rt, ALL_AMOUNTS), all, "{place}: all");
                        assert_eq!(count_and_sum(&rt, LARGE_AMOUNTS), large, "{place}: large");
                        reads += 2;
                    };
                    while Instant::now() < ends {
                        if reader > 0 {
                            check("outside a transaction");
                            continue;
                        }
                        run_sql(&rt, "BEGIN");
                        check("first in a transaction");
                        std::thread::sleep(Duration::from_millis(60));
                        check("again in a transaction");
                        run_sql(&rt, "COMMIT");
                    }
                    reads
                })
            })
            .collect();
        let reads: Vec<_> = readers.into_iter().map(|reader| reader.join()).collect();
        stop.store(true, Ordering::Release);
        let stored: Vec<_> = writers.into_iter().map(|writer| writer.join()).collect();
        maintenance.join().expect("maintenance");
        let after = rt.inner.memory_accounting.elastic_sql_projections().stats();
        println!(
            "reads {reads:?}, transactions {stored:?}, conflicts {}, {after:?}",
            conflicts.load(Ordering::Relaxed)
        );
        for reader in reads {
            assert!(reader.expect("reader") > 0);
        }
        for writer in stored {
            assert!(writer.expect("writer") > 0);
        }
        assert!(after.hits > before.hits, "{after:?}");
        assert!(
            after.checked_snapshot_scans > before.checked_snapshot_scans,
            "no reader met a change: {after:?}"
        );
        assert_eq!(count_and_sum(&rt, ALL_AMOUNTS), all, "at the end");
        assert_eq!(count_and_sum(&rt, LARGE_AMOUNTS), large, "at the end");
    }

    #[test]
    fn b71a_backed_checkpoint_reopen_and_elastic_projection_limit_offset_parity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b71a-backed.rdb");
        {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
                .expect("open persistent");
            rt.execute_query("CREATE TABLE sales (id INT PRIMARY KEY, tenant_id INT, amount INT)")
                .unwrap();
            // 17,000 rows across 40 groups (+ 1 NULL group) so checkpointed B-tree leaves
            // exercise backed projected streaming AND warm parallel elastic projection folding.
            let mut id = 0i64;
            for batch in 0..17i64 {
                let mut vals = Vec::with_capacity(1000);
                for j in 0..1000i64 {
                    id += 1;
                    let t_sql = if id % 250 == 0 {
                        "NULL".to_string()
                    } else {
                        ((batch * 1000 + j) % 40).to_string()
                    };
                    let amt = ((id % 70) - 20) * 3;
                    vals.push(format!("({id}, {t_sql}, {amt})"));
                }
                rt.execute_query(&format!(
                    "INSERT INTO sales (id, tenant_id, amount) VALUES {}",
                    vals.join(",")
                ))
                .unwrap();
            }
            rt.checkpoint().expect("checkpoint");
        }

        // Reopen persistent file (all rows now live in paged B-tree backing!).
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
            .expect("reopen persistent");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        assert!(
            rt.db()
                .store()
                .get_collection("sales")
                .expect("sales collection")
                .has_backing(),
            "reopened persistent collection must exercise backed fast path"
        );

        let compare = |fast_sql: &str, oracle_sql: &str| {
            // Execute twice so the second pass also exercises any warm elastic projection path!
            for pass in 0..2 {
                let hits_before = super::fast_single_col_numeric_agg_hits();
                let fast = rt
                    .execute_query(fast_sql)
                    .unwrap_or_else(|e| panic!("backed fast pass {pass} failed `{fast_sql}`: {e}"));
                assert_eq!(
                    super::fast_single_col_numeric_agg_hits() - hits_before,
                    1,
                    "backed fast path must handle `{fast_sql}` on pass {pass}"
                );
                let oracle = rt.execute_query(oracle_sql).unwrap();
                assert_eq!(
                    fast.result.records.len(),
                    oracle.result.records.len(),
                    "row count mismatch on pass {pass} for `{fast_sql}`"
                );
                for (f, o) in fast.result.records.iter().zip(oracle.result.records.iter()) {
                    for col in ["tenant_id", "cnt", "total", "mean"] {
                        assert_eq!(
                            f.get(col),
                            o.get(col),
                            "backed pass {pass} col `{col}` mismatch for `{fast_sql}`"
                        );
                    }
                }
            }
        };

        compare(
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
             FROM sales GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10",
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
             FROM sales GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id ASC LIMIT 10",
        );
        compare(
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
             FROM sales GROUP BY tenant_id ORDER BY tenant_id DESC LIMIT 10 OFFSET 5",
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
             FROM sales GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id DESC LIMIT 10 OFFSET 5",
        );
        compare(
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
             FROM sales GROUP BY tenant_id ORDER BY SUM(amount) DESC, tenant_id ASC LIMIT 10 OFFSET 3",
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
             FROM sales GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY SUM(amount) DESC, tenant_id ASC LIMIT 10 OFFSET 3",
        );
        compare(
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
             FROM sales GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 0",
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
             FROM sales GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id ASC LIMIT 0",
        );
        compare(
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
             FROM sales GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10 OFFSET 100",
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean \
             FROM sales GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id ASC LIMIT 10 OFFSET 100",
        );
        // Confirm repeated backed GROUP BY ... LIMIT queries actually warmed and hit
        // the elastic SQL projection cache (no silent fallback to generic executor).
        let elastic_stats = rt.inner.memory_accounting.elastic_sql_projections().stats();
        assert!(
            elastic_stats.hits > 0,
            "expected elastic SQL projection hits on repeated backed GROUP BY ... LIMIT queries, got {elastic_stats:?}"
        );
    }
}

#[cfg(test)]
mod aggregate_numeric_route_parity_tests {
    use crate::storage::unified::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::collections::HashMap;

    const PLANNER_SUM_QUERY: &str = "SELECT bucket, SUM(value) FROM samples GROUP BY bucket";
    const PLANNER_AVG_QUERY: &str = "SELECT bucket, AVG(value) FROM samples GROUP BY bucket";
    // HAVING is deliberately outside the push-down and parallel fast-path
    // envelopes, so these otherwise equivalent queries force the legacy route.
    const LEGACY_SUM_QUERY: &str =
        "SELECT bucket, SUM(value) FROM samples GROUP BY bucket HAVING COUNT(*) > 0";
    const LEGACY_AVG_QUERY: &str =
        "SELECT bucket, AVG(value) FROM samples GROUP BY bucket HAVING COUNT(*) > 0";

    #[test]
    fn count_hydrates_interned_timeseries_tags() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        runtime.execute_query("CREATE TIMESERIES latency").unwrap();
        let points = (0..12)
            .map(|i| {
                let ts = 1_796_601_600_000_000_000u64 + i * 600_000_000_000;
                format!(r#"('request_ms',{i},{{"shop":"south"}},{ts})"#)
            })
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!(
                "INSERT INTO latency (metric,value,tags,timestamp) VALUES {points}"
            ))
            .unwrap();
        for (shop, expected) in [("south", 12), ("north", 0)] {
            let source = format!("FROM latency WHERE tags.shop = '{shop}'");
            let rows = runtime
                .execute_query(&format!("SELECT value {source}"))
                .unwrap();
            assert_eq!(rows.result.records.len(), expected);
            let count = runtime
                .execute_query(&format!("SELECT COUNT(*) AS n {source}"))
                .unwrap();
            assert_eq!(
                count.result.records[0].get("n"),
                Some(&Value::Integer(expected as i64))
            );
        }
    }

    fn runtime_with_table(value_type: &str) -> RedDBRuntime {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory())
            .expect("in-memory runtime should open");
        runtime
            .execute_query(&format!(
                "CREATE TABLE samples (bucket TEXT, value {value_type})"
            ))
            .expect("table should be created");
        runtime
    }

    fn insert(runtime: &RedDBRuntime, bucket: &str, value: Value) {
        let named = HashMap::from([
            ("bucket".to_string(), Value::text(bucket)),
            ("value".to_string(), value),
        ]);
        let entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: "samples".into(),
                row_id: 0,
            },
            EntityData::Row(RowData {
                columns: Vec::new(),
                named: Some(Box::new(named)),
                schema: None,
            }),
        );
        runtime
            .db()
            .store()
            .insert("samples", entity)
            .expect("typed aggregate input should be inserted");
    }

    fn aggregate_rows(runtime: &RedDBRuntime, query: &str) -> Vec<(String, f64)> {
        let result = runtime
            .execute_query(query)
            .expect("aggregate query should run");
        let aggregate_column = result
            .result
            .columns
            .iter()
            .find(|column| column.as_str() != "bucket")
            .expect("aggregate column label")
            .clone();
        let mut rows = result
            .result
            .records
            .iter()
            .map(|record| {
                let Value::Text(bucket) = record.get("bucket").expect("bucket output") else {
                    panic!("bucket should be text")
                };
                (
                    bucket.to_string(),
                    number(record.get(&aggregate_column).expect("aggregate output")),
                )
            })
            .collect::<Vec<_>>();
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        rows
    }

    fn number(value: &Value) -> f64 {
        match value {
            Value::Integer(value) => *value as f64,
            Value::UnsignedInteger(value) => *value as f64,
            Value::BigInt(value) => *value as f64,
            Value::Float(value) => *value,
            other => panic!("expected numeric aggregate, got {other:?}"),
        }
    }

    #[test]
    fn shared_group_bindings_preserve_aliases_and_output_columns() {
        let runtime = runtime_with_table("INTEGER");
        for (bucket, value) in [("red", -10), ("red", 10), ("blue", 20)] {
            insert(&runtime, bucket, Value::Integer(value));
        }
        let grouped = runtime.execute_query("SELECT bucket AS tenant, SUM(value) AS amount FROM samples GROUP BY TENANT HAVING COUNT(*) > 0 ORDER BY tenant ASC").expect("case-insensitive SELECT alias grouping");
        assert_eq!(grouped.result.columns, ["tenant", "amount"]);
        assert_eq!(grouped.result.records.len(), 2);
        for (record, (tenant, amount)) in grouped
            .result
            .records
            .iter()
            .zip([("blue", 20.0), ("red", 0.0)])
        {
            assert_eq!(record.get("tenant"), Some(&Value::text(tenant)));
            assert_eq!(record.get("bucket"), Some(&Value::text(tenant)));
            assert_eq!(number(record.get("amount").expect("sum alias")), amount);
        }
        let grouped = runtime.execute_query("SELECT SUM(value) AS amount, bucket AS tenant, ABS(value) AS magnitude FROM samples GROUP BY tenant, magnitude HAVING COUNT(*) > 0 ORDER BY tenant ASC").expect("multiple group aliases including a function");
        assert_eq!(grouped.result.columns, ["tenant", "magnitude", "amount"]);
        assert_eq!(grouped.result.records.len(), 2);
        for (record, (tenant, magnitude, amount)) in grouped
            .result
            .records
            .iter()
            .zip([("blue", 20.0, 20.0), ("red", 10.0, 0.0)])
        {
            assert_eq!(record.get("tenant"), Some(&Value::text(tenant)));
            assert_eq!(
                number(record.get("magnitude").expect("function alias")),
                magnitude
            );
            assert_eq!(number(record.get("amount").expect("sum alias")), amount);
        }
        let error = runtime.execute_query("SELECT bucket AS tenant, SUM(value) FROM samples AS s GROUP BY s.tenant HAVING COUNT(*) > 0").expect_err("qualified name cannot resolve to SELECT alias");
        assert!(error.to_string().contains("must appear in GROUP BY"));
    }

    /// The rule, as in PostgreSQL: a name in `GROUP BY` is a column of the table
    /// first, and only then a name of the `SELECT` list. `HAVING` follows it
    /// too. This covers aggregates. Another computed column with the name of a
    /// real one still wins (B-984).
    #[test]
    fn an_aggregate_with_the_name_of_a_column_does_not_replace_it_in_group_by() {
        let runtime = runtime_with_table("INTEGER");
        for (bucket, value) in [("red", -10), ("red", 10), ("blue", 20), ("green", 30)] {
            insert(&runtime, bucket, Value::Integer(value));
        }
        for (having, expected) in [
            ("", vec![("blue", 1), ("green", 1), ("red", 2)]),
            (
                "HAVING COUNT(*) > 0",
                vec![("blue", 1), ("green", 1), ("red", 2)],
            ),
            (
                "HAVING NOT (MIN(value) = 20)",
                vec![("green", 1), ("red", 2)],
            ),
            ("HAVING MAX(value) < 30", vec![("blue", 1), ("red", 2)]),
        ] {
            let sql = format!(
                "SELECT MIN(bucket) AS bucket, COUNT(*) AS n FROM samples GROUP BY bucket {having}"
            );
            let result = runtime.execute_query(&sql).expect(&sql).result;
            assert_eq!(result.columns, ["bucket", "n"], "{sql}");
            let mut rows: Vec<_> = result
                .records
                .iter()
                .map(|row| {
                    let value = |column| row.get(column).expect(column);
                    (value("bucket").plain_text(), number(value("n")))
                })
                .collect();
            rows.sort_by(|left, right| left.0.cmp(&right.0));
            let expected: Vec<_> = expected
                .into_iter()
                .map(|(bucket, n)| (bucket.to_string(), f64::from(n)))
                .collect();
            assert_eq!(rows, expected, "{sql}");
        }
    }

    #[test]
    fn shared_shape_validation_retains_native_h3_admission() {
        let runtime = runtime_with_table("BIGINT");
        for sql in [
            "SELECT H3_PARENT(bucket, 16) AS cell, COUNT(*) FROM samples GROUP BY cell",
            "SELECT COUNT(*) FROM samples GROUP BY H3_PARENT(bucket, 16)",
        ] {
            let error = runtime
                .execute_query(sql)
                .expect_err("invalid native H3 resolution");
            assert!(error
                .to_string()
                .contains("H3_PARENT H3 resolution 16 is invalid"));
        }
    }

    #[test]
    fn hidden_aggregate_parameters_and_visible_aliases_do_not_collide() {
        let runtime = runtime_with_table("BIGINT");
        for (bucket, values) in [("red", [10, 10, 20, 90]), ("blue", [10, 10, 50, 60])] {
            for value in values {
                insert(&runtime, bucket, Value::BigInt(value));
            }
        }
        let percentiles = runtime.execute_query("SELECT bucket, COUNT(*) AS n FROM samples GROUP BY bucket HAVING PERCENTILE(value, 0.25) = 10 ORDER BY PERCENTILE(value, 0.75) DESC, bucket ASC LIMIT 1 OFFSET 1").expect("independent hidden percentile outputs");
        assert_eq!(percentiles.result.columns, vec!["bucket", "n"]);
        assert_eq!(percentiles.result.records.len(), 1);
        assert_eq!(
            percentiles.result.records[0].get("bucket"),
            Some(&Value::text("red"))
        );
        assert_eq!(
            number(
                percentiles.result.records[0]
                    .get("n")
                    .expect("visible count")
            ),
            4.0
        );
        let alias = runtime.execute_query(r#"SELECT bucket, COUNT(*) AS "sum(value)" FROM samples GROUP BY bucket HAVING SUM(value) >= 15 ORDER BY SUM(value) DESC, bucket ASC LIMIT 1 OFFSET 1"#).expect("hidden sum must not overwrite visible count alias");
        assert_eq!(alias.result.columns, vec!["bucket", "sum(value)"]);
        assert_eq!(alias.result.records.len(), 1);
        assert_eq!(
            alias.result.records[0].get("bucket"),
            Some(&Value::text("red"))
        );
        assert_eq!(
            number(
                alias.result.records[0]
                    .get("sum(value)")
                    .expect("visible count alias")
            ),
            4.0
        );
    }

    #[test]
    fn shared_result_phase_preserves_empty_aggregates_and_wide_pages() {
        let runtime = runtime_with_table("BIGINT");
        for (bucket, value) in [("red", 10), ("red", 20), ("blue", 5), ("blue", 10)] {
            insert(&runtime, bucket, Value::BigInt(value));
        }
        for limit in [1u64 << 32, (1u64 << 32) + 1, i64::MAX as u64] {
            let sql = format!("SELECT bucket, SUM(value) AS amount FROM samples GROUP BY bucket HAVING MAX(value) > 0 ORDER BY SUM(value) DESC LIMIT {limit}");
            let result = runtime.execute_query(&sql).expect("wide aggregate page");
            assert_eq!(result.result.columns, vec!["bucket", "amount"]);
            assert_eq!(result.result.records.len(), 2);
            assert_eq!(
                result.result.records[0].get("bucket"),
                Some(&Value::text("red"))
            );
        }
        let result = runtime.execute_query("SELECT bucket, SUM(value) AS amount FROM samples GROUP BY bucket HAVING MAX(value) > 0 ORDER BY SUM(value) DESC LIMIT 1 OFFSET 4294967296").expect("wide aggregate offset");
        assert!(result.result.records.is_empty());
        // MEDIAN keeps this outside the basic count/sum pushdown envelope.
        let empty = runtime.execute_query("SELECT COUNT(*) AS n, SUM(value) AS amount, MEDIAN(value) AS middle FROM samples WHERE value > 1000").expect("empty scalar aggregate result");
        assert_eq!(empty.result.records.len(), 1);
        assert_eq!(
            number(empty.result.records[0].get("n").expect("empty count")),
            0.0
        );
        assert_eq!(empty.result.records[0].get("amount"), Some(&Value::Null));
        assert_eq!(empty.result.records[0].get("middle"), Some(&Value::Null));
        let empty = runtime.execute_query("SELECT bucket, COUNT(*) AS n FROM samples WHERE value > 1000 GROUP BY bucket HAVING MAX(value) > 0").expect("empty grouped aggregate result");
        assert!(empty.result.records.is_empty());
    }

    #[test]
    fn shared_planning_reuses_aliases_and_hidden_aggregates() {
        let runtime = runtime_with_table("BIGINT");
        for (bucket, value) in [("red", 10), ("red", 20), ("blue", 5), ("blue", 10)] {
            insert(&runtime, bucket, Value::BigInt(value));
        }
        let visible = runtime.execute_query("SELECT bucket, SUM(value) AS amount FROM samples GROUP BY bucket HAVING SUM(value) >= 10 ORDER BY SUM(value) DESC, bucket ASC").expect("visible aggregate alias references");
        assert_eq!(visible.result.columns, vec!["bucket", "amount"]);
        assert_eq!(visible.result.records.len(), 2);
        for (record, (bucket, amount)) in visible
            .result
            .records
            .iter()
            .zip([("red", 30.0), ("blue", 15.0)])
        {
            assert_eq!(record.get("bucket"), Some(&Value::text(bucket)));
            assert_eq!(
                number(record.get("amount").expect("aggregate alias")),
                amount
            );
        }
        let hidden = runtime.execute_query("SELECT bucket, COUNT(*) AS n FROM samples GROUP BY bucket HAVING SUM(value) >= 10 ORDER BY SUM(value) DESC, bucket ASC LIMIT 1 OFFSET 1").expect("hidden HAVING/ORDER BY aggregate references");
        assert_eq!(hidden.result.columns, vec!["bucket", "n"]);
        assert_eq!(hidden.result.records.len(), 1);
        assert_eq!(
            hidden.result.records[0].get("bucket"),
            Some(&Value::text("blue"))
        );
        assert_eq!(
            number(hidden.result.records[0].get("n").expect("count")),
            2.0
        );
    }

    #[test]
    fn shared_numeric_slots_accumulate_each_row_once() {
        let runtime = runtime_with_table("BIGINT");
        insert(&runtime, "all", Value::BigInt(10));
        insert(&runtime, "all", Value::BigInt(20));
        for select in [
            "SUM(value) AS total, AVG(value) AS mean, VARIANCE(value) AS variance, STDDEV(value) AS deviation",
            "STDDEV(value) AS deviation, VARIANCE(value) AS variance, AVG(value) AS mean, SUM(value) AS total",
        ] {
            let sql = format!("SELECT bucket, {select} FROM samples GROUP BY bucket HAVING COUNT(*) > 0");
            let result = runtime.execute_query(&sql).expect("generic shared aggregate slots");
            assert_eq!(result.result.records.len(), 1);
            let record = &result.result.records[0];
            for (name, expected) in [("total", 30.0), ("mean", 15.0), ("variance", 25.0), ("deviation", 5.0)] {
                assert_eq!(number(record.get(name).expect("aggregate output")), expected);
            }
        }
    }

    #[test]
    fn sum_and_avg_bigint_agree_on_planner_and_legacy_routes() {
        let runtime = runtime_with_table("BIGINT");
        insert(&runtime, "all", Value::BigInt(10));
        insert(&runtime, "all", Value::BigInt(20));

        let expected_sum = vec![("all".to_string(), 30.0)];
        let expected_avg = vec![("all".to_string(), 15.0)];
        assert_eq!(aggregate_rows(&runtime, PLANNER_SUM_QUERY), expected_sum);
        assert_eq!(aggregate_rows(&runtime, LEGACY_SUM_QUERY), expected_sum);
        assert_eq!(aggregate_rows(&runtime, PLANNER_AVG_QUERY), expected_avg);
        assert_eq!(aggregate_rows(&runtime, LEGACY_AVG_QUERY), expected_avg);
    }

    #[test]
    fn sum_boolean_counts_true_values_on_planner_and_legacy_routes() {
        let runtime = runtime_with_table("BOOLEAN");
        insert(&runtime, "all", Value::Boolean(true));
        insert(&runtime, "all", Value::Boolean(false));
        insert(&runtime, "all", Value::Boolean(true));

        let planner = aggregate_rows(&runtime, PLANNER_SUM_QUERY);
        let legacy = aggregate_rows(&runtime, LEGACY_SUM_QUERY);
        assert_eq!(planner[0].1, 2.0);
        assert_eq!(legacy[0].1, 2.0);
    }

    #[test]
    fn nonfinite_float_propagates_on_planner_and_legacy_routes() {
        let runtime = runtime_with_table("FLOAT");
        insert(&runtime, "infinity", Value::Float(1.0));
        insert(&runtime, "infinity", Value::Float(f64::INFINITY));
        insert(&runtime, "nan", Value::Float(1.0));
        insert(&runtime, "nan", Value::Float(f64::NAN));

        for query in [PLANNER_SUM_QUERY, LEGACY_SUM_QUERY] {
            let rows = aggregate_rows(&runtime, query);
            assert_eq!(rows[0].0, "infinity");
            assert_eq!(rows[0].1, f64::INFINITY);
            assert_eq!(rows[1].0, "nan");
            assert!(rows[1].1.is_nan());
        }
    }
}

/// Issue #769 (S10) — `stream.executor.max_materialized_rows` ceiling
/// on the aggregating executors. These drive real SQL through the
/// runtime so they cover whichever aggregation sub-path (push-down,
/// parallel, generic+spill) the planner picks for the shape.
#[cfg(test)]
mod materialization_limit_tests {
    use crate::api::RedDBError;
    use crate::{RedDBOptions, RedDBRuntime};

    fn mk_runtime() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory())
            .expect("in-memory runtime should open")
    }

    /// Seed `distinct` rows, each with a unique city, so a `GROUP BY
    /// city` materializes exactly `distinct` groups and a `SELECT *`
    /// materializes exactly `distinct` rows.
    fn seed_distinct(rt: &RedDBRuntime, distinct: usize) {
        rt.execute_query("CREATE TABLE big_table (id INT, name TEXT, city TEXT)")
            .unwrap();
        for i in 0..distinct {
            rt.execute_query(&format!(
                "INSERT INTO big_table (id, name, city) VALUES ({i}, 'n{i}', 'c{i}')"
            ))
            .unwrap();
        }
    }

    fn set_limit(rt: &RedDBRuntime, limit: u64) {
        rt.execute_query(&format!(
            "SET CONFIG stream.executor.max_materialized_rows = {limit}"
        ))
        .expect("set config ok");
    }

    #[test]
    fn aggregation_over_limit_terminates_with_named_error() {
        let rt = mk_runtime();
        seed_distinct(&rt, 25);
        set_limit(&rt, 10);
        let err = rt
            .execute_query("SELECT COUNT(*), city FROM big_table GROUP BY city")
            .expect_err("aggregation past the ceiling must terminate");
        match err {
            RedDBError::MaterializationLimitExceeded {
                executor,
                limit,
                current,
            } => {
                assert_eq!(executor, "aggregation");
                assert_eq!(limit, 10);
                assert!(current > 10, "current ({current}) should exceed the limit");
            }
            other => panic!("expected MaterializationLimitExceeded, got {other:?}"),
        }
    }

    #[test]
    fn sort_over_limit_terminates_with_named_error() {
        let rt = mk_runtime();
        seed_distinct(&rt, 25);
        set_limit(&rt, 10);
        let err = rt
            .execute_query("SELECT * FROM big_table ORDER BY name")
            .expect_err("sort past the ceiling must terminate");
        match err {
            RedDBError::MaterializationLimitExceeded {
                executor,
                limit,
                current,
            } => {
                assert_eq!(executor, "sort");
                assert_eq!(limit, 10);
                assert!(current > 10, "current ({current}) should exceed the limit");
            }
            other => panic!("expected MaterializationLimitExceeded, got {other:?}"),
        }
    }

    #[test]
    fn aggregation_within_limit_returns_full_result() {
        let rt = mk_runtime();
        seed_distinct(&rt, 25);
        set_limit(&rt, 1000);
        let result = rt
            .execute_query("SELECT COUNT(*), city FROM big_table GROUP BY city")
            .expect("within-limit aggregation should succeed");
        assert_eq!(
            result.result.records.len(),
            25,
            "every distinct group should be present when under the ceiling"
        );
    }

    #[test]
    fn sort_within_limit_returns_full_result() {
        let rt = mk_runtime();
        seed_distinct(&rt, 25);
        set_limit(&rt, 1000);
        let result = rt
            .execute_query("SELECT * FROM big_table ORDER BY name")
            .expect("within-limit sort should succeed");
        assert_eq!(result.result.records.len(), 25);
    }

    #[test]
    fn default_ceiling_leaves_small_queries_untouched() {
        // No SET CONFIG — the 10⁶ default must not perturb ordinary
        // queries (acceptance: within-limit results identical).
        let rt = mk_runtime();
        seed_distinct(&rt, 25);
        let agg = rt
            .execute_query("SELECT COUNT(*), city FROM big_table GROUP BY city")
            .expect("group by under default ceiling");
        assert_eq!(agg.result.records.len(), 25);
        let sorted = rt
            .execute_query("SELECT * FROM big_table ORDER BY name")
            .expect("sort under default ceiling");
        assert_eq!(sorted.result.records.len(), 25);
    }

    #[test]
    fn window_over_limit_terminates_with_named_error() {
        let rt = mk_runtime();
        seed_distinct(&rt, 25);
        set_limit(&rt, 10);
        let err = rt
            .execute_query("SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM big_table")
            .expect_err("window past the ceiling must terminate");
        match err {
            RedDBError::MaterializationLimitExceeded {
                executor,
                limit,
                current,
            } => {
                assert_eq!(executor, "window");
                assert_eq!(limit, 10);
                assert!(current > 10, "current ({current}) should exceed the limit");
            }
            other => panic!("expected MaterializationLimitExceeded, got {other:?}"),
        }
    }

    #[test]
    fn window_within_limit_returns_full_result() {
        let rt = mk_runtime();
        seed_distinct(&rt, 25);
        set_limit(&rt, 1000);
        let result = rt
            .execute_query("SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM big_table")
            .expect("within-limit window should succeed");
        assert_eq!(result.result.records.len(), 25);
    }

    #[test]
    fn config_hot_reload_affects_new_queries_only() {
        let rt = mk_runtime();
        seed_distinct(&rt, 25);

        // Tight ceiling — the GROUP BY now blows it.
        set_limit(&rt, 5);
        assert!(matches!(
            rt.execute_query("SELECT COUNT(*), city FROM big_table GROUP BY city"),
            Err(RedDBError::MaterializationLimitExceeded { .. })
        ));

        // Raise it — the very next query reads the fresh value and
        // succeeds. The limit is consulted per query, so the change
        // takes effect for new queries without a restart.
        set_limit(&rt, 1000);
        let after = rt
            .execute_query("SELECT COUNT(*), city FROM big_table GROUP BY city")
            .expect("raised ceiling should let the same query through");
        assert_eq!(after.result.records.len(), 25);
    }
}

#[cfg(test)]
mod shared_kernel_spill_tests {
    use super::*;
    use crate::storage::query::executors::agg_spill::{Mergeable, SpillCodec, SpillDecodeBudget};

    #[test]
    fn native_spill_prefixes_do_not_treat_truncation_as_clean_eof() {
        assert!(AggregateGroupKey::decode(&mut &[][..])
            .expect("clean EOF")
            .is_none());
        assert!(AggregateGroup::decode(&mut &[][..])
            .expect("clean EOF")
            .is_none());
        for length in 1..4 {
            assert!(
                AggregateGroupKey::decode(&mut &vec![0_u8; length][..]).is_err(),
                "truncated native group key {length}"
            );
            assert!(
                AggregateGroup::decode(&mut &vec![0_u8; length][..]).is_err(),
                "truncated native state {length}"
            );
        }
    }

    #[test]
    fn shared_state_round_trips_the_native_spill_codec_and_merges() {
        let projections = [
            "SUM",
            "AVG",
            "VARIANCE",
            "STDDEV",
            "FIRST",
            "LAST",
            "ARRAY_AGG",
            "COUNT_DISTINCT",
            "SUM_DISTINCT",
        ]
        .map(|name| Projection::Function(name.into(), vec![Projection::Column("value".into())]));
        let plan = CompiledAggPlan::compile(&projections).expect("bounded spill plan");
        let group = |values: &[Value]| {
            let mut state = SlottedAggState::new(&plan);
            for value in values {
                state.count += 1;
                for slot in &plan.proj_slots {
                    state.accumulate(&NativeAggregateHost, slot, value.clone());
                }
            }
            AggregateGroup {
                group_values: vec![Value::text("fixture")],
                state,
            }
        };
        let source = [
            Value::Null,
            Value::Integer(10),
            Value::Integer(10),
            Value::Integer(20),
            Value::Integer(30),
        ];
        let expected = group(&source);
        let first = group(&source[..2]);
        let mut encoded = Vec::new();
        first.encode(&mut encoded).expect("native spill encode");
        let mut input = encoded.as_slice();
        let mut decoded = AggregateGroup::decode(&mut input)
            .expect("native spill decode")
            .expect("one native group");
        assert!(input.is_empty(), "codec consumes the complete native group");
        decoded.merge(group(&source[2..]));
        assert_eq!(decoded.group_values, expected.group_values);
        assert_eq!(decoded.state.count, expected.state.count);
        for projection in &projections {
            assert_eq!(
                reddb_engine::query::runtime::aggregation::aggregate_projection_result_with_host(
                    &NativeAggregateHost,
                    projection,
                    &decoded.state,
                    &plan
                ),
                reddb_engine::query::runtime::aggregation::aggregate_projection_result_with_host(
                    &NativeAggregateHost,
                    projection,
                    &expected.state,
                    &plan
                )
            );
        }
    }

    #[test]
    fn sum_distinct_spill_charges_the_root_node_for_a_single_value() {
        let projection = Projection::Function("SUM_DISTINCT".into(), vec![Projection::column("n")]);
        let plan = CompiledAggPlan::compile(&[projection]).expect("SUM DISTINCT plan");
        let mut state = SlottedAggState::new(&plan);
        state.accumulate(
            &NativeAggregateHost,
            &plan.proj_slots[0],
            Value::Integer(42),
        );
        let group = AggregateGroup {
            group_values: Vec::new(),
            state,
        };
        let mut encoded = Vec::new();
        group
            .encode(&mut encoded)
            .expect("encode SUM DISTINCT state");

        let small_budget = 8 * std::mem::size_of::<reddb_types::CanonicalKey>();
        assert!(encoded.len() < small_budget);
        let decoded = AggregateGroup::decode_with_budget(
            &mut encoded.as_slice(),
            &mut SpillDecodeBudget::new(small_budget),
        );
        assert!(decoded.is_err(), "decoding must admit the root allocation");
        let decoded = AggregateGroup::decode_with_budget(
            &mut encoded.as_slice(),
            &mut SpillDecodeBudget::new(4096),
        )
        .expect("enough room to decode SUM DISTINCT state")
        .expect("group");
        assert_eq!(
            decoded.state.sum_distinct_values,
            group.state.sum_distinct_values
        );
    }
}

#[cfg(test)]
mod bounded_spill_decode_tests {
    use super::*;
    use crate::storage::query::executors::agg_spill::{
        SpillCodec, SpillDecodeBudget, SpilledHashAgg,
    };

    fn drain_values(values: Vec<Value>, limit: usize) -> Result<Vec<Value>, String> {
        let directory = tempfile::tempdir().expect("private compressed spill");
        let plan = CompiledAggPlan::compile(&[]).expect("empty aggregate slots");
        let group = AggregateGroup {
            group_values: values,
            state: SlottedAggState::new(&plan),
        };
        let mut aggregation =
            SpilledHashAgg::<AggregateGroupKey, AggregateGroup>::new(directory.path(), limit, 1);
        aggregation
            .accumulate(Vec::new(), group)
            .map_err(|error| error.to_string())?;
        aggregation
            .spill_partition()
            .map_err(|error| error.to_string())?;
        assert!(
            aggregation.total_spilled_bytes < 1024,
            "the allocation test must fit encoded file admission"
        );
        let mut result = aggregation.drain().map_err(|error| error.to_string())?;
        assert_eq!(result.len(), 1);
        Ok(result
            .remove(&Vec::new())
            .expect("original empty group key")
            .group_values)
    }

    #[test]
    fn spill_decode_respects_expanded_state_allocation_limit() {
        let values = vec![Value::Array(vec![Value::text("x".repeat(32 * 1024))])];
        let result = drain_values(values.clone(), 4096);
        assert!(
            result.is_err(),
            "a sub-1-KiB spill expanded to 32 KiB inside a 4-KiB allowance"
        );
        assert!(result.expect_err("allocation denial").contains("limit"));
        assert_eq!(
            drain_values(values.clone(), 128 * 1024).expect("admitted larger state"),
            values
        );
    }

    #[test]
    fn spill_decode_shares_the_allocation_allowance_across_state_values() {
        let value = Value::Array(vec![Value::Blob(vec![b'x'; 2400])]);
        assert_eq!(
            drain_values(vec![value.clone()], 4096).expect("one value fits"),
            vec![value.clone()]
        );
        let values = vec![value.clone(), value.clone(), value];
        assert!(
            drain_values(values.clone(), 4096).is_err(),
            "individually small values must share one allowance"
        );
        assert_eq!(
            drain_values(values.clone(), 128 * 1024).expect("all values admitted"),
            values
        );
    }

    #[test]
    fn spill_decode_shares_the_allowance_between_key_and_state() {
        let key = vec![GroupKeyPart::Rendered("k".repeat(1500))];
        let values = vec![Value::Array(vec![Value::Blob(vec![b'x'; 2400])])];
        let plan = CompiledAggPlan::compile(&[]).expect("empty aggregate slots");
        let group = AggregateGroup {
            group_values: values.clone(),
            state: SlottedAggState::new(&plan),
        };
        let mut key_bytes = Vec::new();
        key.encode(&mut key_bytes).expect("encoded key");
        AggregateGroupKey::decode_with_budget(
            &mut key_bytes.as_slice(),
            &mut SpillDecodeBudget::new(4096),
        )
        .expect("key fits individually");
        assert_eq!(
            drain_values(values.clone(), 4096).expect("state fits individually"),
            values
        );
        for limit in [4096, 128 * 1024] {
            let directory = tempfile::tempdir().expect("private key/state spill");
            let mut aggregation = SpilledHashAgg::new(directory.path(), limit, 1);
            aggregation
                .accumulate(key.clone(), group.clone())
                .expect("accumulate");
            aggregation.spill_partition().expect("spill");
            assert!(aggregation.total_spilled_bytes < limit as u64);
            match aggregation.drain() {
                Err(error) if limit == 4096 => {
                    assert!(error.to_string().contains("limit"), "{error}");
                }
                Ok(mut groups) if limit > 4096 => {
                    assert_eq!(
                        groups.remove(&key).expect("original key").group_values,
                        values
                    );
                }
                _ => panic!("key and state must share the configured decode allowance"),
            }
        }
    }

    #[test]
    fn hostile_vector_lengths_fail_admission_before_allocation_or_body_reads() {
        let prefix = 100_000_u32.to_le_bytes();
        let mut budget = SpillDecodeBudget::new(4096);
        let error = AggregateGroupKey::decode_with_budget(&mut &prefix[..], &mut budget)
            .map(|_| ())
            .expect_err("key slots must be admitted before reading their bodies");
        assert!(error.to_string().contains("allocation limit"), "{error}");
        let error = AggregateGroup::decode_with_budget(&mut &prefix[..], &mut budget)
            .map(|_| ())
            .expect_err("group slots must be admitted before reading their bodies");
        assert!(error.to_string().contains("allocation limit"), "{error}");

        // Empty group values, scalar count, then the first nested state vector.
        let mut state = Vec::from(0_u32.to_le_bytes());
        state.extend_from_slice(&0_u64.to_le_bytes());
        state.extend_from_slice(&prefix);
        let error = AggregateGroup::decode_with_budget(&mut state.as_slice(), &mut budget)
            .map(|_| ())
            .expect_err("nested state slots must be admitted before reading their bodies");
        assert!(error.to_string().contains("allocation limit"), "{error}");
        assert_eq!(budget.remaining_bytes(), 4096);
    }

    #[test]
    fn canonical_spill_values_reject_trailing_bytes_and_unknown_tags() {
        let mut canonical = Value::Integer(7).to_bytes();
        canonical.push(0);
        let mut bytes = Vec::from(1_u32.to_le_bytes());
        bytes.push(255);
        bytes.extend_from_slice(&(canonical.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&canonical);
        let error = AggregateGroup::decode(&mut bytes.as_slice())
            .map(|_| ())
            .expect_err("canonical frame with trailing bytes must not be accepted");
        assert!(error.to_string().contains("trailing bytes"), "{error}");

        let mut unknown = Vec::from(1_u32.to_le_bytes());
        unknown.push(254);
        let error = AggregateGroup::decode(&mut unknown.as_slice())
            .map(|_| ())
            .expect_err("unknown scalar tags must not turn into NULL");
        assert!(
            error.to_string().contains("unknown spill value tag"),
            "{error}"
        );
    }
    #[test]
    fn spill_decode_shares_the_allowance_across_every_group_in_a_batch() {
        let projection =
            Projection::Function("ARRAY_AGG".into(), vec![Projection::Column("value".into())]);
        let plan = CompiledAggPlan::compile(std::slice::from_ref(&projection))
            .expect("array aggregation plan");
        let value = Value::Array(vec![Value::Blob(vec![b'x'; 2400])]);
        for limit in [4096, 128 * 1024] {
            let directory = tempfile::tempdir().expect("private multi-group spill");
            let mut aggregation = SpilledHashAgg::new(directory.path(), limit, 1);
            for index in 0..3 {
                let mut state = SlottedAggState::new(&plan);
                state.count = 1;
                for slot in &plan.proj_slots {
                    state.accumulate(&NativeAggregateHost, slot, value.clone());
                }
                let group = AggregateGroup {
                    group_values: vec![Value::Integer(index)],
                    state,
                };
                let mut encoded = Vec::new();
                group
                    .encode(&mut encoded)
                    .expect("encoded individual group");
                AggregateGroup::decode_with_budget(
                    &mut encoded.as_slice(),
                    &mut SpillDecodeBudget::new(4096),
                )
                .map(|_| ())
                .expect("each group's state fits individually");
                aggregation
                    .accumulate(build_aggregate_group_key(&group.group_values), group)
                    .expect("accumulate distinct group");
            }
            aggregation
                .spill_partition()
                .expect("spill all three groups in one batch");
            assert_eq!(aggregation.spilled_batch_count(), 1);
            assert!(aggregation.total_spilled_bytes < 1024);
            match aggregation.drain() {
                Err(error) if limit == 4096 => {
                    assert!(error.to_string().contains("limit"), "{error}");
                }
                Ok(groups) if limit > 4096 => {
                    assert_eq!(groups.len(), 3);
                    for index in 0..3 {
                        let key = build_aggregate_group_key(&[Value::Integer(index)]);
                        let group = &groups[&key];
                        let (_, result) = reddb_engine::query::runtime::aggregation::aggregate_projection_result_with_host(
                            &NativeAggregateHost, &projection, &group.state, &plan,
                        ).expect("original array aggregation result");
                        assert_eq!(result, Value::Array(vec![value.clone()]));
                        assert_eq!(group.group_values, vec![Value::Integer(index)]);
                    }
                }
                _ => panic!(
                    "individually admissible groups must share the batch allocation allowance"
                ),
            }
            assert_eq!(
                std::fs::read_dir(directory.path())
                    .expect("private spill files")
                    .count(),
                0
            );
        }
    }
}

#[cfg(test)]
mod streaming_group_memory_tests {
    use crate::storage::no_malloc_hot_paths::measure_allocations;
    use crate::storage::{EntityData, EntityId, UnifiedEntity};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;

    fn grouped_runtime() -> RedDBRuntime {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory())
            .expect("in-memory aggregate fixture");
        runtime
            .execute_query("CREATE TABLE grouped_rows (cohort INTEGER, amount INTEGER)")
            .expect("declared aggregate schema");
        let fields = vec!["cohort".to_string(), "amount".to_string()];
        runtime
            .db()
            .store()
            .bulk_insert(
                "grouped_rows",
                (0..8192)
                    .map(|_| {
                        let mut entity =
                            UnifiedEntity::table_row(EntityId::new(0), "grouped_rows", 0, vec![]);
                        entity.data =
                            EntityData::Row(crate::storage::unified::entity::RowData::with_names(
                                vec![Value::Integer(1), Value::Integer(2)],
                                fields.clone(),
                            ));
                        entity
                    })
                    .collect(),
            )
            .expect("aggregate input rows");
        runtime
    }

    #[test]
    fn grouped_sql_shares_output_schema_and_preserves_nullable_slots() {
        let runtime = RedDBRuntime::in_memory().expect("in-memory server");
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE events (g INTEGER, v INTEGER)",
            "INSERT INTO events (g, v) VALUES (NULL, NULL), (7, 3), (7, NULL)",
        ] {
            runtime.execute_query(sql).expect("group fixture");
        }
        let output = runtime
            .execute_query("SELECT g, COUNT(*), COUNT(v), SUM(v) FROM events GROUP BY g")
            .expect("grouped SQL")
            .result;
        assert_eq!(output.columns, ["g", "COUNT(*)", "COUNT(v)", "SUM(v)"]);
        assert_eq!(output.records.len(), 2);
        let null = output
            .records
            .iter()
            .find(|r| r.get("g") == Some(&Value::Null))
            .unwrap();
        let seven = output
            .records
            .iter()
            .find(|r| r.get("g") == Some(&Value::Integer(7)))
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(
            null.columnar_schema().unwrap(),
            seven.columnar_schema().unwrap()
        ));
        for (row, count, non_null, sum) in
            [(null, 1, 0, Value::Null), (seven, 2, 1, Value::Integer(3))]
        {
            assert_eq!(row.get("COUNT(*)"), Some(&Value::Integer(count)));
            assert_eq!(row.get("COUNT(v)"), Some(&Value::Integer(non_null)));
            assert_eq!(row.get("SUM(v)"), Some(&sum));
        }
    }

    #[test]
    fn count_star_between_column_aggregates_keeps_their_inputs_aligned() {
        let runtime = RedDBRuntime::in_memory().expect("in-memory server");
        for sql in [
            "CREATE TABLE events (g INTEGER, amount INTEGER, stamp INTEGER)",
            "INSERT INTO events (g, amount, stamp) VALUES (4, 7, NULL), (4, 12, 1)",
        ] {
            runtime.execute_query(sql).expect("mixed aggregate fixture");
        }
        let result = runtime
            .execute_query("SELECT g, SUM(amount), COUNT(*), COUNT(stamp) FROM events GROUP BY g")
            .expect("grouped SQL")
            .result;
        assert_eq!(result.records.len(), 1);
        let row = &result.records[0];
        assert_eq!(row.get("SUM(amount)"), Some(&Value::Integer(19)));
        assert_eq!(row.get("COUNT(*)"), Some(&Value::Integer(2)));
        assert_eq!(row.get("COUNT(stamp)"), Some(&Value::Integer(1)));
    }

    #[test]
    fn aggregate_output_keeps_last_value_for_colliding_column_names() {
        let runtime = RedDBRuntime::in_memory().expect("in-memory server");
        for sql in [
            r#"CREATE TABLE events ("COUNT(*)" INTEGER)"#,
            r#"INSERT INTO events ("COUNT(*)") VALUES (7), (7)"#,
        ] {
            runtime.execute_query(sql).expect("collision fixture");
        }
        let result = runtime
            .execute_query(r#"SELECT "COUNT(*)", COUNT(*) FROM events GROUP BY "COUNT(*)""#)
            .expect("grouped SQL")
            .result;
        assert_eq!(result.columns, ["COUNT(*)", "COUNT(*)"]);
        assert_eq!(result.records.len(), 1);
        assert_eq!(result.records[0].get("COUNT(*)"), Some(&Value::Integer(2)));
    }

    #[test]
    fn group_by_one_group_does_not_buffer_every_input_row() {
        let runtime = grouped_runtime();
        runtime
            .execute_query("SET CONFIG stream.executor.max_materialized_rows = 1")
            .expect("existing group remains admissible at the ceiling");
        // Cache persistence may checkpoint the resident fixture and allocate a
        // cold page read buffer. This test measures aggregation workspace.
        runtime
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("isolate aggregation allocations");
        let (result, allocation) = measure_allocations(|| {
            runtime.execute_query(
                "SELECT cohort, COUNT(*), SUM(amount) FROM grouped_rows GROUP BY cohort",
            )
        });
        let result = result.expect("streamed grouped SQL");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("COUNT(*)"),
            Some(&Value::Integer(8192))
        );
        assert_eq!(
            result.result.records[0].get("SUM(amount)"),
            Some(&Value::Integer(16384))
        );
        assert!(
            allocation.largest_allocation_bytes <= 64 * 1024,
            "one aggregate group must not allocate an input-sized row buffer: {allocation:?}"
        );
    }

    #[test]
    fn group_by_rejects_next_group_before_scanning_remaining_rows() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory())
            .expect("in-memory group limit fixture");
        runtime
            .execute_query("CREATE TABLE grouped_many (cohort INTEGER)")
            .expect("declared group schema");
        for id in 0..25 {
            runtime
                .execute_query(&format!("INSERT INTO grouped_many (cohort) VALUES ({id})"))
                .expect("group row");
        }
        runtime
            .execute_query("SET CONFIG stream.executor.max_materialized_rows = 10")
            .expect("group ceiling");
        let error = runtime
            .execute_query("SELECT cohort, COUNT(*) FROM grouped_many GROUP BY cohort")
            .expect_err("reject the first group beyond the ceiling");
        match error {
            crate::RedDBError::MaterializationLimitExceeded {
                executor,
                limit,
                current,
            } => {
                assert_eq!(executor, "aggregation");
                assert_eq!(limit, 10);
                assert_eq!(
                    current, 11,
                    "stop admitting groups at the ceiling, not after the full scan"
                );
            }
            other => panic!("expected materialization limit, got {other:?}"),
        }
    }

    #[test]
    fn an_absent_integer_still_charges_the_filtered_count_scan() {
        let runtime = grouped_runtime();
        let budget =
            crate::runtime::function_budget::Scope::enter(256, 10_000).expect("bounded scan work");
        let sql = "SELECT COUNT(*) AS n FROM grouped_rows WHERE cohort=99999";
        let error = runtime
            .execute_query(sql)
            .expect_err("charge nonmatching rows");
        assert!(error.to_string().contains("work_max"), "{error}");
        drop(budget);
        let result = runtime.execute_query(sql).expect("unbudgeted scan");
        assert_eq!(result.result.records[0].get("n"), Some(&Value::Integer(0)));
    }

    #[test]
    fn interrupted_group_scan_does_not_return_or_cache_partial_aggregates() {
        let runtime = grouped_runtime();
        let sql = "SELECT cohort, COUNT(*) FROM grouped_rows GROUP BY cohort";
        {
            let _budget = crate::runtime::function_budget::Scope::enter(256, 10_000)
                .expect("bounded scan work");
            let error = runtime
                .execute_query(sql)
                .expect_err("abort a partial aggregate");
            assert!(error.to_string().contains("work_max"), "{error}");
        }
        let result = runtime
            .execute_query(sql)
            .expect("retry after budget cleanup");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("COUNT(*)"),
            Some(&Value::Integer(8192))
        );
    }
}

#[cfg(test)]
mod dense_document_count_tests {
    use super::super::document_scan::{
        borrowed_doc_scan_override_lock, ScopedBorrowedDocScanOverride,
    };
    use crate::runtime::execution_context::{current_connection_id, set_current_connection_id};
    use crate::storage::doc_bitmap_cache::{
        doc_bitmap_override_lock, ScopedDocBitmapCacheOverride,
    };
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::sync::atomic::Ordering;

    const SQL: &str = "SELECT COUNT(*) AS n FROM docs WHERE score >= 10";

    fn fixture(rows: usize, mixed: bool) -> (tempfile::TempDir, RedDBOptions) {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("counts.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
        rt.execute_query("CREATE DOCUMENT docs").unwrap();
        for start in (0..rows).step_by(250) {
            let values = (start..rows.min(start + 250))
                .map(|i| {
                    let score = if mixed && i < 10 {
                        [
                            "0", "1", "255", "256", "257", "-1", "10.5", "\"42\"", "null", "",
                        ][i]
                            .to_owned()
                    } else if i == 0 {
                        "256".to_owned()
                    } else {
                        (i % 1000).to_string()
                    };
                    if score.is_empty() {
                        return r#"({"doc_id":9})"#.to_owned();
                    }
                    format!(r#"({{"doc_id":{i},"score":{score}}})"#)
                })
                .collect::<Vec<_>>()
                .join(", ");
            rt.execute_query(&format!("INSERT INTO docs DOCUMENT VALUES {values}"))
                .unwrap();
        }
        rt.checkpoint().unwrap();
        (dir, opts)
    }

    fn open(opts: &RedDBOptions) -> RedDBRuntime {
        let mut rt = RedDBRuntime::with_options(opts.clone()).unwrap();
        rt.stop_background_tasks_for_test();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt
    }

    fn count(rt: &RedDBRuntime, sql: &str) -> i64 {
        let rows = rt.execute_query(sql).unwrap().result.records;
        let Some(Value::Integer(n)) = rows[0].get("n") else {
            panic!("expected count")
        };
        *n
    }

    fn hits(rt: &RedDBRuntime) -> u64 {
        rt.db()
            .doc_bitmap_cache()
            .exact_counts
            .load(Ordering::Relaxed)
    }

    fn warm(rt: &RedDBRuntime, expected: i64) {
        for _ in 0..2 {
            assert_eq!(count(rt, SQL), expected);
        }
        assert_eq!(rt.db().doc_bitmap_cache().cached_level("docs"), Some(3));
        assert_eq!(hits(rt), 0);
    }

    #[test]
    fn b147g_dense_count_reopens_and_decodes_no_rows() {
        let _borrowed = borrowed_doc_scan_override_lock();
        let _bitmap = doc_bitmap_override_lock();
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _cache = ScopedDocBitmapCacheOverride::force(true);
        let (_dir, opts) = fixture(24_500, false);
        for _ in 0..2 {
            let rt = open(&opts);
            warm(&rt, 24_251);
            let (result, metrics) =
                reddb_engine::storage::scan_metrics::capture(|| count(&rt, SQL));
            assert_eq!(result, 24_251);
            assert_eq!(hits(&rt), 1);
            let scan = metrics.count_scan.unwrap();
            assert_eq!((scan.matched, scan.decoded, scan.resident), (24_251, 0, 0));
            for bound in [0, 1, 255, 256, 257] {
                let sql = format!("SELECT COUNT(*) AS n FROM docs WHERE score >= {bound}");
                let expected = (0..24_500)
                    .filter(|&i| (if i == 0 { 256 } else { i % 1000 }) >= bound)
                    .count();
                assert_eq!(count(&rt, &sql), expected as i64);
            }
            assert_eq!(hits(&rt), 5, "257 needs a row check");
        }
    }

    #[test]
    fn b147g_mixed_types_recheck_against_stock_scan() {
        let _borrowed = borrowed_doc_scan_override_lock();
        let _bitmap = doc_bitmap_override_lock();
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _cache = ScopedDocBitmapCacheOverride::force(true);
        let (_dir, opts) = fixture(131, true);
        let rt = open(&opts);
        for bound in [0, 1, 10, 255, 256, 257] {
            let sql = format!("SELECT COUNT(*) AS n FROM docs WHERE score >= {bound}");
            let expected = {
                let _off = ScopedDocBitmapCacheOverride::force(false);
                let _row = ScopedBorrowedDocScanOverride::force(false);
                count(&rt, &sql)
            };
            for _ in 0..3 {
                assert_eq!(count(&rt, &sql), expected);
            }
        }
        assert_eq!(rt.db().doc_bitmap_cache().cached_level("docs"), Some(3));
        assert_eq!(hits(&rt), 0);
    }

    #[test]
    fn b147g_snapshot_overlay_and_checkpoint_do_not_reuse_stale_counts() {
        let _borrowed = borrowed_doc_scan_override_lock();
        let _bitmap = doc_bitmap_override_lock();
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _cache = ScopedDocBitmapCacheOverride::force(true);
        let (_dir, opts) = fixture(128, false);
        let rt = open(&opts);
        warm(&rt, 119);
        assert_eq!(count(&rt, SQL), 119);
        assert_eq!(hits(&rt), 1);
        rt.execute_query("BEGIN ISOLATION LEVEL SERIALIZABLE")
            .unwrap();
        assert_eq!(count(&rt, SQL), 119);
        rt.execute_query("ROLLBACK").unwrap();
        assert_eq!(hits(&rt), 1, "SSI must register the row reads");
        let previous = current_connection_id();
        set_current_connection_id(20);
        rt.execute_query("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .unwrap();
        assert_eq!(count(&rt, SQL), 119);
        set_current_connection_id(10);
        rt.execute_query("UPDATE docs SET score = 2 WHERE doc_id = 100")
            .unwrap();
        rt.execute_query("DELETE FROM docs WHERE doc_id = 101")
            .unwrap();
        rt.execute_query(r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":200,"score":300})"#)
            .unwrap();
        assert_eq!(count(&rt, SQL), 118);
        set_current_connection_id(20);
        assert_eq!(count(&rt, SQL), 119);
        rt.execute_query("COMMIT").unwrap();
        set_current_connection_id(previous);
        assert_eq!(count(&rt, SQL), 118);
        assert_eq!(hits(&rt), 1);
        rt.checkpoint().unwrap();
        drop(rt);
        let rt = open(&opts);
        for _ in 0..3 {
            assert_eq!(count(&rt, SQL), 118);
        }
    }

    #[test]
    fn b147g_count_respects_work_limits_cancellation_and_ttl() {
        use crate::runtime::{function_budget, query_budget::RequestCancellation};
        let _borrowed = borrowed_doc_scan_override_lock();
        let _bitmap = doc_bitmap_override_lock();
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _cache = ScopedDocBitmapCacheOverride::force(true);
        let (_dir, opts) = fixture(128, false);
        let rt = open(&opts);
        warm(&rt, 119);
        {
            let _scope = function_budget::Scope::enter(16, 10_000).unwrap();
            let err = rt
                .execute_query(SQL)
                .expect_err("must charge each visited row");
            assert!(err.to_string().contains("work_max"), "{err}");
        }
        {
            let cancel = RequestCancellation::new();
            let _scope = cancel.install();
            cancel.cancel();
            assert!(rt.execute_query(SQL).is_err());
        }
        assert_eq!(hits(&rt), 0);
        assert_eq!(count(&rt, SQL), 119);
        assert_eq!(hits(&rt), 1);
        rt.execute_query(
            r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":200,"score":300}) WITH TTL 24 h"#,
        )
        .unwrap();
        rt.checkpoint().unwrap();
        drop(rt);
        let rt = open(&opts);
        assert!(rt.db().collection_has_timed_visibility("docs"));
        for _ in 0..3 {
            assert_eq!(count(&rt, SQL), 120);
        }
        assert_eq!(hits(&rt), 0);
    }

    #[test]
    fn b147g_warm_count_respects_rls_and_masking() {
        use crate::auth::{AuthConfig, AuthStore, Role};
        use crate::runtime::execution_context::{
            clear_current_auth_identity, set_current_auth_identity,
        };
        let _borrowed = borrowed_doc_scan_override_lock();
        let _bitmap = doc_bitmap_override_lock();
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _cache = ScopedDocBitmapCacheOverride::force(true);
        let (_dir, opts) = fixture(128, false);
        let rt = open(&opts);
        warm(&rt, 119);
        rt.execute_query("ALTER COLLECTION docs ENABLE ROW LEVEL SECURITY")
            .unwrap();
        rt.execute_query("CREATE POLICY partial_docs ON docs FOR SELECT USING (doc_id < 20)")
            .unwrap();
        let auth = std::sync::Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").unwrap();
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("analyst", "analyst-pw", Role::Read)
            .unwrap();
        rt.set_auth_store(auth);
        set_current_auth_identity("analyst".into(), Role::Read);
        let filtered = rt.execute_query(SQL);
        clear_current_auth_identity();
        assert_eq!(
            filtered.unwrap().result.records[0].get("n"),
            Some(&Value::Integer(11))
        );
        assert_eq!(hits(&rt), 0);

        let (_other, opts) = fixture(128, false);
        let masked = open(&opts);
        warm(&masked, 119);
        let mut contract = masked.db().collection_contract("docs").unwrap();
        contract
            .declared_columns
            .push(reddb_engine::catalog::DeclaredColumnContract {
                name: "email".into(),
                description: None,
                description_generated: false,
                data_type: "TEXT".into(),
                sql_type: None,
                not_null: false,
                default: None,
                generated: None,
                check: None,
                masking: Some(reddb_types::catalog::ColumnMaskingFunction::Email),
                compress: None,
                unique: false,
                primary_key: false,
                enum_variants: Vec::new(),
                array_element: None,
                decimal_precision: None,
            });
        masked
            .db()
            .save_collection_contract(contract.clone())
            .unwrap();
        masked.sync_table_masking_from_contract(&contract);
        assert_eq!(count(&masked, SQL), 119);
        assert_eq!(hits(&masked), 0);
    }
}

#[cfg(test)]
mod indexed_aggregate_tests {
    use super::INDEXED_AGGREGATES;
    use crate::runtime::mvcc::set_current_connection_id;
    use crate::storage::query::unified::UnifiedRecord;
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::collections::BTreeMap;

    #[derive(Clone)]
    struct Row {
        id: String,
        organization: &'static str,
        occurred_at: String,
        item: &'static str,
        amount: i64,
    }

    const ITEMS: [&str; 4] = ["cpu", "ram", "disk", "net"];

    /// 6,410 rows: `big` has 200 on each of thirty days, `small` 20 on each
    /// of twenty, and ten rows carry an item of their own. An index may name
    /// 200 of them (one in 32) for an aggregate.
    fn ledger() -> Vec<Row> {
        let at = |day: usize, k: usize| {
            format!(
                "2026-11-{day:02}T{:02}:{:02}:00.000Z",
                k * 7 / 60,
                k * 7 % 60
            )
        };
        let mut rows = Vec::new();
        for day in 1..=30 {
            for k in 0..200 {
                rows.push(Row {
                    id: format!("b-{day:02}-{k:03}"),
                    organization: "big",
                    occurred_at: at(day, k),
                    item: ITEMS[k % 4],
                    amount: (day * 1000 + k) as i64,
                });
            }
        }
        for day in 1..=20 {
            for k in 0..20 {
                rows.push(Row {
                    id: format!("s-{day:02}-{k:03}"),
                    organization: "small",
                    occurred_at: at(day, k),
                    item: ITEMS[k % 4],
                    amount: (day * 10 + k) as i64,
                });
            }
        }
        for k in 0..10 {
            rows.push(Row {
                id: format!("x-{k:03}"),
                organization: "small",
                occurred_at: at(25, k),
                item: "rare",
                amount: 7,
            });
        }
        rows
    }

    fn load(runtime: &RedDBRuntime, rows: &[Row]) {
        for query in [
            "CREATE TABLE ledger (id TEXT PRIMARY KEY, environment TEXT, organization_id TEXT, \
             occurred_at TEXT, item TEXT, amount INTEGER)",
            "CREATE INDEX ledger_period ON ledger (environment, organization_id, occurred_at)",
            "CREATE INDEX ledger_item ON ledger (item) USING HASH",
        ] {
            runtime.execute_query(query).expect("schema");
        }
        for batch in rows.chunks(250) {
            let values = batch
                .iter()
                .map(|row| {
                    format!(
                        "('{}','stg','{}','{}','{}',{})",
                        row.id, row.organization, row.occurred_at, row.item, row.amount
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!(
                    "INSERT INTO ledger (id, environment, organization_id, occurred_at, item, \
                     amount) VALUES {values}"
                ))
                .expect("rows");
        }
    }

    fn integer(record: &UnifiedRecord, alias: &str, expression: &str) -> Option<i64> {
        match record.get(alias).or_else(|| record.get(expression))? {
            Value::Integer(n) => Some(*n),
            Value::UnsignedInteger(n) => Some(*n as i64),
            Value::BigInt(n) => Some(*n),
            Value::Float(n) => Some(*n as i64),
            Value::Null => None,
            other => panic!("{alias}: expected a number, got {other:?}"),
        }
    }

    fn text(record: &UnifiedRecord, alias: &str, expression: &str) -> Option<String> {
        match record.get(alias).or_else(|| record.get(expression))? {
            Value::Text(text) => Some(text.to_string()),
            Value::Null => None,
            other => panic!("{alias}: expected text, got {other:?}"),
        }
    }

    fn period(organization: &str, from: &str, to: &str) -> String {
        format!(
            "environment = 'stg' AND organization_id = '{organization}' \
             AND occurred_at >= '{from}' AND occurred_at < '{to}'"
        )
    }

    /// What the rows say, and what the engine says, about one period of one
    /// organization: totals, per item, and per organization and item.
    fn check(runtime: &RedDBRuntime, rows: &[Row], organization: &str, from: &str, to: &str) {
        let within = rows
            .iter()
            .filter(|row| {
                row.organization == organization
                    && row.occurred_at.as_str() >= from
                    && row.occurred_at.as_str() < to
            })
            .collect::<Vec<_>>();
        let filter = period(organization, from, to);

        let result = runtime
            .execute_query(&format!(
                "SELECT COUNT(*) AS n, SUM(amount) AS total, MIN(occurred_at) AS first_at, \
                 MAX(occurred_at) AS last_at FROM ledger WHERE {filter}"
            ))
            .expect("totals");
        assert_eq!(result.result.records.len(), 1, "{filter}");
        let record = &result.result.records[0];
        assert_eq!(
            integer(record, "n", "COUNT(*)").unwrap_or(0),
            within.len() as i64,
            "{filter}"
        );
        assert_eq!(
            integer(record, "total", "SUM(amount)").unwrap_or(0),
            within.iter().map(|row| row.amount).sum::<i64>(),
            "{filter}"
        );
        assert_eq!(
            text(record, "first_at", "MIN(occurred_at)"),
            within.iter().map(|row| row.occurred_at.clone()).min(),
            "{filter}"
        );
        assert_eq!(
            text(record, "last_at", "MAX(occurred_at)"),
            within.iter().map(|row| row.occurred_at.clone()).max(),
            "{filter}"
        );

        let mut expected = BTreeMap::<String, (i64, i64)>::new();
        for row in &within {
            let entry = expected.entry(row.item.to_string()).or_default();
            entry.0 += 1;
            entry.1 += row.amount;
        }
        for grouping in ["item", "organization_id, item"] {
            let result = runtime
                .execute_query(&format!(
                    "SELECT {grouping}, COUNT(*) AS n, SUM(amount) AS total FROM ledger \
                     WHERE {filter} GROUP BY {grouping}"
                ))
                .expect("groups");
            let got = result
                .result
                .records
                .iter()
                .map(|record| {
                    (
                        text(record, "item", "item").expect("item"),
                        (
                            integer(record, "n", "COUNT(*)").expect("n"),
                            integer(record, "total", "SUM(amount)").expect("total"),
                        ),
                    )
                })
                .collect::<BTreeMap<_, _>>();
            assert_eq!(got, expected, "{filter} GROUP BY {grouping}");
        }
    }

    fn indexed_aggregates() -> u64 {
        INDEXED_AGGREGATES.with(|answered| answered.get())
    }

    fn count(runtime: &RedDBRuntime, filter: &str) -> i64 {
        let result = runtime
            .execute_query(&format!("SELECT COUNT(*) AS n FROM ledger WHERE {filter}"))
            .expect("count");
        integer(&result.result.records[0], "n", "COUNT(*)").unwrap_or(0)
    }

    #[test]
    fn a_proven_integer_match_does_not_apply_to_the_next_row() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE ledger (bucket INT)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO ledger (bucket) VALUES (7),(NULL),(7),(9),(NULL)")
            .expect("rows");
        assert_eq!(count(&runtime, "bucket=7"), 2);
        assert_eq!(count(&runtime, "bucket=9"), 1);
        assert_eq!(count(&runtime, "bucket=8"), 0);
    }

    #[test]
    fn scalar_count_preserves_empty_results_aliases_and_other_aggregate_slots() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE ledger (bucket INT, amount INT)")
            .expect("table");
        let query = |sql: &str| runtime.execute_query(sql).expect(sql).result.records;
        let empty = query("SELECT COUNT(*) AS n FROM ledger WHERE bucket=7");
        assert_eq!(empty.len(), 1);
        assert_eq!(empty[0].get("n"), Some(&Value::Integer(0)));
        runtime
            .execute_query("INSERT INTO ledger (bucket, amount) VALUES (7,10),(7,NULL),(1,20)")
            .expect("rows");
        let same = query("SELECT COUNT(*) AS n, COUNT(*) AS total FROM ledger WHERE bucket=7");
        for alias in ["n", "total"] {
            assert_eq!(same[0].get(alias), Some(&Value::Integer(2)));
        }
        let mixed =
            query("SELECT COUNT(*) AS n, COUNT(amount) AS present FROM ledger WHERE bucket=7");
        assert_eq!(mixed[0].get("n"), Some(&Value::Integer(2)));
        assert_eq!(mixed[0].get("present"), Some(&Value::Integer(1)));
        let filtered = query("SELECT COUNT(*) FILTER (WHERE amount=10) AS n FROM ledger");
        assert_eq!(filtered[0].get("n"), Some(&Value::Integer(1)));
        let hidden = query("SELECT COUNT(*) AS n FROM ledger WHERE bucket=7 HAVING SUM(amount)=10");
        assert_eq!(hidden[0].get("n"), Some(&Value::Integer(2)));
        assert!(
            query("SELECT COUNT(*) AS n FROM ledger WHERE bucket=8 HAVING COUNT(*)>0").is_empty()
        );
        assert!(
            query("SELECT COUNT(*) AS n FROM ledger WHERE bucket=7 LIMIT 1 OFFSET 1").is_empty()
        );
    }

    #[test]
    fn filtered_count_ignores_expired_and_deleted_matching_rows() {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        for sql in [
            "CREATE TABLE ledger (entry INT, bucket INT)",
            "INSERT INTO ledger (entry, bucket) VALUES (1,7),(2,7),(3,9)",
            "INSERT INTO ledger (entry, bucket, _expires_at) VALUES (4,7,1)",
            "DELETE FROM ledger WHERE entry=2",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        for (bucket, expected) in [(7, 1), (9, 1), (8, 0)] {
            let sql = format!("SELECT COUNT(*) AS n FROM ledger WHERE bucket={bucket}");
            let result = runtime.execute_query(&sql).expect("filtered count");
            assert_eq!(
                integer(&result.result.records[0], "n", "COUNT(*)"),
                Some(expected)
            );
        }
    }

    #[test]
    fn negative_filter_literals_retain_their_sign_on_one_connection() {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        runtime
            .execute_query("CREATE TABLE ledger (bucket INTEGER)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO ledger (bucket) VALUES (-10),(0),(29),(30),(31)")
            .expect("rows");
        for (predicate, expected) in [
            ("bucket < -2", 1),
            ("bucket < -30", 0),
            ("bucket < -2", 1),
            ("bucket < - 30", 0),
            ("bucket < 30", 3),
            ("bucket < -0", 1),
        ] {
            let result = runtime
                .execute_query(&format!(
                    "SELECT COUNT(*) AS n FROM ledger WHERE {predicate}"
                ))
                .expect("count");
            assert_eq!(
                integer(&result.result.records[0], "n", "COUNT(*)"),
                Some(expected),
                "{predicate}"
            );
        }
    }

    fn disk_resident(directory: &tempfile::TempDir) -> RedDBRuntime {
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("ledger.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("runtime");
        drop(runtime.background_tasks.take());
        runtime
    }

    #[test]
    fn covering_equality_counts_follow_changes_and_reopen() {
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
        };

        let directory = tempfile::tempdir().expect("directory");
        let rt = disk_resident(&directory);
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE ledger (id INT PRIMARY KEY, state TEXT, bucket INT)",
            "CREATE INDEX ledger_state ON ledger (state)",
            "CREATE INDEX ledger_bucket ON ledger (bucket)",
            "INSERT INTO ledger (id,state,bucket) VALUES \
                (1,'a',3),(2,'a',3),(3,'aa',4),(4,NULL,NULL),(5,'b',4)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let check = |rt: &RedDBRuntime, filter: &str, expected: i64| {
            reset_test_covering_btree_agg_trace();
            let sql = format!("SELECT COUNT(*) AS n FROM ledger WHERE {filter}");
            let result = rt.execute_query(&sql).expect("filtered count").result;
            assert_eq!(
                result.records[0].get("n"),
                Some(&Value::Integer(expected)),
                "{sql}"
            );
            assert_eq!(
                test_covering_btree_agg_trace(),
                (1, expected as u64, None),
                "{sql}"
            );
        };
        rt.checkpoint().expect("publish");
        check(&rt, "state='a'", 2);
        check(&rt, "state='aa'", 1);
        check(&rt, "bucket=3", 2);
        check(&rt, "bucket=8", 0);
        for sql in [
            "UPDATE ledger SET state='b', bucket=4 WHERE id=1",
            "UPDATE ledger SET state='a', bucket=3 WHERE id=3",
            "DELETE FROM ledger WHERE id=2",
            "INSERT INTO ledger (id,state,bucket) VALUES (6,'a',4)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "state='a'"), 2);
        assert_eq!(count(&rt, "state='aa'"), 0);
        assert_eq!(count(&rt, "bucket=3"), 1);
        assert_eq!(count(&rt, "bucket=4"), 3);
        assert_eq!(test_covering_btree_agg_trace().0, 0);
        rt.checkpoint().expect("publish changes");
        drop(rt);
        let rt = disk_resident(&directory);
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        check(&rt, "state='a'", 2);
        check(&rt, "bucket=3", 1);
        check(&rt, "bucket=4", 3);
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "state='a' AND bucket=3"), 1);
        assert_eq!(count(&rt, "state IS NULL"), 1);
        rt.execute_query("BEGIN").expect("begin");
        rt.execute_query("INSERT INTO ledger (id,state,bucket) VALUES (7,'a',3)")
            .expect("own write");
        assert_eq!(count(&rt, "state='a'"), 3);
        rt.execute_query("ROLLBACK").expect("rollback");
        assert_eq!(test_covering_btree_agg_trace().0, 0);
        assert_eq!(count(&rt, "state='a'"), 2);
    }

    #[test]
    fn covering_equality_count_obeys_an_older_autocommit_snapshot_across_checkpoint() {
        use crate::runtime::impl_core::CurrentSnapshotGuard;
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
        };

        let directory = tempfile::tempdir().expect("directory");
        let rt = disk_resident(&directory);
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE ledger (bucket INT)",
            "CREATE INDEX ledger_bucket ON ledger (bucket)",
            "INSERT INTO ledger (bucket) VALUES (3),(4)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        rt.checkpoint().expect("publish");
        let (mut snapshot, _retained) = rt.native_read_snapshot().expect("read snapshot");
        snapshot.requires_index_fallback = false;
        let sql = "SELECT COUNT(*) AS n FROM ledger WHERE bucket=3";
        let reddb_rql::ast::QueryExpr::Table(query) = reddb_rql::parser::parse(sql).unwrap().query
        else {
            panic!("expected table query");
        };
        let read_older = || {
            reset_test_covering_btree_agg_trace();
            let _guard = CurrentSnapshotGuard::install(snapshot.clone());
            let result =
                super::execute_aggregate_query(&rt.db(), &query, Some(rt.index_store_ref()), None)
                    .expect("older read");
            assert_eq!(result.records[0].get("n"), Some(&Value::Integer(1)));
            assert_eq!(test_covering_btree_agg_trace().0, 0);
        };
        rt.execute_query("INSERT INTO ledger (bucket) VALUES (3)")
            .expect("later insert");
        read_older();
        rt.checkpoint().expect("publish later insert");
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "bucket=3"), 2);
        assert_eq!(test_covering_btree_agg_trace().0, 1);
        read_older();
    }

    #[test]
    fn covering_equality_count_sees_direct_storage_deletion_across_checkpoint() {
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
        };

        let directory = tempfile::tempdir().expect("directory");
        let rt = disk_resident(&directory);
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE ledger (bucket INT)",
            "CREATE INDEX ledger_bucket ON ledger (bucket)",
            "INSERT INTO ledger (bucket) VALUES (3),(3),(3)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let store = rt.db().store();
        let id = store
            .get_collection("ledger")
            .expect("ledger")
            .query_all(|_| true)[0]
            .id;
        rt.checkpoint().expect("publish");
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "bucket=3"), 3);
        assert_eq!(test_covering_btree_agg_trace().0, 1);
        assert!(store.delete("ledger", id).expect("physical delete"));
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "bucket=3"), 2);
        assert_eq!(test_covering_btree_agg_trace().0, 0);
        rt.checkpoint().expect("publish deletion");
        assert_eq!(count(&rt, "bucket=3"), 2);
    }

    #[test]
    fn covering_equality_count_keeps_sparse_reads_cheap_until_a_broad_read() {
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
        };
        let directory = tempfile::tempdir().expect("directory");
        let rt = disk_resident(&directory);
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE ledger (city INT, state TEXT)",
            "CREATE INDEX ledger_city ON ledger (city)",
            "CREATE INDEX ledger_state ON ledger (state)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let values = (0..256)
            .map(|i| format!("({i},'open')"))
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!("INSERT INTO ledger (city,state) VALUES {values}"))
            .unwrap();
        rt.checkpoint().expect("publish");
        reset_test_covering_btree_agg_trace();
        let before = indexed_aggregates();
        assert_eq!(count(&rt, "city=2"), 1);
        assert_eq!(count(&rt, "city=300"), 0);
        assert_eq!(indexed_aggregates() - before, 2);
        assert_eq!(test_covering_btree_agg_trace().0, 0);
        assert_eq!(count(&rt, "state='open'"), 256);
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "city=3"), 1);
        assert_eq!(test_covering_btree_agg_trace(), (1, 1, None));
        rt.execute_query("INSERT INTO ledger (city,state) VALUES (3,'closed')")
            .unwrap();
        rt.checkpoint().expect("publish insert");
        reset_test_covering_btree_agg_trace();
        let before = indexed_aggregates();
        assert_eq!(count(&rt, "city=3"), 2);
        assert_eq!(indexed_aggregates() - before, 1);
        assert_eq!(test_covering_btree_agg_trace().0, 0);
    }

    #[test]
    fn covering_equality_count_respects_custom_json_after_switching_to_strict() {
        let directory = tempfile::tempdir().expect("directory");
        let rt = disk_resident(&directory);
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE ledger (title TEXT) FLEXIBLE",
            "CREATE INDEX ledger_title ON ledger (title)",
            r#"INSERT INTO ledger (title,body) VALUES ('outside',{"title":"inside"})"#,
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let values = vec!["('other')"; 128].join(",");
        rt.execute_query(&format!("INSERT INTO ledger (title) VALUES {values}"))
            .unwrap();
        rt.checkpoint().expect("publish");
        assert_eq!(count(&rt, "title='outside'"), 1);
        assert_eq!(count(&rt, "title='inside'"), 0);
        rt.execute_query("ALTER TABLE ledger SET STRICT = true")
            .unwrap();
        rt.checkpoint().expect("publish strict schema");
        drop(rt);
        let rt = disk_resident(&directory);
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        assert_eq!(count(&rt, "title='outside'"), 1);
        assert_eq!(count(&rt, "title='inside'"), 0);
    }

    #[test]
    fn covering_equality_count_uses_the_checked_index_for_sparse_matches() {
        use crate::storage::unified::store::secondary_index::checkpoint_secondary_indices_without_entity;
        let directory = tempfile::tempdir().expect("directory");
        let rt = disk_resident(&directory);
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE ledger (bucket INT)",
            "CREATE INDEX a_partial ON ledger (bucket)",
            "CREATE INDEX b_complete ON ledger (bucket)",
            "INSERT INTO ledger (bucket) VALUES (9)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let store = rt.db().store();
        let manager = store.get_collection("ledger").unwrap();
        let missing = manager.query_all(|_| true)[0].id.raw();
        let values = vec!["(3)"; 128].join(",");
        rt.execute_query(&format!("INSERT INTO ledger (bucket) VALUES {values}"))
            .unwrap();
        rt.checkpoint().expect("publish both indexes");
        store.rebuild_secondary_indices_on_next_checkpoint("ledger", &["a_partial"]);
        {
            let _skip = checkpoint_secondary_indices_without_entity("ledger", missing);
            rt.checkpoint().expect("omit a posting");
        }
        assert_eq!(count(&rt, "bucket=9"), 1);
        assert_eq!(count(&rt, "bucket=10"), 0);
    }

    #[test]
    fn covering_equality_count_checks_table_columns_instead_of_json_fields() {
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
        };
        let directory = tempfile::tempdir().expect("directory");
        let rt = disk_resident(&directory);
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE ledger (body JSON, title TEXT)",
            "CREATE INDEX ledger_title ON ledger (title)",
            r#"INSERT INTO ledger (body,title) VALUES ({"title":"inside"},'outside')"#,
        ] {
            rt.execute_query(sql).expect(sql);
        }
        rt.checkpoint().expect("publish");
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "title='inside'"), 0);
        assert_eq!(count(&rt, "title='outside'"), 1);
        assert_eq!(test_covering_btree_agg_trace().0, 0);
    }

    #[test]
    fn covering_equality_count_falls_back_for_incomplete_postings() {
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
            CoveringBtreeSkipReason,
        };
        use crate::storage::unified::store::secondary_index::checkpoint_secondary_indices_without_entity;

        let directory = tempfile::tempdir().expect("directory");
        let rt = disk_resident(&directory);
        for sql in [
            "CREATE TABLE ledger (bucket INT)",
            "CREATE INDEX ledger_bucket ON ledger (bucket)",
            "INSERT INTO ledger (bucket) VALUES (3),(3),(3)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let store = rt.db().store();
        let manager = store.get_collection("ledger").expect("ledger");
        let missing = manager.query_all(|_| true)[0].id.raw();
        rt.checkpoint().expect("publish complete index");
        store.rebuild_secondary_indices_on_next_checkpoint("ledger", &["ledger_bucket"]);
        {
            let _skip = checkpoint_secondary_indices_without_entity("ledger", missing);
            rt.checkpoint().expect("publish incomplete tree");
        }
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "bucket=3"), 3);
        assert_eq!(
            test_covering_btree_agg_trace(),
            (0, 0, Some(CoveringBtreeSkipReason::IncompleteCoverage))
        );
    }

    /// `SELECT organization_id … GROUP BY organization_id ORDER BY
    /// organization_id LIMIT n`: the organizations of a period, page after
    /// page, from the published tree and from changes made after it.
    #[test]
    fn the_organizations_of_a_period_are_listed_from_the_groups_of_an_index() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = disk_resident(&directory);
        for query in [
            "CREATE TABLE ledger (id TEXT PRIMARY KEY, environment TEXT, organization_id TEXT, \
             occurred_at TEXT, amount INTEGER)",
            "CREATE INDEX ledger_period ON ledger (environment, organization_id, occurred_at)",
        ] {
            runtime.execute_query(query).expect("schema");
        }
        // (id, environment, organization, occurred_at, amount)
        let mut rows: Vec<(String, String, String, String, i64)> = Vec::new();
        for organization in 0..120 {
            let name = format!("org-{organization:03}");
            for k in 0..40 {
                rows.push((
                    format!("{name}-o{k:02}"),
                    "stg".into(),
                    name.clone(),
                    format!("2026-10-{:02}T00:{k:02}:00.000Z", 1 + k % 28),
                    k,
                ));
            }
            // Four organizations in five have usage in November.
            if organization % 5 != 3 {
                for k in 0..3 {
                    rows.push((
                        format!("{name}-n{k}"),
                        "stg".into(),
                        name.clone(),
                        format!("2026-11-{:02}T0{k}:00:00.000Z", 1 + organization % 28),
                        k,
                    ));
                }
            }
        }
        for organization in 200..230 {
            rows.push((
                format!("prd-{organization}"),
                "prd".into(),
                format!("org-{organization:03}"),
                "2026-11-05T00:00:00.000Z".into(),
                1,
            ));
        }
        let insert = |batch: &[(String, String, String, String, i64)]| {
            let values = batch
                .iter()
                .map(|(id, environment, organization, at, amount)| {
                    format!("('{id}','{environment}','{organization}','{at}',{amount})")
                })
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!(
                    "INSERT INTO ledger (id, environment, organization_id, occurred_at, amount) \
                     VALUES {values}"
                ))
                .expect("rows");
        };
        for batch in rows.chunks(250) {
            insert(batch);
        }
        runtime.checkpoint().expect("rows on disk");

        // After the checkpoint: an organization only the overlay knows, one
        // that loses its November, and a row moved to another organization.
        let late = (
            "late-1".to_string(),
            "stg".to_string(),
            "org-500".to_string(),
            "2026-11-20T00:00:00.000Z".to_string(),
            1,
        );
        insert(std::slice::from_ref(&late));
        rows.push(late);
        runtime
            .execute_query(
                "DELETE FROM ledger WHERE organization_id = 'org-010' \
                 AND occurred_at >= '2026-11-01'",
            )
            .expect("delete");
        rows.retain(|row| !(row.2 == "org-010" && row.3.as_str() >= "2026-11-01"));
        runtime
            .execute_query("UPDATE ledger SET organization_id = 'org-600' WHERE id = 'org-020-n0'")
            .expect("update");
        for row in &mut rows {
            if row.0 == "org-020-n0" {
                row.2 = "org-600".into();
            }
        }

        let expected = |cursor: &str, amount: Option<i64>, limit: usize, offset: usize| {
            rows.iter()
                .filter(|row| {
                    row.1 == "stg"
                        && row.3.as_str() >= "2026-11-01"
                        && row.3.as_str() < "2026-12-01"
                        && row.2.as_str() > cursor
                        && amount.is_none_or(|amount| row.4 == amount)
                })
                .map(|row| row.2.clone())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .skip(offset)
                .take(limit)
                .collect::<Vec<_>>()
        };
        let listed = |sql: &str| {
            runtime
                .execute_query(sql)
                .expect(sql)
                .result
                .records
                .iter()
                .map(|record| {
                    text(record, "organization_id", "organization_id").expect("organization")
                })
                .collect::<Vec<_>>()
        };
        let period = "environment = 'stg' AND occurred_at >= '2026-11-01T00:00:00.000Z' \
                      AND occurred_at < '2026-12-01T00:00:00.000Z'";

        let mut cursor = String::new();
        let mut listed_all = Vec::new();
        loop {
            let sql = format!(
                "SELECT organization_id FROM ledger WHERE {period} AND organization_id > \
                 '{cursor}' GROUP BY organization_id ORDER BY organization_id LIMIT 25"
            );
            let before = indexed_aggregates();
            let page = listed(&sql);
            assert_eq!(page, expected(&cursor, None, 25, 0), "{sql}");
            assert_eq!(indexed_aggregates(), before + 1, "from the index: {sql}");
            let Some(last) = page.last() else {
                break;
            };
            cursor = last.clone();
            listed_all.extend(page);
        }
        assert_eq!(listed_all, expected("", None, usize::MAX, 0));
        assert!(listed_all.contains(&"org-500".to_string()));
        assert!(listed_all.contains(&"org-600".to_string()));
        assert!(listed_all.contains(&"org-020".to_string()));
        assert!(!listed_all.contains(&"org-010".to_string()));
        assert!(!listed_all.contains(&"org-013".to_string()));

        let before = indexed_aggregates();
        let sql = format!(
            "SELECT organization_id FROM ledger WHERE {period} AND organization_id > '' \
             GROUP BY organization_id ORDER BY organization_id LIMIT 10 OFFSET 30"
        );
        assert_eq!(listed(&sql), expected("", None, 10, 30), "{sql}");
        assert_eq!(indexed_aggregates(), before + 1, "an offset");
        let sql = format!(
            "SELECT organization_id FROM ledger WHERE {period} AND organization_id > 'org-100' \
             GROUP BY organization_id"
        );
        let mut every = listed(&sql);
        every.sort();
        assert_eq!(every, expected("org-100", None, usize::MAX, 0), "{sql}");
        assert_eq!(indexed_aggregates(), before + 2, "no limit");

        // A condition the index does not hold, met by a later row of each
        // group than the walk reads, and an order the index does not give:
        // both are answered by the walk of the table.
        let sql = format!(
            "SELECT organization_id FROM ledger WHERE {period} AND amount = 2 AND \
             organization_id > '' GROUP BY organization_id ORDER BY organization_id LIMIT 25"
        );
        assert_eq!(listed(&sql), expected("", Some(2), 25, 0), "{sql}");
        let sql = format!(
            "SELECT organization_id FROM ledger WHERE {period} AND organization_id > '' \
             GROUP BY organization_id ORDER BY organization_id DESC LIMIT 5"
        );
        let mut last_five = expected("", None, usize::MAX, 0);
        last_five.reverse();
        last_five.truncate(5);
        assert_eq!(listed(&sql), last_five, "{sql}");
    }

    #[test]
    fn an_aggregate_over_a_small_part_of_a_table_reads_the_rows_its_index_names() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = disk_resident(&directory);
        let rows = ledger();
        load(&runtime, &rows);
        runtime.checkpoint().expect("rows on disk");

        // One row by its key, a day of the small organization, a day of the
        // large one: each within what an index may name.
        let before = indexed_aggregates();
        assert_eq!(count(&runtime, "id = 'b-17-042'"), 1);
        assert_eq!(count(&runtime, "id = 'absent'"), 0);
        assert_eq!(indexed_aggregates(), before + 2, "a key names its row");

        let before = indexed_aggregates();
        check(&runtime, &rows, "small", "2026-11-05", "2026-11-06");
        assert_eq!(indexed_aggregates(), before + 3, "a day of twenty rows");
        let before = indexed_aggregates();
        check(&runtime, &rows, "big", "2026-11-17", "2026-11-18");
        assert_eq!(
            indexed_aggregates(),
            before + 3,
            "a day of two hundred rows"
        );
        // A period no row is in.
        let before = indexed_aggregates();
        check(&runtime, &rows, "small", "2026-12-01", "2026-12-02");
        assert_eq!(indexed_aggregates(), before + 3, "an empty period");

        // Two days of the large organization are more than one row in 32,
        // and a month is most of the table: the collection is walked.
        let before = indexed_aggregates();
        check(&runtime, &rows, "big", "2026-11-17", "2026-11-19");
        check(&runtime, &rows, "big", "2026-11-01", "2026-12-01");
        assert_eq!(indexed_aggregates(), before, "wide periods walk the table");

        // An equality that a hash index answers.
        let before = indexed_aggregates();
        assert_eq!(count(&runtime, "item = 'rare'"), 10);
        assert_eq!(count(&runtime, "item = 'unknown'"), 0);
        assert_eq!(
            indexed_aggregates(),
            before + 2,
            "a hash index names its rows"
        );
        assert_eq!(count(&runtime, "item = 'cpu'"), 1600);
    }

    #[test]
    fn an_indexed_aggregate_sees_what_a_walk_of_the_table_sees_as_rows_change() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = disk_resident(&directory);
        let mut rows = ledger();
        load(&runtime, &rows);
        runtime.checkpoint().expect("rows on disk");
        let day = |runtime: &RedDBRuntime, rows: &[Row]| {
            check(runtime, rows, "small", "2026-11-05", "2026-11-06");
            check(runtime, rows, "small", "2026-11-06", "2026-11-07");
        };
        day(&runtime, &rows);

        // New versions of rows, a row that leaves the period, one that
        // enters it, one that is deleted and one that is new: first only in
        // memory, then on disk.
        let change = |runtime: &RedDBRuntime, rows: &mut Vec<Row>, round: i64| {
            runtime
                .execute_query(&format!(
                    "UPDATE ledger SET amount = amount + {round} WHERE organization_id = 'small' \
                     AND occurred_at >= '2026-11-05' AND occurred_at < '2026-11-06'"
                ))
                .expect("new versions");
            for row in rows.iter_mut().filter(|row| {
                row.organization == "small"
                    && row.occurred_at.as_str() >= "2026-11-05"
                    && row.occurred_at.as_str() < "2026-11-06"
            }) {
                row.amount += round;
            }
            let leaves = format!("s-05-{:03}", round);
            let enters = format!("s-06-{:03}", round);
            let moved_out = format!("2026-11-06T23:{:02}:00.000Z", round);
            let moved_in = format!("2026-11-05T23:{:02}:00.000Z", round);
            for (id, occurred_at) in [(&leaves, &moved_out), (&enters, &moved_in)] {
                runtime
                    .execute_query(&format!(
                        "UPDATE ledger SET occurred_at = '{occurred_at}' WHERE id = '{id}'"
                    ))
                    .expect("moved row");
                rows.iter_mut()
                    .find(|row| &row.id == id)
                    .expect("row")
                    .occurred_at = occurred_at.clone();
            }
            let deleted = format!("s-05-{:03}", 10 + round);
            runtime
                .execute_query(&format!("DELETE FROM ledger WHERE id = '{deleted}'"))
                .expect("deleted row");
            rows.retain(|row| row.id != deleted);
            let added = Row {
                id: format!("n-{round:03}"),
                organization: "small",
                occurred_at: format!("2026-11-05T12:{:02}:30.000Z", round),
                item: "cpu",
                amount: 5,
            };
            runtime
                .execute_query(&format!(
                    "INSERT INTO ledger (id, environment, organization_id, occurred_at, item, \
                     amount) VALUES ('{}','stg','small','{}','cpu',5)",
                    added.id, added.occurred_at
                ))
                .expect("new row");
            rows.push(added);
        };
        change(&runtime, &mut rows, 1);
        day(&runtime, &rows);
        runtime.checkpoint().expect("changes on disk");
        day(&runtime, &rows);
        change(&runtime, &mut rows, 2);
        day(&runtime, &rows);

        // A change another connection has not committed is not counted, and
        // is once it commits.
        set_current_connection_id(11);
        runtime.execute_query("BEGIN").expect("writer");
        runtime
            .execute_query("UPDATE ledger SET amount = amount + 100 WHERE id = 's-05-005'")
            .expect("pending change");
        runtime
            .execute_query(
                "INSERT INTO ledger (id, environment, organization_id, occurred_at, item, amount) \
                 VALUES ('pending','stg','small','2026-11-05T13:00:00.000Z','ram',9)",
            )
            .expect("pending row");
        set_current_connection_id(12);
        day(&runtime, &rows);

        // A reader's transaction keeps what it saw when it began.
        set_current_connection_id(13);
        runtime.execute_query("BEGIN").expect("reader");
        day(&runtime, &rows);
        let seen = rows.clone();
        set_current_connection_id(11);
        runtime.execute_query("COMMIT").expect("writer commits");
        rows.iter_mut()
            .find(|row| row.id == "s-05-005")
            .expect("row")
            .amount += 100;
        rows.push(Row {
            id: "pending".to_string(),
            organization: "small",
            occurred_at: "2026-11-05T13:00:00.000Z".to_string(),
            item: "ram",
            amount: 9,
        });
        set_current_connection_id(13);
        day(&runtime, &seen);
        runtime.execute_query("COMMIT").expect("reader ends");
        set_current_connection_id(12);
        day(&runtime, &rows);

        // And after a restart.
        drop(runtime);
        let runtime = disk_resident(&directory);
        day(&runtime, &rows);
    }

    #[test]
    fn an_indexed_aggregate_agrees_with_the_walk_for_rows_held_in_memory() {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        let rows = ledger();
        load(&runtime, &rows);
        check(&runtime, &rows, "small", "2026-11-05", "2026-11-06");
        check(&runtime, &rows, "big", "2026-11-17", "2026-11-18");
        check(&runtime, &rows, "big", "2026-11-01", "2026-12-01");
        assert_eq!(count(&runtime, "id = 'b-17-042'"), 1);
        assert_eq!(count(&runtime, "item = 'rare'"), 10);
        assert_eq!(count(&runtime, "item = 'unknown'"), 0);
    }

    #[test]
    fn tier_b_approx_aggregates_compute_distinct_quantiles_and_top_k() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        rt.execute_query(
            "CREATE TABLE req_logs (service TEXT, user_id TEXT, country TEXT, latency_ms DOUBLE)",
        )
        .expect("create req_logs");

        // 200 requests across 2 services, overlapping users, skewed countries, known latency distribution 1..=200.
        for i in 1..=200u64 {
            let service = if i <= 100 { "api" } else { "web" };
            let user_id = format!("u-{}", i % 80);
            let country = match i % 10 {
                0..=5 => "BR",
                6..=8 => "US",
                _ => "DE",
            };
            rt.execute_query(&format!(
                "INSERT INTO req_logs (service, user_id, country, latency_ms) VALUES ('{service}', '{user_id}', '{country}', {}.0)",
                i
            ))
            .expect("insert log");
        }

        let summary = rt
            .execute_query(
                "SELECT APPROX_COUNT_DISTINCT(user_id) AS uv, \
                        APPROX_PERCENTILE(latency_ms, 0.50) AS p50, \
                        APPROX_PERCENTILE(latency_ms, 0.99) AS p99, \
                        APPROX_TOP_K(country, 2) AS top_countries \
                 FROM req_logs",
            )
            .expect("approx summary");
        assert_eq!(summary.result.records.len(), 1);
        let row = &summary.result.records[0];
        let uv = match row.get("uv") {
            Some(Value::Integer(v)) => *v,
            other => panic!("expected integer uv, got {other:?}"),
        };
        assert!(
            (75..=85).contains(&uv),
            "expected ~80 unique users, got {uv}"
        );

        let p50 = match row.get("p50") {
            Some(Value::Float(v)) => *v,
            other => panic!("expected float p50, got {other:?}"),
        };
        let p99 = match row.get("p99") {
            Some(Value::Float(v)) => *v,
            other => panic!("expected float p99, got {other:?}"),
        };
        assert!(
            (90.0..=110.0).contains(&p50),
            "expected p50 ~100, got {p50}"
        );
        assert!(
            (190.0..=200.0).contains(&p99),
            "expected p99 ~198, got {p99}"
        );

        let top = match row.get("top_countries") {
            Some(Value::Array(items)) => items.clone(),
            other => panic!("expected array top_countries, got {other:?}"),
        };
        assert_eq!(top, vec![Value::text("BR"), Value::text("US")]);
    }

    #[test]
    fn tier_b_mergeable_hll_and_tdigest_rollups_compose_without_rescanning_raw_rows() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        rt.execute_query(
            "CREATE TABLE raw_events (day TEXT, hour INTEGER, user_id TEXT, latency_ms DOUBLE)",
        )
        .expect("create raw_events");
        rt.execute_query(
            "CREATE TABLE hourly_rollup (day TEXT, hour INTEGER, users_hll BLOB, latency_td BLOB)",
        )
        .expect("create hourly_rollup");

        // Hour 0: users u-0..u-199, latency 1..=200
        for i in 0..200u64 {
            rt.execute_query(&format!(
                "INSERT INTO raw_events (day, hour, user_id, latency_ms) VALUES ('2026-12-19', 0, 'u-{i}', {}.0)",
                i + 1
            ))
            .expect("insert hour 0");
        }
        // Hour 1: users u-100..u-299 (100 overlap with hour 0 -> 300 distinct total), latency 201..=400
        for i in 100..300u64 {
            rt.execute_query(&format!(
                "INSERT INTO raw_events (day, hour, user_id, latency_ms) VALUES ('2026-12-19', 1, 'u-{i}', {}.0)",
                i + 101
            ))
            .expect("insert hour 1");
        }

        // Materialize hourly rollup with mergeable HLL + T-Digest states.
        rt.execute_query(
            "INSERT INTO hourly_rollup (day, hour, users_hll, latency_td) \
             SELECT day, hour, HLL_STATE(user_id), TDIGEST_STATE(latency_ms) \
             FROM raw_events GROUP BY day, hour",
        )
        .expect("populate hourly rollup");

        // Drop raw_events completely to prove daily queries never touch raw rows!
        rt.execute_query("DROP TABLE raw_events")
            .expect("drop raw_events");

        // Query per-hour sketches directly via scalar extractors.
        let per_hour = rt
            .execute_query(
                "SELECT hour, HLL_COUNT(users_hll) AS uv, TDIGEST_QUANTILE(latency_td, 0.50) AS p50 \
                 FROM hourly_rollup ORDER BY hour ASC",
            )
            .expect("per-hour scalar extract");
        assert_eq!(per_hour.result.records.len(), 2);
        let h0_uv = match per_hour.result.records[0].get("uv") {
            Some(Value::Integer(v)) => *v,
            other => panic!("expected integer h0 uv, got {other:?}"),
        };
        assert!((185..=215).contains(&h0_uv), "h0_uv={h0_uv}");

        // Roll up hourly -> daily via composable HLL_COUNT(HLL_MERGE(...)) and
        // TDIGEST_QUANTILE(TDIGEST_MERGE(...), 0.99) in a single SQL query!
        let daily = rt
            .execute_query(
                "SELECT day, \
                        HLL_COUNT(HLL_MERGE(users_hll)) AS daily_uv, \
                        TDIGEST_QUANTILE(TDIGEST_MERGE(latency_td), 0.50) AS daily_p50, \
                        TDIGEST_QUANTILE(TDIGEST_MERGE(latency_td), 0.99) AS daily_p99 \
                 FROM hourly_rollup GROUP BY day",
            )
            .expect("daily rollup query");
        assert_eq!(daily.result.records.len(), 1);
        let drow = &daily.result.records[0];
        let daily_uv = match drow.get("daily_uv") {
            Some(Value::Integer(v)) => *v,
            other => panic!("expected integer daily_uv, got {other:?}"),
        };
        let daily_p50 = match drow.get("daily_p50") {
            Some(Value::Float(v)) => *v,
            other => panic!("expected float daily_p50, got {other:?}"),
        };
        let daily_p99 = match drow.get("daily_p99") {
            Some(Value::Float(v)) => *v,
            other => panic!("expected float daily_p99, got {other:?}"),
        };
        assert!(
            (280..=320).contains(&daily_uv),
            "expected ~300 merged unique users across hours, got {daily_uv}"
        );
        assert!(
            (185.0..=215.0).contains(&daily_p50),
            "expected merged p50 ~200, got {daily_p50}"
        );
        assert!(
            (385.0..=400.0).contains(&daily_p99),
            "expected merged p99 ~396, got {daily_p99}"
        );
    }

    #[test]
    fn spill_codec_roundtrips_and_merges_tier_b_sketch_states() {
        use super::{
            AggregateGroup, AggregateGroupKey, CompiledAggPlan, GroupKeyPart, SlottedAggState,
        };
        use crate::storage::query::executors::agg_spill::SpilledHashAgg;
        use reddb_engine::query::runtime::sketches::{HyperLogLog, SpaceSavingTopK, TDigest};

        let dir = tempfile::tempdir().expect("spill tempdir");
        let plan = CompiledAggPlan::compile(&[]).expect("empty plan");
        let key = vec![GroupKeyPart::Rendered("region-us".to_string())];

        // Partition 1 state
        let mut hll1 = HyperLogLog::new();
        let mut mhll1 = HyperLogLog::new();
        let mut td1 = TDigest::new();
        let mut mtd1 = TDigest::new();
        let mut tk1 = SpaceSavingTopK::new();
        for i in 1..=200u64 {
            hll1.add(format!("u-{i}").as_bytes());
            mhll1.add(format!("m-{i}").as_bytes());
            td1.add(i as f64);
            mtd1.add(i as f64);
        }
        tk1.add("BR".into(), 40);
        tk1.add("US".into(), 20);

        let mut state1 = SlottedAggState::new(&plan);
        state1.approx_hlls = vec![Some(hll1), None];
        state1.merged_hlls = vec![Some(mhll1)];
        state1.approx_tdigests = vec![Some(td1), None];
        state1.merged_tdigests = vec![Some(mtd1)];
        state1.approx_top_k = vec![Some(tk1), None];

        // Partition 2 state (overlapping users + upper latencies + heavier US count)
        let mut hll2 = HyperLogLog::new();
        let mut mhll2 = HyperLogLog::new();
        let mut td2 = TDigest::new();
        let mut mtd2 = TDigest::new();
        let mut tk2 = SpaceSavingTopK::new();
        for i in 101..=300u64 {
            hll2.add(format!("u-{i}").as_bytes());
            mhll2.add(format!("m-{i}").as_bytes());
            td2.add((i + 100) as f64);
            mtd2.add((i + 100) as f64);
        }
        tk2.add("US".into(), 50);
        tk2.add("DE".into(), 10);

        let mut state2 = SlottedAggState::new(&plan);
        state2.approx_hlls = vec![Some(hll2), None];
        state2.merged_hlls = vec![Some(mhll2)];
        state2.approx_tdigests = vec![Some(td2), None];
        state2.merged_tdigests = vec![Some(mtd2)];
        state2.approx_top_k = vec![Some(tk2), None];

        let mut agg =
            SpilledHashAgg::<AggregateGroupKey, AggregateGroup>::new(dir.path(), 512 * 1024, 1);
        agg.accumulate(
            key.clone(),
            AggregateGroup {
                group_values: vec![Value::text("region-us")],
                state: state1,
            },
        )
        .expect("accumulate part 1");
        agg.spill_partition().expect("spill part 1");

        agg.accumulate(
            key.clone(),
            AggregateGroup {
                group_values: vec![Value::text("region-us")],
                state: state2,
            },
        )
        .expect("accumulate part 2");
        agg.spill_partition().expect("spill part 2");

        assert_eq!(agg.spilled_batch_count(), 2);
        let mut drained = agg.drain().expect("drain and merge spilled sketches");
        let merged = drained.remove(&key).expect("merged group present").state;

        assert!(merged.approx_hlls[1].is_none());
        assert!(merged.approx_tdigests[1].is_none());
        assert!(merged.approx_top_k[1].is_none());

        let hll_est = merged.approx_hlls[0]
            .as_ref()
            .expect("approx_hll present")
            .count();
        assert!(
            (280..=320).contains(&hll_est),
            "expected ~300 distinct users after spill+merge, got {hll_est}"
        );
        let mhll_est = merged.merged_hlls[0]
            .as_ref()
            .expect("merged_hll present")
            .count();
        assert!(
            (280..=320).contains(&mhll_est),
            "expected ~300 merged HLL users after spill+merge, got {mhll_est}"
        );

        let p50 = merged.approx_tdigests[0]
            .as_ref()
            .expect("approx_tdigest present")
            .quantile(0.50)
            .expect("p50 present");
        let mp95 = merged.merged_tdigests[0]
            .as_ref()
            .expect("merged_tdigest present")
            .quantile(0.95)
            .expect("p95 present");
        assert!((180.0..=220.0).contains(&p50), "spilled p50={p50}");
        assert!((365.0..=400.0).contains(&mp95), "spilled merged p95={mp95}");

        assert_eq!(
            merged.approx_top_k[0]
                .as_ref()
                .expect("approx_top_k present")
                .top_k(2),
            vec![("US".to_string(), 70), ("BR".to_string(), 40)]
        );
    }

    #[test]
    fn sql_histogram_state_merge_quantile_mean_count_end_to_end_and_fail_closed() {
        use crate::api::RedDBOptions;
        use crate::runtime::RedDBRuntime;
        use reddb_engine::query::runtime::histogram::ExplicitBucketHistogram;

        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query("CREATE TABLE raw_metrics (region TEXT, latency_ms DOUBLE)")
            .expect("create raw_metrics");
        rt.execute_query("CREATE TABLE regional_histograms (region TEXT, hist BLOB)")
            .expect("create regional_histograms");
        rt.execute_query("CREATE TABLE empty_metrics (region TEXT, latency_ms DOUBLE)")
            .expect("create empty_metrics");

        // Unequal region sample sizes: us-east (5), eu-west (37), ap-south (13) = 55 total.
        for val in [4.0, 9.5, 12.0, 48.0, 120.0] {
            rt.execute_query(&format!(
                "INSERT INTO raw_metrics (region, latency_ms) VALUES ('us-east', {val})"
            ))
            .expect("insert us-east");
        }
        for i in 1..=37u64 {
            let val = (i as f64) * 15.0;
            rt.execute_query(&format!(
                "INSERT INTO raw_metrics (region, latency_ms) VALUES ('eu-west', {val})"
            ))
            .expect("insert eu-west");
        }
        for val in [
            1.0, 2.0, 10.0, 50.0, 50.5, 99.0, 100.0, 250.0, 499.0, 500.0, 750.0, 900.0, 1200.0,
        ] {
            rt.execute_query(&format!(
                "INSERT INTO raw_metrics (region, latency_ms) VALUES ('ap-south', {val})"
            ))
            .expect("insert ap-south");
        }
        // NULL observation must be ignored per SQL aggregate semantics.
        rt.execute_query("INSERT INTO raw_metrics (region, latency_ms) VALUES ('us-east', NULL)")
            .expect("insert null");

        // Combined single-pass reference directly over raw_metrics.
        let combined = rt
            .execute_query(
                "SELECT \
                 HISTOGRAM_QUANTILE(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500), 0.50) AS p50, \
                 HISTOGRAM_QUANTILE(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500), 0.95) AS p95, \
                 HISTOGRAM_MEAN(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500)) AS mean_ms, \
                 HISTOGRAM_COUNT(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500)) AS cnt \
                 FROM raw_metrics",
            )
            .expect("combined query");
        assert_eq!(combined.result.records.len(), 1);
        let combined_row = &combined.result.records[0];

        // Materialize per-region states, then drop raw_metrics completely.
        rt.execute_query(
            "INSERT INTO regional_histograms (region, hist) \
             SELECT region, HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500) \
             FROM raw_metrics GROUP BY region",
        )
        .expect("populate regional_histograms");
        rt.execute_query("DROP TABLE raw_metrics")
            .expect("drop raw_metrics");

        // Roll up per-region states via composable HISTOGRAM_MERGE + scalar extractors.
        let merged = rt
            .execute_query(
                "SELECT \
                    HISTOGRAM_QUANTILE(HISTOGRAM_MERGE(hist), 0.50) AS p50, \
                    HISTOGRAM_QUANTILE(HISTOGRAM_MERGE(hist), 0.95) AS p95, \
                    HISTOGRAM_MEAN(HISTOGRAM_MERGE(hist)) AS mean_ms, \
                    HISTOGRAM_COUNT(HISTOGRAM_MERGE(hist)) AS cnt \
                 FROM regional_histograms",
            )
            .expect("merged rollup query");
        assert_eq!(merged.result.records.len(), 1);
        let merged_row = &merged.result.records[0];

        assert_eq!(merged_row.get("cnt"), Some(&Value::Integer(55)));
        assert_eq!(merged_row.get("cnt"), combined_row.get("cnt"));
        assert_eq!(merged_row.get("mean_ms"), combined_row.get("mean_ms"));
        assert_eq!(merged_row.get("p50"), combined_row.get("p50"));
        assert_eq!(merged_row.get("p95"), combined_row.get("p95"));

        // Empty table returns NULL (never synthesizing 0.0).
        let empty_agg = rt
            .execute_query(
                "SELECT \
                    HISTOGRAM_STATE(latency_ms, 10, 50) AS state_blob, \
                    HISTOGRAM_MEAN(HISTOGRAM_STATE(latency_ms, 10, 50)) AS empty_mean, \
                    HISTOGRAM_QUANTILE(HISTOGRAM_STATE(latency_ms, 10, 50), 0.5) AS empty_p50 \
                 FROM empty_metrics",
            )
            .expect("empty table agg");
        assert_eq!(
            empty_agg.result.records[0].get("state_blob"),
            Some(&Value::Null)
        );
        assert_eq!(
            empty_agg.result.records[0].get("empty_mean"),
            Some(&Value::Null)
        );
        assert_eq!(
            empty_agg.result.records[0].get("empty_p50"),
            Some(&Value::Null)
        );

        // Empty RHB1 blob returns NULL for mean/quantile (never 0.0) and 0 for count.
        let empty_rhb = ExplicitBucketHistogram::new(vec![10.0, 50.0])
            .expect("empty hist")
            .encode_binary();
        rt.execute_query("CREATE TABLE empty_rhb_tbl (h BLOB)")
            .expect("create empty_rhb_tbl");
        rt.execute_query_with_params(
            "INSERT INTO empty_rhb_tbl (h) VALUES ($1)",
            &[Value::Blob(empty_rhb)],
        )
        .expect("insert empty rhb");
        let empty_scalar = rt
            .execute_query(
                "SELECT \
                    HISTOGRAM_MEAN(h) AS m, \
                    HISTOGRAM_QUANTILE(h, 0.5) AS q, \
                    HISTOGRAM_COUNT(h) AS c \
                 FROM empty_rhb_tbl",
            )
            .expect("empty rhb scalars");
        assert_eq!(empty_scalar.result.records[0].get("m"), Some(&Value::Null));
        assert_eq!(empty_scalar.result.records[0].get("q"), Some(&Value::Null));
        assert_eq!(
            empty_scalar.result.records[0].get("c"),
            Some(&Value::Integer(0))
        );

        // Fail-closed on non-monotonic bounds even over an empty table.
        assert!(rt
            .execute_query("SELECT HISTOGRAM_STATE(latency_ms, 100, 50) FROM empty_metrics")
            .is_err());
        assert!(rt
            .execute_query(
                "SELECT region, HISTOGRAM_STATE(latency_ms, 10, 10) \
                 FROM empty_metrics GROUP BY region"
            )
            .is_err());

        // Fail-closed on out-of-range quantile.
        assert!(rt
            .execute_query("SELECT HISTOGRAM_QUANTILE(hist, -0.1) FROM regional_histograms")
            .is_err());
        assert!(rt
            .execute_query("SELECT HISTOGRAM_QUANTILE(hist, 1.5) FROM regional_histograms")
            .is_err());

        // Fail-closed on incompatible bucket schema in HISTOGRAM_MERGE.
        let mut mismatched =
            ExplicitBucketHistogram::new(vec![10.0, 60.0, 100.0, 500.0]).expect("mismatched hist");
        mismatched.observe(25.0).expect("observe mismatched");
        rt.execute_query_with_params(
            "INSERT INTO regional_histograms (region, hist) VALUES ('bad-region', $1)",
            &[Value::Blob(mismatched.encode_binary())],
        )
        .expect("insert mismatched");
        let mismatch_err = rt
            .execute_query("SELECT HISTOGRAM_MERGE(hist) FROM regional_histograms")
            .expect_err("mismatched bounds must fail closed");
        assert!(
            mismatch_err
                .to_string()
                .contains("incompatible histogram bound"),
            "unexpected error: {mismatch_err}"
        );

        // Fail-closed on corrupt RHB1 bytes in both HISTOGRAM_MERGE and scalar extractors.
        rt.execute_query("CREATE TABLE corrupt_rhb (h BLOB)")
            .expect("create corrupt_rhb");
        rt.execute_query_with_params(
            "INSERT INTO corrupt_rhb (h) VALUES ($1)",
            &[Value::Blob(b"CORRUPT_RHB1".to_vec())],
        )
        .expect("insert corrupt");
        for bad_sql in [
            "SELECT HISTOGRAM_MERGE(h) FROM corrupt_rhb",
            "SELECT HISTOGRAM_QUANTILE(h, 0.5) FROM corrupt_rhb",
            "SELECT HISTOGRAM_MEAN(h) FROM corrupt_rhb",
            "SELECT HISTOGRAM_COUNT(h) FROM corrupt_rhb",
        ] {
            assert!(
                rt.execute_query(bad_sql).is_err(),
                "expected fail-closed error for: {bad_sql}"
            );
        }
    }

    #[test]
    fn spill_codec_roundtrips_and_merges_histogram_states() {
        use super::{AggregateGroup, CompiledAggPlan, GroupKeyPart, SlottedAggState};
        use crate::storage::query::executors::agg_spill::SpilledHashAgg;
        use reddb_engine::query::runtime::aggregation::HistogramSlotState;
        use reddb_engine::query::runtime::histogram::ExplicitBucketHistogram;

        let dir = tempfile::tempdir().expect("spill tempdir");
        let plan = CompiledAggPlan::compile(&[]).expect("empty plan");
        let key = vec![GroupKeyPart::Rendered("region-eu".to_string())];

        let mut h1 = ExplicitBucketHistogram::new(vec![10.0, 50.0, 100.0]).expect("h1");
        h1.observe(5.0).expect("obs1");
        h1.observe(20.0).expect("obs2");
        let mut h2 = ExplicitBucketHistogram::new(vec![10.0, 50.0, 100.0]).expect("h2");
        h2.observe(75.0).expect("obs3");
        h2.observe(150.0).expect("obs4");

        let mut state1 = SlottedAggState::new(&plan);
        state1.count = 2;
        state1.histogram_states = vec![
            HistogramSlotState::Populated(h1.clone()),
            HistogramSlotState::Configured(
                ExplicitBucketHistogram::new(vec![1.0, 5.0]).expect("cfg"),
            ),
        ];
        state1.merged_histograms = vec![
            HistogramSlotState::Populated(h1),
            HistogramSlotState::Failed("bad payload".to_string()),
        ];

        let mut state2 = SlottedAggState::new(&plan);
        state2.count = 2;
        state2.histogram_states = vec![
            HistogramSlotState::Populated(h2.clone()),
            HistogramSlotState::Configured(
                ExplicitBucketHistogram::new(vec![1.0, 5.0]).expect("cfg"),
            ),
        ];
        state2.merged_histograms =
            vec![HistogramSlotState::Populated(h2), HistogramSlotState::Empty];

        let mut agg: SpilledHashAgg<Vec<GroupKeyPart>, AggregateGroup> =
            SpilledHashAgg::new(dir.path(), 4096, 64);
        agg.accumulate(
            key.clone(),
            AggregateGroup {
                group_values: vec![Value::text("region-eu")],
                state: state1,
            },
        )
        .expect("accumulate part 1");
        agg.spill_partition().expect("spill part 1");
        agg.accumulate(
            key.clone(),
            AggregateGroup {
                group_values: vec![Value::text("region-eu")],
                state: state2,
            },
        )
        .expect("accumulate part 2");
        agg.spill_partition().expect("spill part 2");

        let mut drained = agg.drain().expect("drain spilled histograms");
        let merged = drained.remove(&key).expect("merged group present").state;
        let HistogramSlotState::Populated(ref merged_state) = merged.histogram_states[0] else {
            panic!("expected populated histogram_states[0]");
        };
        assert_eq!(merged_state.total_count(), 4);
        assert_eq!(merged_state.mean(), Some(62.5));
        assert!(matches!(
            merged.histogram_states[1],
            HistogramSlotState::Configured(_)
        ));
        let HistogramSlotState::Populated(ref merged_m) = merged.merged_histograms[0] else {
            panic!("expected populated merged_histograms[0]");
        };
        assert_eq!(merged_m.total_count(), 4);
        assert_eq!(
            merged.merged_histograms[1],
            HistogramSlotState::Failed("bad payload".to_string())
        );
    }

    #[test]
    fn b35c_backed_groupby_and_cold_mixed_oltp_parity_and_perf() {
        use crate::api::RedDBOptions;
        use crate::runtime::RedDBRuntime;
        use std::time::Instant;

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b35c.rdb");
        let mut options = RedDBOptions::persistent(&db_path)
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        options.group_commit.window_us_override = Some(0);
        let rt = RedDBRuntime::with_options(options.clone()).expect("open");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");

        rt.execute_query(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant TEXT, balance BIGINT, payload TEXT)",
        )
        .expect("create table");
        rt.execute_query("CREATE INDEX idx_accounts_tenant ON accounts (tenant)")
            .expect("create tenant index");

        let payload = "x".repeat(200);
        let total_rows: i64 = 16_000;
        let tenants = 16i64;
        for batch_start in (1..=total_rows).step_by(100) {
            let mut placeholders = Vec::with_capacity(100);
            let mut params = Vec::with_capacity(400);
            for i in 0..100i64 {
                let id = batch_start + i;
                let base = i * 4;
                placeholders.push(format!(
                    "(${}, ${}, ${}, ${})",
                    base + 1,
                    base + 2,
                    base + 3,
                    base + 4
                ));
                params.push(Value::Integer(id));
                params.push(Value::text(format!("tenant-{:02}", id % tenants)));
                params.push(Value::BigInt(id * 10));
                params.push(Value::text(payload.clone()));
            }
            let sql = format!(
                "INSERT INTO accounts (id, tenant, balance, payload) VALUES {}",
                placeholders.join(", ")
            );
            rt.execute_query_with_params(&sql, &params)
                .expect("batch insert");
        }

        let query_unordered =
            "SELECT tenant, COUNT(*), SUM(balance), AVG(balance) FROM accounts GROUP BY tenant";
        let query_ordered =
            "SELECT tenant, COUNT(*), SUM(balance) FROM accounts GROUP BY tenant ORDER BY tenant";

        let extract_groups = |res: &crate::runtime::RuntimeQueryResult| -> Vec<(String, i64, f64)> {
            let mut out: Vec<(String, i64, f64)> = res
                .result
                .records
                .iter()
                .map(|r| {
                    let t = match r.get("tenant") {
                        Some(Value::Text(s)) => s.to_string(),
                        other => panic!("expected text tenant, got {other:?}"),
                    };
                    let c = match r.get("COUNT(*)") {
                        Some(Value::Integer(n)) => *n,
                        Some(Value::UnsignedInteger(n)) => *n as i64,
                        other => panic!("expected int count, got {other:?}"),
                    };
                    let s = match r.get("SUM(balance)") {
                        Some(Value::Integer(n)) => *n as f64,
                        Some(Value::BigInt(n)) => *n as f64,
                        Some(Value::Float(f)) => *f,
                        other => panic!("expected numeric sum, got {other:?}"),
                    };
                    (t, c, s)
                })
                .collect();
            out.sort_by(|a, b| a.0.cmp(&b.0));
            out
        };

        // 1. Pre-checkpoint (resident) baseline
        let baseline_res = rt.execute_query(query_unordered).expect("resident warmup");
        let baseline_groups = extract_groups(&baseline_res);
        assert_eq!(baseline_groups.len(), tenants as usize);
        let t0 = Instant::now();
        for _ in 0..5 {
            let r = rt.execute_query(query_unordered).expect("resident groupby");
            assert_eq!(r.result.records.len(), tenants as usize);
        }
        let resident_ms = t0.elapsed().as_secs_f64() * 1000.0 / 5.0;

        let t0_ord = Instant::now();
        for _ in 0..5 {
            let r = rt.execute_query(query_ordered).expect("resident ordered");
            assert_eq!(r.result.records.len(), tenants as usize);
        }
        let resident_ord_ms = t0_ord.elapsed().as_secs_f64() * 1000.0 / 5.0;

        // 2. Force publication to paged backing (`0` overlay rows)
        rt.checkpoint().expect("checkpoint to paged backing");
        let mgr = rt
            .db()
            .store()
            .get_collection("accounts")
            .expect("accounts");
        assert!(
            mgr.has_backing(),
            "accounts must have paged backing after checkpoint"
        );

        let backed0_res = rt.execute_query(query_unordered).expect("backed0 warmup");
        assert_eq!(extract_groups(&backed0_res), baseline_groups);
        let t1 = Instant::now();
        let (_, backed0_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            for _ in 0..5 {
                let r = rt.execute_query(query_unordered).expect("backed0 groupby");
                assert_eq!(r.result.records.len(), tenants as usize);
            }
        });
        let backed0_ms = t1.elapsed().as_secs_f64() * 1000.0 / 5.0;

        let t1_ord = Instant::now();
        for _ in 0..5 {
            let r = rt.execute_query(query_ordered).expect("backed0 ordered");
            assert_eq!(r.result.records.len(), tenants as usize);
            // Verify strict ORDER BY tenant ascending
            let names: Vec<String> = r
                .result
                .records
                .iter()
                .map(|rec| rec.get("tenant").unwrap().display_string())
                .collect();
            let mut sorted = names.clone();
            sorted.sort();
            assert_eq!(names, sorted, "ORDER BY tenant must be strictly sorted");
        }
        let backed0_ord_ms = t1_ord.elapsed().as_secs_f64() * 1000.0 / 5.0;

        // 3. Cold FastParamUpdatePlan updates (exercises overlay shadowing + xmax + new rows!)
        let update_sql = "UPDATE accounts SET balance = balance + $1 WHERE id = $2";
        // Warm update plan on 1 row first (`1` overlay write)
        rt.execute_query_with_params(update_sql, &[Value::Integer(100), Value::Integer(1)])
            .expect("update id=1");
        let backed1_res = rt.execute_query(query_unordered).expect("backed1 groupby");
        let mut expected_after_1 = baseline_groups.clone();
        expected_after_1[1].2 += 100.0; // id=1 -> tenant-01
        assert_eq!(extract_groups(&backed1_res), expected_after_1);

        // Now run 400 cold updates across disjoint IDs (2..=401) and track logical page reads!
        let tu = Instant::now();
        let (_, update_scan_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            for id in 2..=401i64 {
                let r = rt
                    .execute_query_with_params(
                        update_sql,
                        &[Value::Integer(50), Value::Integer(id)],
                    )
                    .expect("cold update");
                assert_eq!(r.affected_rows, 1);
            }
        });
        let cold_update_400_ms = tu.elapsed().as_secs_f64() * 1000.0;
        let cold_update_page_reads = update_scan_metrics.logical_page_reads;

        // Delete 16 rows (one per tenant, ids 1000..1016) to test tombstones + backing.removed!
        for id in 1000..1016i64 {
            let r = rt
                .execute_query_with_params(
                    "DELETE FROM accounts WHERE id = $1",
                    &[Value::Integer(id)],
                )
                .expect("delete cold row");
            assert_eq!(r.affected_rows, 1);
        }

        // Insert 200 brand-new overlay rows (ids 20_001..=20_200)
        for batch_start in (20_001..=20_200i64).step_by(100) {
            let mut placeholders = Vec::with_capacity(100);
            let mut params = Vec::with_capacity(400);
            for i in 0..100i64 {
                let id = batch_start + i;
                let base = i * 4;
                placeholders.push(format!(
                    "(${}, ${}, ${}, ${})",
                    base + 1,
                    base + 2,
                    base + 3,
                    base + 4
                ));
                params.push(Value::Integer(id));
                params.push(Value::text(format!("tenant-{:02}", id % tenants)));
                params.push(Value::BigInt(id * 10));
                params.push(Value::text(payload.clone()));
            }
            let sql = format!(
                "INSERT INTO accounts (id, tenant, balance, payload) VALUES {}",
                placeholders.join(", ")
            );
            rt.execute_query_with_params(&sql, &params)
                .expect("overlay batch insert");
        }

        // Compute exact expected groups via ground truth arithmetic
        let mut expected_overlay = expected_after_1;
        for id in 2..=401i64 {
            expected_overlay[(id % tenants) as usize].2 += 50.0;
        }
        for id in 1000..1016i64 {
            let t = (id % tenants) as usize;
            expected_overlay[t].1 -= 1;
            expected_overlay[t].2 -= (id * 10) as f64;
        }
        for id in 20_001..=20_200i64 {
            let t = (id % tenants) as usize;
            expected_overlay[t].1 += 1;
            expected_overlay[t].2 += (id * 10) as f64;
        }

        let overlay_res = rt
            .execute_query(query_unordered)
            .expect("backed+overlay groupby");
        assert_eq!(extract_groups(&overlay_res), expected_overlay);
        let t2 = Instant::now();
        for _ in 0..5 {
            let r = rt
                .execute_query(query_unordered)
                .expect("backed+overlay groupby");
            assert_eq!(r.result.records.len(), tenants as usize);
        }
        let backed_overlay_ms = t2.elapsed().as_secs_f64() * 1000.0 / 5.0;

        eprintln!(
            "[B-35c BENCH] rows=16000 resident={resident_ms:.2}ms resident_ord={resident_ord_ms:.2}ms \
             backed0={backed0_ms:.2}ms (file_reads={} cache_hits={}) backed0_ord={backed0_ord_ms:.2}ms \
             backed_overlay={backed_overlay_ms:.2}ms cold_400_updates={cold_update_400_ms:.2}ms \
             cold_400_page_reads={cold_update_page_reads}",
            backed0_metrics.file_page_reads, backed0_metrics.page_cache_hits
        );
        assert_eq!(
            backed0_metrics.file_page_reads, 0,
            "warm backed0 GROUP BY must stay 100% cache-resident with 0 file re-reads"
        );
        // With 16k rows in a 2-level B-tree, 1x PK hash lookup (~3 pages) + 1x
        // primary lookup (~4 pages) = ~2,800 logical page reads vs 6,803 before.
        assert!(
            cold_update_page_reads <= 3_200,
            "expected <= 3200 logical page reads across 400 cold updates (1x lookup), got {cold_update_page_reads}"
        );
    }

    #[test]
    fn b35c_backed_groupby_edge_cases_mvcc_nulls_types_reopen() {
        use crate::api::RedDBOptions;
        use crate::runtime::RedDBRuntime;

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b35c_edges.rdb");
        let mut options = RedDBOptions::persistent(&db_path)
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        options.group_commit.window_us_override = Some(0);

        let long_group = "long-toast-group-".repeat(200); // > 2 KiB -> zstd 0x85 fallback
        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("open");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            rt.execute_query(
                "CREATE TABLE mixed_agg (id INTEGER PRIMARY KEY, grp TEXT, ig INTEGER, flag BOOLEAN, val DOUBLE)",
            )
            .expect("create mixed_agg");

            // Insert NULL group, normal text, TOASTed >2 KiB text, NULL vals, and ints
            let rows: Vec<(i64, Option<&str>, Option<i64>, Option<bool>, Option<f64>)> = vec![
                (1, Some("alpha"), Some(10), Some(true), Some(1.5)),
                (2, Some("alpha"), Some(10), Some(true), None),
                (3, Some("beta"), Some(20), Some(false), Some(2.5)),
                (4, Some("beta"), Some(20), Some(false), Some(3.5)),
                (5, None, None, None, Some(10.0)),
                (6, None, None, None, None),
                (7, Some("all_null_val"), Some(30), Some(true), None),
                (
                    8,
                    Some(long_group.as_str()),
                    Some(40),
                    Some(false),
                    Some(7.0),
                ),
            ];
            for (id, grp, ig, flag, val) in rows {
                rt.execute_query_with_params(
                    "INSERT INTO mixed_agg (id, grp, ig, flag, val) VALUES ($1, $2, $3, $4, $5)",
                    &[
                        Value::Integer(id),
                        grp.map(Value::text).unwrap_or(Value::Null),
                        ig.map(Value::Integer).unwrap_or(Value::Null),
                        flag.map(Value::Boolean).unwrap_or(Value::Null),
                        val.map(Value::Float).unwrap_or(Value::Null),
                    ],
                )
                .expect("insert");
            }

            let queries = [
                "SELECT grp, COUNT(*), SUM(val), AVG(val) FROM mixed_agg GROUP BY grp ORDER BY grp ASC NULLS LAST",
                "SELECT grp, COUNT(*), SUM(val) FROM mixed_agg GROUP BY grp ORDER BY grp DESC NULLS FIRST",
                "SELECT ig, COUNT(*), SUM(ig), SUM(val) FROM mixed_agg GROUP BY ig ORDER BY ig ASC NULLS LAST",
                "SELECT flag, COUNT(*), SUM(val) FROM mixed_agg GROUP BY flag ORDER BY flag ASC NULLS LAST",
            ];
            let collect_rows = |res: crate::runtime::RuntimeQueryResult| -> Vec<Vec<Value>> {
                let cols = res.result.columns;
                res.result
                    .records
                    .into_iter()
                    .map(|r| {
                        cols.iter()
                            .map(|c| r.get(c).cloned().unwrap_or(Value::Null))
                            .collect()
                    })
                    .collect()
            };
            let resident_expected: Vec<Vec<Vec<Value>>> = queries
                .iter()
                .map(|q| collect_rows(rt.execute_query(q).expect("resident query")))
                .collect();

            // Force to paged backing and verify exact parity across every edge case
            rt.checkpoint().expect("checkpoint");
            assert!(rt
                .db()
                .store()
                .get_collection("mixed_agg")
                .unwrap()
                .has_backing());
            for (q, exp) in queries.iter().zip(resident_expected.iter()) {
                let got = collect_rows(rt.execute_query(q).expect("backed query"));
                assert_eq!(&got, exp, "backed parity mismatch for query: {q}");
            }

            // MVCC isolation: uncommitted transaction on a separate connection must
            // NOT leak into autocommit backed GROUP BY, and rollback stays hidden!
            set_current_connection_id(91);
            rt.execute_query("BEGIN").expect("begin");
            rt.execute_query(
                "INSERT INTO mixed_agg (id, grp, ig, flag, val) VALUES (99, 'alpha', 10, true, 500.0)",
            )
            .expect("tx insert");
            rt.execute_query("UPDATE mixed_agg SET val = 999.0 WHERE id = 1")
                .expect("tx update");
            set_current_connection_id(92);
            let during_tx =
                collect_rows(rt.execute_query(queries[0]).expect("autocommit during tx"));
            assert_eq!(
                during_tx, resident_expected[0],
                "uncommitted tx leaked into backed GROUP BY"
            );
            set_current_connection_id(91);
            rt.execute_query("ROLLBACK").expect("rollback");
            set_current_connection_id(92);
            let after_rb = collect_rows(
                rt.execute_query(queries[0])
                    .expect("autocommit after rollback"),
            );
            assert_eq!(
                after_rb, resident_expected[0],
                "rolled-back tx leaked into backed GROUP BY"
            );
        }

        // Cold reopen from disk
        {
            let rt = RedDBRuntime::with_options(options).expect("reopen");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            let reopened = rt
                .execute_query(
                    "SELECT grp, COUNT(*), SUM(val) FROM mixed_agg GROUP BY grp ORDER BY grp ASC NULLS LAST",
                )
                .expect("reopened groupby");
            assert_eq!(reopened.result.records.len(), 5);
            let alpha = reopened
                .result
                .records
                .iter()
                .find(|r| r.get("grp") == Some(&Value::text("alpha")))
                .expect("alpha group");
            assert_eq!(alpha.get("COUNT(*)"), Some(&Value::Integer(2)));
            assert_eq!(alpha.get("SUM(val)"), Some(&Value::Float(1.5)));
            let all_null = reopened
                .result
                .records
                .iter()
                .find(|r| r.get("grp") == Some(&Value::text("all_null_val")))
                .expect("all_null_val group");
            assert_eq!(all_null.get("COUNT(*)"), Some(&Value::Integer(1)));
            assert_eq!(all_null.get("SUM(val)"), Some(&Value::Null));
            let long_rec = reopened
                .result
                .records
                .iter()
                .find(|r| r.get("grp") == Some(&Value::text(long_group.as_str())))
                .expect("TOAST long group");
            assert_eq!(long_rec.get("COUNT(*)"), Some(&Value::Integer(1)));
            assert_eq!(long_rec.get("SUM(val)"), Some(&Value::Float(7.0)));
        }
    }

    #[test]
    fn b35c_cold_fast_param_update_concurrent_mixed_oltp_and_reopen() {
        use crate::api::RedDBOptions;
        use crate::runtime::RedDBRuntime;
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };

        std::thread::Builder::new()
            .name("b35c-cold-mixed".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                let dir = tempfile::tempdir().expect("tempdir");
                let db_path = dir.path().join("b35c_cold_mixed.rdb");
                let mut options = RedDBOptions::persistent(&db_path)
                    .with_memory_budget(256 * 1024 * 1024)
                    .with_bounded_disk_residency(true)
                    .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
                options.group_commit.window_us_override = Some(0);

                let rows = 800i64;
                let writers = 4usize;
                let updates_per_writer = 120i64;
                let delta_per_update = 7i64;
                let initial_sum: i64 = (1..=rows).map(|id| id * 10).sum();
                let expected_final_sum =
                    initial_sum + (writers as i64) * updates_per_writer * delta_per_update;

                {
                    let rt = Arc::new(RedDBRuntime::with_options(options.clone()).expect("open"));
                    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                        .expect("disable result cache");
                    rt.execute_query(
                        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant TEXT, balance BIGINT, payload TEXT)",
                    )
                    .expect("create table");
                    rt.execute_query("CREATE INDEX idx_accounts_tenant ON accounts (tenant)")
                        .expect("create index");
                    for batch_start in (1..=rows).step_by(100) {
                        let vals: Vec<String> = (batch_start..batch_start + 100)
                            .map(|id| format!("({id},'t-{}',{},'pad-{id}')", id % 8, id * 10))
                            .collect();
                        rt.execute_query(&format!(
                            "INSERT INTO accounts (id, tenant, balance, payload) VALUES {}",
                            vals.join(",")
                        ))
                        .expect("seed batch");
                    }
                    // Force all 800 rows cold into paged backing
                    rt.checkpoint().expect("initial checkpoint");
                    assert!(rt
                        .db()
                        .store()
                        .get_collection("accounts")
                        .unwrap()
                        .has_backing());

                    let done = Arc::new(AtomicBool::new(false));
                    let mut reader_handles = Vec::new();
                    for r in 0..4usize {
                        let rt_r = Arc::clone(&rt);
                        let done_r = Arc::clone(&done);
                        reader_handles.push(
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn(move || {
                                    let mut iter = 0i64;
                                    while !done_r.load(Ordering::Acquire) {
                                        if (iter + r as i64) % 10 == 0 {
                                            let res = rt_r
                                                .execute_query(
                                                    "SELECT tenant, COUNT(*), SUM(balance) FROM accounts GROUP BY tenant",
                                                )
                                                .expect("concurrent backed groupby");
                                            assert_eq!(res.result.records.len(), 8);
                                            let total_cnt: i64 = res
                                                .result
                                                .records
                                                .iter()
                                                .map(|rec| match rec.get("COUNT(*)") {
                                                    Some(Value::Integer(n)) => *n,
                                                    other => panic!("bad count: {other:?}"),
                                                })
                                                .sum();
                                            assert_eq!(total_cnt, rows);
                                        } else {
                                            let pk = ((iter * 37 + r as i64 * 13) % rows) + 1;
                                            let res = rt_r
                                                .execute_query_with_params(
                                                    "SELECT id, balance FROM accounts WHERE id = $1",
                                                    &[Value::Integer(pk)],
                                                )
                                                .expect("concurrent point read");
                                            assert_eq!(
                                                res.result.records.len(),
                                                1,
                                                "missing row pk={pk} during cold mixed OLTP"
                                            );
                                        }
                                        iter += 1;
                                    }
                                })
                                .expect("spawn reader"),
                        );
                    }

                    let mut writer_handles = Vec::new();
                    for w in 0..writers {
                        let rt_w = Arc::clone(&rt);
                        writer_handles.push(
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn(move || {
                                    for i in 0..updates_per_writer {
                                        // Mix disjoint cold PKs (first 80) and contested hot PKs (last 40)
                                        let pk = if i < 80 {
                                            (w as i64) * 100 + i + 1
                                        } else {
                                            ((i - 80) % 16) + 1
                                        };
                                        let res = rt_w
                                            .execute_query_with_params(
                                                "UPDATE accounts SET balance = balance + $1 WHERE id = $2",
                                                &[Value::Integer(delta_per_update), Value::Integer(pk)],
                                            )
                                            .expect("cold mixed update");
                                        assert_eq!(res.affected_rows, 1);
                                    }
                                })
                                .expect("spawn writer"),
                        );
                    }
                    for h in writer_handles {
                        h.join().expect("join writer");
                    }
                    done.store(true, Ordering::Release);
                    for h in reader_handles {
                        h.join().expect("join reader");
                    }

                    // Verify exact total sum + sparse post-update checkpoint
                    let res = rt
                        .execute_query("SELECT tenant, COUNT(*), SUM(balance) FROM accounts GROUP BY tenant")
                        .expect("post-mixed groupby");
                    let got_sum: i64 = res
                        .result
                        .records
                        .iter()
                        .map(|r| match r.get("SUM(balance)") {
                            Some(Value::Integer(n)) => *n,
                            Some(Value::BigInt(n)) => *n,
                            Some(Value::Float(f)) => *f as i64,
                            other => panic!("unexpected sum: {other:?}"),
                        })
                        .sum();
                    assert_eq!(got_sum, expected_final_sum, "lost update in cold mixed OLTP");
                    let sec_res = rt
                        .execute_query("SELECT id, balance FROM accounts WHERE tenant = 't-3'")
                        .expect("secondary index scan after FastParamUpdatePlan");
                    assert_eq!(
                        sec_res.result.records.len(),
                        (rows / 8) as usize,
                        "secondary index idx_accounts_tenant count mismatch after FastParamUpdatePlan"
                    );
                    rt.checkpoint().expect("post-update sparse checkpoint");
                }

                // Cold reopen from disk and re-verify exact persisted balances
                {
                    let rt = RedDBRuntime::with_options(options).expect("reopen");
                    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                        .expect("disable result cache");
                    let res = rt
                        .execute_query("SELECT tenant, COUNT(*), SUM(balance) FROM accounts GROUP BY tenant ORDER BY tenant")
                        .expect("reopened groupby");
                    assert_eq!(res.result.records.len(), 8);
                    let got_sum: i64 = res
                        .result
                        .records
                        .iter()
                        .map(|r| match r.get("SUM(balance)") {
                            Some(Value::Integer(n)) => *n,
                            Some(Value::BigInt(n)) => *n,
                            Some(Value::Float(f)) => *f as i64,
                            other => panic!("unexpected sum: {other:?}"),
                        })
                        .sum();
                    assert_eq!(got_sum, expected_final_sum, "reopened sum mismatch");
                }
            })
            .expect("spawn")
            .join()
            .expect("join");
    }
}

#[cfg(test)]
mod b90a_exact_sum_tests {
    use super::*;
    use crate::runtime::query_exec::document_scan::{
        borrowed_doc_scan_override_lock, ScopedBorrowedDocScanOverride,
    };
    use crate::storage::query::executors::agg_spill::{Mergeable, SpillCodec};
    use crate::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    use reddb_engine::query::runtime::aggregation::aggregate_projection_result_with_host;

    fn open_persistent(path: &std::path::Path) -> RedDBRuntime {
        let options = RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("storage profile");
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("open paged runtime")
    }

    #[test]
    fn b90a_document_and_table_exact_sum_2_53_plus_1_and_float_preservation() {
        let _lock = borrowed_doc_scan_override_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b90a.rdb");
        let big_base: i64 = 9_007_199_254_740_992; // 2^53
        let expected_pos: i64 = 9_007_199_254_740_993; // 2^53 + 1
        let expected_neg: i64 = -9_007_199_254_740_993;

        let verify_queries = |rt: &RedDBRuntime, phase: &str| {
            // 1. DOCUMENT GROUP BY SUM — both borrowed scan ON and OFF
            for borrowed in [true, false] {
                let _guard = ScopedBorrowedDocScanOverride::force(borrowed);
                let res = rt
                    .execute_query(
                        "SELECT grp, SUM(amount) AS total FROM docs GROUP BY grp ORDER BY grp",
                    )
                    .expect("doc group by sum");
                let by_grp: std::collections::BTreeMap<String, Value> = res
                    .result
                    .records
                    .iter()
                    .map(|r| {
                        let g = match r.get("grp") {
                            Some(Value::Text(s)) => s.to_string(),
                            other => panic!("{phase} borrowed={borrowed}: bad grp {other:?}"),
                        };
                        let total = r.get("total").cloned().unwrap_or(Value::Null);
                        (g, total)
                    })
                    .collect();
                assert_eq!(
                    by_grp.get("big"),
                    Some(&Value::Integer(expected_pos)),
                    "{phase} borrowed={borrowed}: doc SUM(2^53 + 1) must be exact i64"
                );
                assert_eq!(
                    by_grp.get("neg"),
                    Some(&Value::Integer(expected_neg)),
                    "{phase} borrowed={borrowed}: doc SUM(-(2^53 + 1)) must be exact i64"
                );
                assert_eq!(
                    by_grp.get("flt"),
                    Some(&Value::Float(4.0)),
                    "{phase} borrowed={borrowed}: doc SUM(1.5 + 2.5) must stay Value::Float(4.0)"
                );
                assert_eq!(
                    by_grp.get("mix"),
                    Some(&Value::Float(3.0)),
                    "{phase} borrowed={borrowed}: doc SUM(1 + 2.0) must stay Value::Float(3.0)"
                );
                assert_eq!(
                    by_grp.get("nulls"),
                    Some(&Value::Null),
                    "{phase} borrowed={borrowed}: doc SUM(NULL) must be Value::Null"
                );

                // Ungrouped DOCUMENT SUM
                let scalar = rt
                    .execute_query("SELECT SUM(amount) AS total FROM docs WHERE grp = 'big'")
                    .expect("doc ungrouped sum");
                assert_eq!(
                    scalar.result.records[0].get("total"),
                    Some(&Value::Integer(expected_pos)),
                    "{phase} borrowed={borrowed}: doc ungrouped SUM(2^53 + 1)"
                );
            }

            // 2. TABLE GROUP BY SUM (resident fast path, backed projected bail, covering BTREE, pushdown, generic)
            let tbl_res = rt
                .execute_query(
                    "SELECT grp, SUM(amount) AS total, SUM(fval) AS ftotal \
                     FROM tbl GROUP BY grp ORDER BY grp",
                )
                .expect("table group by sum");
            let tbl_by_grp: std::collections::BTreeMap<String, (Value, Value)> = tbl_res
                .result
                .records
                .iter()
                .map(|r| {
                    let g = match r.get("grp") {
                        Some(Value::Text(s)) => s.to_string(),
                        other => panic!("{phase}: bad table grp {other:?}"),
                    };
                    (
                        g,
                        (
                            r.get("total").cloned().unwrap_or(Value::Null),
                            r.get("ftotal").cloned().unwrap_or(Value::Null),
                        ),
                    )
                })
                .collect();
            assert_eq!(
                tbl_by_grp.get("big"),
                Some(&(Value::Integer(expected_pos), Value::Float(4.0))),
                "{phase}: table GROUP BY exact 2^53+1 and Float(4.0)"
            );
            assert_eq!(
                tbl_by_grp.get("neg"),
                Some(&(Value::Integer(expected_neg), Value::Float(2.0))),
                "{phase}: table GROUP BY exact -(2^53+1) and Float(2.0)"
            );
            assert_eq!(
                tbl_by_grp.get("nulls"),
                Some(&(Value::Null, Value::Null)),
                "{phase}: table GROUP BY all-NULL"
            );

            // Single-slot covering BTREE ordered GROUP BY (one numeric slot per covering index)
            let cov_int = rt
                .execute_query(
                    "SELECT grp, SUM(amount) AS total FROM tbl GROUP BY grp ORDER BY grp LIMIT 10",
                )
                .expect("covering int group by");
            let cov_big = cov_int
                .result
                .records
                .iter()
                .find(|r| r.get("grp") == Some(&Value::text("big")))
                .and_then(|r| r.get("total"));
            assert_eq!(
                cov_big,
                Some(&Value::Integer(expected_pos)),
                "{phase}: covering BTREE SUM(2^53+1)"
            );

            let cov_flt = rt
                .execute_query(
                    "SELECT grp, SUM(fval) AS ftotal FROM tbl GROUP BY grp ORDER BY grp LIMIT 10",
                )
                .expect("covering float group by");
            let cov_flt_big = cov_flt
                .result
                .records
                .iter()
                .find(|r| r.get("grp") == Some(&Value::text("big")))
                .and_then(|r| r.get("ftotal"));
            assert_eq!(
                cov_flt_big,
                Some(&Value::Float(4.0)),
                "{phase}: covering BTREE SUM(1.5 + 2.5) must stay Float(4.0)"
            );
        };

        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            rt.execute_query("CREATE DOCUMENT docs")
                .expect("create docs");
            rt.execute_query(&format!(
                "INSERT INTO docs DOCUMENT VALUES ({{\"grp\":\"big\",\"amount\":{big_base}}})"
            ))
            .expect("ins doc big1");
            rt.execute_query("INSERT INTO docs DOCUMENT VALUES ({\"grp\":\"big\",\"amount\":1})")
                .expect("ins doc big2");
            rt.execute_query(&format!(
                "INSERT INTO docs DOCUMENT VALUES ({{\"grp\":\"neg\",\"amount\":-{big_base}}})"
            ))
            .expect("ins doc neg1");
            rt.execute_query("INSERT INTO docs DOCUMENT VALUES ({\"grp\":\"neg\",\"amount\":-1})")
                .expect("ins doc neg2");
            rt.execute_query("INSERT INTO docs DOCUMENT VALUES ({\"grp\":\"flt\",\"amount\":1.5})")
                .expect("ins doc flt1");
            rt.execute_query("INSERT INTO docs DOCUMENT VALUES ({\"grp\":\"flt\",\"amount\":2.5})")
                .expect("ins doc flt2");
            rt.execute_query("INSERT INTO docs DOCUMENT VALUES ({\"grp\":\"mix\",\"amount\":1})")
                .expect("ins doc mix1");
            rt.execute_query("INSERT INTO docs DOCUMENT VALUES ({\"grp\":\"mix\",\"amount\":1.5})")
                .expect("ins doc mix2");
            rt.execute_query("INSERT INTO docs DOCUMENT VALUES ({\"grp\":\"mix\",\"amount\":0.5})")
                .expect("ins doc mix3");
            rt.execute_query(
                "INSERT INTO docs DOCUMENT VALUES ({\"grp\":\"nulls\",\"amount\":null})",
            )
            .expect("ins doc null");

            rt.execute_query(
                "CREATE TABLE tbl (id INT PRIMARY KEY, grp TEXT, amount BIGINT, fval DOUBLE)",
            )
            .expect("create tbl");
            rt.execute_query("CREATE INDEX idx_tbl_grp_amt ON tbl (grp, amount) USING BTREE")
                .expect("idx amt");
            rt.execute_query("CREATE INDEX idx_tbl_grp_fval ON tbl (grp, fval) USING BTREE")
                .expect("idx fval");
            rt.execute_query(&format!(
                "INSERT INTO tbl (id, grp, amount, fval) VALUES \
                 (1, 'big', {big_base}, 1.5), \
                 (2, 'big', 1, 2.5), \
                 (3, 'neg', -{big_base}, 0.5), \
                 (4, 'neg', -1, 1.5), \
                 (5, 'nulls', NULL, NULL)"
            ))
            .expect("insert tbl");

            verify_queries(&rt, "resident");
            rt.checkpoint().expect("checkpoint");
            verify_queries(&rt, "post-checkpoint");
        }

        // Cold reopen from disk
        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            verify_queries(&rt, "cold-reopen");
        }
    }

    #[test]
    fn b90a_spill_codec_round_trip_preserves_exact_int_and_float_sum() {
        let projections = [
            Projection::Function("SUM".into(), vec![Projection::Column("amount".into())]),
            Projection::Function("SUM".into(), vec![Projection::Column("fval".into())]),
            Projection::Function("AVG".into(), vec![Projection::Column("amount".into())]),
        ];
        let plan = CompiledAggPlan::compile(&projections).expect("plan");

        let make_group = |int_vals: &[i64], flt_vals: &[f64]| {
            let mut state = SlottedAggState::new(&plan);
            for (&iv, &fv) in int_vals.iter().zip(flt_vals.iter()) {
                state.count += 1;
                state.accumulate(
                    &NativeAggregateHost,
                    &plan.proj_slots[0],
                    Value::Integer(iv),
                );
                state.accumulate(&NativeAggregateHost, &plan.proj_slots[1], Value::Float(fv));
            }
            AggregateGroup {
                group_values: vec![Value::text("g1")],
                state,
            }
        };

        let g1 = make_group(&[9_007_199_254_740_992, 1], &[1.5, 2.5]);
        let g2 = make_group(&[2], &[0.0]);

        let mut buf = Vec::new();
        g1.encode(&mut buf).expect("encode g1");
        g2.encode(&mut buf).expect("encode g2");

        let mut cursor = std::io::Cursor::new(buf);
        let mut d1 = AggregateGroup::decode(&mut cursor)
            .expect("decode g1")
            .expect("some g1");
        let d2 = AggregateGroup::decode(&mut cursor)
            .expect("decode g2")
            .expect("some g2");
        assert!(AggregateGroup::decode(&mut cursor).expect("eof").is_none());

        // Verify g1 alone after spill decode
        assert_eq!(
            aggregate_projection_result_with_host(
                &NativeAggregateHost,
                &projections[0],
                &d1.state,
                &plan
            )
            .map(|(_, v)| v),
            Some(Value::Integer(9_007_199_254_740_993))
        );
        assert_eq!(
            aggregate_projection_result_with_host(
                &NativeAggregateHost,
                &projections[1],
                &d1.state,
                &plan
            )
            .map(|(_, v)| v),
            Some(Value::Float(4.0))
        );

        // Merge d2 into d1 and confirm exact odd integer 2^53 + 3 and Float(4.0)
        d1.merge(d2);
        assert_eq!(
            aggregate_projection_result_with_host(
                &NativeAggregateHost,
                &projections[0],
                &d1.state,
                &plan
            )
            .map(|(_, v)| v),
            Some(Value::Integer(9_007_199_254_740_995))
        );
        assert_eq!(
            aggregate_projection_result_with_host(
                &NativeAggregateHost,
                &projections[1],
                &d1.state,
                &plan
            )
            .map(|(_, v)| v),
            Some(Value::Float(4.0))
        );
    }
}

#[cfg(test)]
mod b74b_subtree_range_agg_tests {
    use crate::runtime::paged_btree_index::{
        btree_subtree_summary_enabled, subtree_summary_agg_override_lock,
        take_last_subtree_agg_telemetry, ScopedSubtreeSummaryAggOverride,
    };
    use crate::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    use reddb_types::Value;

    fn open_persistent(path: &std::path::Path) -> RedDBRuntime {
        let options = RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("storage profile");
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("open paged runtime")
    }

    fn seed_sales(rt: &RedDBRuntime, table: &str, rows: usize) {
        rt.execute_query(&format!(
            "CREATE TABLE {table} (id INT PRIMARY KEY, bucket INT, amount BIGINT)"
        ))
        .expect("create table");
        rt.execute_query(&format!(
            "CREATE INDEX idx_{table}_bucket_amount ON {table} (bucket, amount) USING BTREE"
        ))
        .expect("create covering index");
        // Unrelated index with same agg_col but different leading column to ensure
        // `range_col` matching never picks the wrong index.
        rt.execute_query(&format!(
            "CREATE INDEX idx_{table}_id_amount ON {table} (id, amount) USING BTREE"
        ))
        .expect("create unrelated index");

        let chunk = 500usize;
        let mut start = 0usize;
        while start < rows {
            let end = (start + chunk).min(rows);
            let mut sql = format!("INSERT INTO {table} (id, bucket, amount) VALUES ");
            for i in start..end {
                if i > start {
                    sql.push(',');
                }
                let bucket = (i % 150) as i64;
                if i % 19 == 0 {
                    sql.push_str(&format!("({}, {bucket}, NULL)", i + 1));
                } else {
                    let amount = (i as i64) * 7 + 3;
                    sql.push_str(&format!("({}, {bucket}, {amount})", i + 1));
                }
            }
            rt.execute_query(&sql).expect("batch insert");
            start = end;
        }
        rt.checkpoint().expect("checkpoint");
    }

    fn snapshot_row_values(rt: &RedDBRuntime, sql: &str) -> (Vec<String>, Vec<Value>) {
        let res = rt.execute_query(sql).expect("query");
        assert_eq!(res.result.records.len(), 1, "scalar aggregate 1 row: {sql}");
        let rec = &res.result.records[0];
        let cols = res.result.columns.clone();
        let vals = cols
            .iter()
            .map(|c| rec.get(c).cloned().unwrap_or(Value::Null))
            .collect();
        (cols, vals)
    }

    fn rdb_file_fingerprint(db_path: &std::path::Path) -> (usize, [u8; 32]) {
        use sha2::{Digest, Sha256};
        let bytes = std::fs::read(db_path).expect("read rdb file");
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        (bytes.len(), digest)
    }

    #[test]
    fn b74b_opt_in_default_off_and_interior_leaf_skip_parity() {
        let _lock = subtree_summary_agg_override_lock();
        if std::env::var_os("REDDB_BTREE_SUBTREE_SUMMARY").is_none() {
            assert!(
                !btree_subtree_summary_enabled(),
                "B-74b subtree summary SQL wiring must remain default-OFF"
            );
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b74b_parity.rdb");

        let queries = [
            "SELECT COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) \
             FROM sales WHERE bucket BETWEEN 15 AND 135",
            "SELECT COUNT(*) AS c_all, SUM(amount) AS total, MIN(amount) AS lo, MAX(amount) AS hi \
             FROM sales WHERE bucket >= 15 AND bucket <= 135",
            "SELECT COUNT(*) FROM sales WHERE bucket BETWEEN 15 AND 135",
            "SELECT COUNT(*), SUM(amount) FROM sales WHERE bucket = 42",
        ];

        // 1. Seed, checkpoint, record default-OFF stock baselines, then close cleanly
        let mut baselines = Vec::with_capacity(queries.len());
        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            seed_sales(&rt, "sales", 3_000);

            let _off = ScopedSubtreeSummaryAggOverride::force(false);
            for sql in queries {
                let _ = take_last_subtree_agg_telemetry();
                baselines.push(snapshot_row_values(&rt, sql));
                assert!(
                    take_last_subtree_agg_telemetry().is_none(),
                    "default-OFF must never engage subtree summary: {sql}"
                );
            }
        }

        // Snapshot `.rdb` bytes after clean close before enabling opt-in in-RAM summary
        let disk_before = rdb_file_fingerprint(&db_path);

        // 2. Cold reopen with opt-in ON: verify interior leaves skipped, exact parity,
        //    small-group fallback for point range (`bucket = 42`), and 0-byte disk diff
        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            let _on = ScopedSubtreeSummaryAggOverride::force(true);
            for (idx, sql) in queries.iter().enumerate() {
                let _ = take_last_subtree_agg_telemetry();
                let got = snapshot_row_values(&rt, sql);
                if idx < 3 {
                    let telem = take_last_subtree_agg_telemetry()
                        .unwrap_or_else(|| panic!("expected subtree summary telemetry for: {sql}"));
                    assert!(telem.used_summary, "summary must be used: {sql}");
                    assert!(
                        telem.leaves_skipped > 0,
                        "wide range must skip interior leaves at default span_capacity=512 (got {telem:?})"
                    );
                } else {
                    // Single bucket (~20 rows <= 2 spans) falls back via SmallGroup cleanly
                    assert!(
                        take_last_subtree_agg_telemetry().is_none(),
                        "narrow <=2-span range should fall back cleanly via SmallGroup: {sql}"
                    );
                }
                assert_eq!(
                    got, baselines[idx],
                    "bit-for-bit parity mismatch for: {sql}"
                );
            }
        }

        let disk_after = rdb_file_fingerprint(&db_path);
        assert_eq!(
            disk_before, disk_after,
            "pure in-RAM subtree summary must write 0 bytes to the .rdb file"
        );
    }

    #[test]
    fn b74b_mutations_deferred_delete_exact_sum_and_cold_reopen() {
        let _lock = subtree_summary_agg_override_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b74b_mut.rdb");
        let sql =
            "SELECT COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) \
                   FROM mut_sales WHERE bucket BETWEEN 15 AND 135";

        let assert_parity = |rt: &RedDBRuntime, label: &str| {
            let expected = {
                let _off = ScopedSubtreeSummaryAggOverride::force(false);
                snapshot_row_values(rt, sql)
            };
            let got = {
                let _on = ScopedSubtreeSummaryAggOverride::force(true);
                let _ = take_last_subtree_agg_telemetry();
                let row = snapshot_row_values(rt, sql);
                let telem = take_last_subtree_agg_telemetry()
                    .unwrap_or_else(|| panic!("{label}: expected summary hit"));
                assert!(telem.used_summary, "{label}: used_summary");
                row
            };
            assert_eq!(got, expected, "{label}: summary vs stock parity");
            got
        };

        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            seed_sales(&rt, "mut_sales", 2_500);

            // Warm summary
            assert_parity(&rt, "initial");

            // Insert 2^53 + 1 exact integer into interior bucket
            rt.execute_query(
                "INSERT INTO mut_sales (id, bucket, amount) VALUES (90001, 60, 9007199254740993)",
            )
            .expect("insert 2^53+1");
            let after_big = assert_parity(&rt, "after-2^53+1-insert");
            assert!(
                matches!(after_big.1[2], Value::Integer(n) if n > 9_007_199_254_740_993),
                "SUM must preserve exact >2^53 integer, got {:?}",
                after_big.1[2]
            );

            // Update value & move bucket out of range
            rt.execute_query("UPDATE mut_sales SET amount = 123456 WHERE id = 200")
                .expect("update amount");
            rt.execute_query("UPDATE mut_sales SET bucket = 5 WHERE id = 201")
                .expect("move bucket out");
            assert_parity(&rt, "after-updates");

            // Delete rows inside range (deferred delete non-resurrection)
            rt.execute_query("DELETE FROM mut_sales WHERE id IN (202, 203, 204, 90001)")
                .expect("delete rows");
            assert_parity(&rt, "after-deletes");

            // Float SUM preservation (`1.5 + 2.5 -> Value::Float(whole)`) via subtree summary
            // across >= 3 leaf spans at default span_capacity=512
            rt.execute_query(
                "CREATE TABLE flt_sales (id INT PRIMARY KEY, bucket INT, amount DOUBLE)",
            )
            .expect("create flt");
            rt.execute_query("CREATE INDEX idx_flt ON flt_sales (bucket, amount) USING BTREE")
                .expect("idx flt");
            for batch in 0..4usize {
                let mut sql = String::from("INSERT INTO flt_sales (id, bucket, amount) VALUES ");
                for j in 0..500usize {
                    let i = batch * 500 + j;
                    if j > 0 {
                        sql.push(',');
                    }
                    let bucket = (i / 20) as i64; // 100 buckets, 20 rows/bucket (10 pairs of 1.5 + 2.5 = 40.0/bucket)
                    let amt = if i % 2 == 0 { "1.5" } else { "2.5" };
                    sql.push_str(&format!("({}, {bucket}, {amt})", i + 1));
                }
                rt.execute_query(&sql).expect("ins flt batch");
            }
            rt.checkpoint().expect("checkpoint flt");
            {
                let _on = ScopedSubtreeSummaryAggOverride::force(true);
                let _ = take_last_subtree_agg_telemetry();
                let (_, vals) = snapshot_row_values(
                    &rt,
                    "SELECT SUM(amount) FROM flt_sales WHERE bucket BETWEEN 10 AND 89",
                );
                let telem = take_last_subtree_agg_telemetry().expect("float summary telemetry");
                assert!(telem.used_summary && telem.leaves_skipped > 0);
                // 80 buckets * 10 pairs * (1.5 + 2.5) = 3200.0 (exact whole float)
                assert_eq!(
                    vals[0],
                    Value::Float(3200.0),
                    "subtree summary SUM(1.5 + 2.5) must stay Value::Float(3200.0)"
                );
            }

            rt.checkpoint().expect("final checkpoint");
        }

        // Cold reopen: adjunct summary MUST NOT be persisted; lazily rebuilds on opt-in query
        let disk_before_reopen = rdb_file_fingerprint(&db_path);
        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            assert!(
                !rt.paged_btree_has_subtree_summary("mut_sales", "idx_mut_sales_bucket_amount"),
                "adjunct summary must not be persisted on reopen"
            );
            assert_parity(&rt, "cold-reopen");
            assert!(
                rt.paged_btree_has_subtree_summary("mut_sales", "idx_mut_sales_bucket_amount"),
                "summary should lazily attach in RAM after opt-in query"
            );
        }
        let disk_after_reopen = rdb_file_fingerprint(&db_path);
        assert_eq!(
            disk_before_reopen, disk_after_reopen,
            "cold reopen + opt-in summary read + clean close must write 0 bytes to the .rdb file"
        );
    }

    #[test]
    fn b74b_fail_closed_gates_active_tx_and_unsupported_predicates() {
        let _lock = subtree_summary_agg_override_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b74b_gates.rdb");
        let rt = open_persistent(&db_path);
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        seed_sales(&rt, "gate_sales", 2_000);

        let base_sql =
            "SELECT COUNT(*), SUM(amount) FROM gate_sales WHERE bucket BETWEEN 15 AND 135";

        let _on = ScopedSubtreeSummaryAggOverride::force(true);

        // Warm summary first
        let _ = take_last_subtree_agg_telemetry();
        let pre_tx = snapshot_row_values(&rt, base_sql);
        assert!(take_last_subtree_agg_telemetry().is_some_and(|t| t.used_summary));

        // 1. Active transaction must fail closed and reflect uncommitted writes
        rt.execute_query("BEGIN").expect("begin");
        rt.execute_query("INSERT INTO gate_sales (id, bucket, amount) VALUES (99001, 50, 1000000)")
            .expect("tx insert");
        let _ = take_last_subtree_agg_telemetry();
        let in_tx = snapshot_row_values(&rt, base_sql);
        assert!(
            take_last_subtree_agg_telemetry().is_none(),
            "active transaction must fail closed to stock scan"
        );
        assert_ne!(
            in_tx.1, pre_tx.1,
            "in-tx query must observe uncommitted insert"
        );
        rt.execute_query("ROLLBACK").expect("rollback");

        // After rollback, summary answers again with exact pre-tx answer
        let _ = take_last_subtree_agg_telemetry();
        let post_rb = snapshot_row_values(&rt, base_sql);
        assert_eq!(post_rb, pre_tx);
        assert!(take_last_subtree_agg_telemetry().is_some_and(|t| t.used_summary));

        // 2. Unsupported predicates must fail closed cleanly with exact stock parity
        let fallback_queries = [
            "SELECT COUNT(*), SUM(amount) FROM gate_sales WHERE bucket > 15 AND bucket < 135",
            "SELECT COUNT(*), SUM(amount) FROM gate_sales WHERE bucket BETWEEN 135 AND 15",
            "SELECT COUNT(*), SUM(amount) FROM gate_sales WHERE bucket BETWEEN 15 AND 135 AND id > 10",
            "SELECT COUNT(*), SUM(amount) FROM gate_sales WHERE bucket BETWEEN 15 AND 135 LIMIT 0",
        ];
        for sql in fallback_queries {
            let _ = take_last_subtree_agg_telemetry();
            let got_on = rt.execute_query(sql).expect("fallback on");
            assert!(
                take_last_subtree_agg_telemetry().is_none(),
                "unsupported shape must fail closed: {sql}"
            );
            let got_off = {
                let _off = ScopedSubtreeSummaryAggOverride::force(false);
                rt.execute_query(sql).expect("fallback off")
            };
            assert_eq!(
                got_on.result.records.len(),
                got_off.result.records.len(),
                "row count parity: {sql}"
            );
            if let (Some(a), Some(b)) = (
                got_on.result.records.first(),
                got_off.result.records.first(),
            ) {
                for col in &got_off.result.columns {
                    assert_eq!(a.get(col), b.get(col), "col {col} parity: {sql}");
                }
            }
        }
    }

    #[test]
    fn b100_table_scan_columnar_serial_and_parallel_sum_exact_and_nonzero() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b100_table_scan.rdb");
        let opts = crate::RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        let mut expected_serial: i128 = 0;
        let mut expected_all_id: i128 = 0;
        let mut expected_all_amt: i128 = 0;
        let mut expected_filtered_amt: i128 = 0;
        let mut expected_filtered_cnt: i64 = 0;

        {
            let rt = RedDBRuntime::with_options(opts.clone()).expect("open runtime");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");

            // 1. Serial columnar table_scan path (exact 4,096 rows = 1 batch, column.exact = true).
            rt.execute_query("CREATE TABLE b100_serial (id INTEGER PRIMARY KEY, amount BIGINT)")
                .expect("create serial");
            for chunk_start in (1..=4_096i64).step_by(512) {
                let mut vals = Vec::with_capacity(512);
                for i in chunk_start..(chunk_start + 512).min(4_097) {
                    let v = i * 1_000_000 + (i % 97);
                    expected_serial += i128::from(v);
                    vals.push(format!("({i}, {v})"));
                }
                rt.execute_query(&format!(
                    "INSERT INTO b100_serial (id, amount) VALUES {}",
                    vals.join(",")
                ))
                .expect("insert serial");
            }
            rt.checkpoint().expect("checkpoint serial");

            let (res_serial, stats_serial) = super::super::table_scan::observe(|| {
                rt.execute_query("SELECT COUNT(*) AS c, SUM(amount) AS s FROM b100_serial")
                    .expect("query serial")
            });
            assert_eq!(
                stats_serial.plan, "columnar",
                "expected columnar serial table_scan plan, reason={}",
                stats_serial.reason
            );
            assert_eq!(res_serial.result.records.len(), 1);
            assert_eq!(
                res_serial.result.records[0].get("c"),
                Some(&Value::Integer(4_096))
            );
            assert_eq!(
                res_serial.result.records[0].get("s"),
                Some(&Value::Integer(expected_serial as i64))
            );

            // 2. Parallel morsel columnar table_scan path (12,000 rows = 3 batches)
            //    verifying COUNT(*), SUM(id), SUM(amount) post-checkpoint and after cold reopen.
            rt.execute_query(
                "CREATE TABLE b100_parallel (id INTEGER PRIMARY KEY, tenant_id INTEGER, amount BIGINT)",
            )
            .expect("create parallel");
            for chunk_start in (1..=12_000i64).step_by(500) {
                let mut batch = Vec::with_capacity(500);
                for id in chunk_start..(chunk_start + 500).min(12_001) {
                    let tenant = (id % 10) + 1;
                    let amount = id * 100 + tenant;
                    expected_all_id += i128::from(id);
                    expected_all_amt += i128::from(amount);
                    if (3..=6).contains(&tenant) {
                        expected_filtered_amt += i128::from(amount);
                        expected_filtered_cnt += 1;
                    }
                    batch.push(format!("({id}, {tenant}, {amount})"));
                }
                rt.execute_query(&format!(
                    "INSERT INTO b100_parallel (id, tenant_id, amount) VALUES {}",
                    batch.join(",")
                ))
                .expect("insert parallel batch");
            }
            rt.checkpoint().expect("checkpoint parallel");

            let (res_par, stats_par) = super::super::table_scan::observe(|| {
                rt.execute_query(
                    "SELECT COUNT(*) AS c, SUM(id) AS sid, SUM(amount) AS s FROM b100_parallel",
                )
                .expect("query parallel")
            });
            assert_eq!(
                stats_par.plan, "columnar",
                "expected columnar parallel table_scan plan, reason={}",
                stats_par.reason
            );
            assert_eq!(
                res_par.result.records[0].get("c"),
                Some(&Value::Integer(12_000))
            );
            assert_eq!(
                res_par.result.records[0].get("sid"),
                Some(&Value::Integer(expected_all_id as i64))
            );
            assert_eq!(
                res_par.result.records[0].get("s"),
                Some(&Value::Integer(expected_all_amt as i64))
            );

            let (res_filt, stats_filt) = super::super::table_scan::observe(|| {
                rt.execute_query(
                    "SELECT COUNT(*) AS c, SUM(amount) AS s FROM b100_parallel WHERE tenant_id BETWEEN 3 AND 6",
                )
                .expect("query parallel filtered")
            });
            assert_eq!(stats_filt.plan, "columnar");
            assert_eq!(
                res_filt.result.records[0].get("c"),
                Some(&Value::Integer(expected_filtered_cnt))
            );
            assert_eq!(
                res_filt.result.records[0].get("s"),
                Some(&Value::Integer(expected_filtered_amt as i64))
            );
        }

        // Cold reopen verification of both serial and parallel columnar table_scan sums.
        {
            let rt = RedDBRuntime::with_options(opts).expect("reopen runtime");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");

            let (res_serial, stats_serial) = super::super::table_scan::observe(|| {
                rt.execute_query("SELECT COUNT(*) AS c, SUM(amount) AS s FROM b100_serial")
                    .expect("reopen query serial")
            });
            assert_eq!(stats_serial.plan, "columnar");
            assert_eq!(
                res_serial.result.records[0].get("c"),
                Some(&Value::Integer(4_096))
            );
            assert_eq!(
                res_serial.result.records[0].get("s"),
                Some(&Value::Integer(expected_serial as i64))
            );

            let (res_par, stats_par) = super::super::table_scan::observe(|| {
                rt.execute_query(
                    "SELECT COUNT(*) AS c, SUM(id) AS sid, SUM(amount) AS s FROM b100_parallel",
                )
                .expect("reopen query parallel")
            });
            assert_eq!(stats_par.plan, "columnar");
            assert_eq!(
                res_par.result.records[0].get("c"),
                Some(&Value::Integer(12_000))
            );
            assert_eq!(
                res_par.result.records[0].get("sid"),
                Some(&Value::Integer(expected_all_id as i64))
            );
            assert_eq!(
                res_par.result.records[0].get("s"),
                Some(&Value::Integer(expected_all_amt as i64))
            );
        }
    }

    #[test]
    fn b100_timeseries_columnar_range_state_sum_nonzero_and_float_parity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b100_ts_col_range.rdb");
        let opts = crate::RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let rt = RedDBRuntime::with_options(opts).expect("open runtime");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        rt.execute_query("CREATE HYPERTABLE b100_ts TIME_COLUMN ts CHUNK_INTERVAL '1s'")
            .expect("create hypertable");

        const CHUNK_NS: u64 = 1_000_000_000;
        const PERIOD_NS: u64 = 1_000_000;
        const BASE_NS: u64 = 1_700_000_000 * CHUNK_NS;

        let mut points: Vec<(u64, f64)> = Vec::new();
        for chunk_idx in 0..2u64 {
            let chunk_base = BASE_NS + chunk_idx * CHUNK_NS + 10 * PERIOD_NS;
            for i in 0..100u64 {
                let ts = chunk_base + i * PERIOD_NS;
                let val = ((i % 4) + 1) as f64 * 0.5;
                points.push((ts, val));
            }
        }
        for batch in points.chunks(50) {
            let tuples = batch
                .iter()
                .map(|(ts, val)| format!("({ts}, {val})"))
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!("INSERT INTO b100_ts (ts, value) VALUES {tuples}"))
                .expect("insert points");
        }
        let sealed = rt.seal_hypertable_chunks("b100_ts").expect("seal");
        assert_eq!(sealed, 2);
        assert!(
            rt.db().hypertables().sql_projection("b100_ts").is_some(),
            "expected active SqlProjection"
        );

        let expected_sum: f64 = points.iter().map(|&(_, v)| v).sum();
        let lo = points.first().unwrap().0;
        let hi = points.last().unwrap().0;

        let res = rt
            .execute_query(&format!(
                "SELECT COUNT(*) AS c, SUM(value) AS s FROM b100_ts WHERE ts >= {lo} AND ts <= {hi}"
            ))
            .expect("columnar range sum");
        assert_eq!(res.result.records.len(), 1);
        assert_eq!(res.result.records[0].get("c"), Some(&Value::Integer(200)));
        match res.result.records[0].get("s") {
            Some(Value::Float(got)) => {
                assert!(
                    (*got - expected_sum).abs() < 1e-9,
                    "expected float sum {expected_sum}, got {got}"
                );
            }
            other => panic!("expected Value::Float({expected_sum}), got {other:?}"),
        }

        // Empty range inside sealed bounds must return NULL for SUM(value), not 0.
        let gap_lo = BASE_NS + 500 * PERIOD_NS;
        let gap_hi = BASE_NS + 600 * PERIOD_NS;
        let empty = rt
            .execute_query(&format!(
                "SELECT COUNT(*) AS c, SUM(value) AS s FROM b100_ts WHERE ts >= {gap_lo} AND ts <= {gap_hi}"
            ))
            .expect("empty range");
        assert_eq!(empty.result.records[0].get("c"), Some(&Value::Integer(0)));
        assert_eq!(empty.result.records[0].get("s"), Some(&Value::Null));
    }

    #[test]
    fn b100_adaptive_moving_window_sum_nonzero_integer_and_float_parity() {
        const BASE: u64 = 1_797_721_200_000_000_000;
        const MIN: u64 = 60_000_000_000;
        const STEP: u64 = 15_000_000_000;

        let rt = RedDBRuntime::in_memory().expect("in_memory");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.mode = 'opt_in'")
            .expect("opt_in");
        rt.execute_query("SET CONFIG runtime.timeseries.adaptive_regions.slots = 4")
            .expect("slots");
        rt.execute_query("SELECT TS_ADAPTIVE_RESET()")
            .expect("reset");

        rt.execute_query("CREATE TABLE b100_mut_int (series INT, ts BIGINT, val BIGINT)")
            .expect("create int table");
        rt.execute_query("CREATE TIMESERIES b100_ts_flt")
            .expect("create float timeseries");

        let mut int_tuples = Vec::new();
        let mut flt_tuples = Vec::new();
        let mut all_int = Vec::new();
        let mut all_flt = Vec::new();
        for i in 0..360u64 {
            let ts = BASE + i * 1_000_000_000;
            let iv = (i as i64) + 1;
            let fv = ((i % 10) + 1) as f64;
            int_tuples.push(format!("(1, {ts}, {iv})"));
            flt_tuples.push(format!("({ts}, 's1', {fv})"));
            all_int.push((ts, iv));
            all_flt.push((ts, fv));
        }
        rt.execute_query(&format!(
            "INSERT INTO b100_mut_int (series, ts, val) VALUES {}",
            int_tuples.join(",")
        ))
        .expect("seed int");
        rt.execute_query(&format!(
            "INSERT INTO b100_ts_flt (timestamp, metric, value) VALUES {}",
            flt_tuples.join(",")
        ))
        .expect("seed float");

        // Advance moving window 5 steps so both integer table and native float TimeSeries
        // pass the 3-of-8 admission gate and serve directly via `adaptive_moving_window_state`.
        for step in 0..5u64 {
            let lo = BASE + step * STEP;
            let hi = lo + 3 * MIN;
            let exp_int_n = all_int
                .iter()
                .filter(|&&(ts, _)| ts >= lo && ts < hi)
                .count() as i64;
            let exp_int_sum: i64 = all_int
                .iter()
                .filter(|&&(ts, _)| ts >= lo && ts < hi)
                .map(|&(_, v)| v)
                .sum();
            let got_int = rt
                .execute_query(&format!(
                    "SELECT COUNT(val) AS n, SUM(val) AS total, AVG(val) AS avg_v FROM b100_mut_int WHERE series = 1 AND ts >= {lo} AND ts < {hi}"
                ))
                .expect("int window");
            assert_eq!(
                got_int.result.records[0].get("n"),
                Some(&Value::Integer(exp_int_n)),
                "int count mismatch at step {step}"
            );
            assert_eq!(
                got_int.result.records[0].get("total"),
                Some(&Value::Integer(exp_int_sum)),
                "int sum mismatch at step {step}"
            );
            let exp_int_avg = exp_int_sum as f64 / exp_int_n as f64;
            match got_int.result.records[0].get("avg_v") {
                Some(Value::Float(got)) => {
                    assert!(
                        (*got - exp_int_avg).abs() < 1e-9,
                        "int avg mismatch at step {step}: got {got}, expected {exp_int_avg}"
                    );
                }
                other => panic!("expected Float avg at step {step}, got {other:?}"),
            }

            let exp_flt_n = all_flt
                .iter()
                .filter(|&&(ts, _)| ts >= lo && ts < hi)
                .count() as i64;
            let exp_flt_sum: f64 = all_flt
                .iter()
                .filter(|&&(ts, _)| ts >= lo && ts < hi)
                .map(|&(_, v)| v)
                .sum();
            let got_flt = rt
                .execute_query(&format!(
                    "SELECT COUNT(value) AS n, SUM(value) AS total FROM b100_ts_flt WHERE metric = 's1' AND timestamp >= {lo} AND timestamp < {hi}"
                ))
                .expect("float window");
            assert_eq!(
                got_flt.result.records[0].get("n"),
                Some(&Value::Integer(exp_flt_n)),
                "float count mismatch at step {step}"
            );
            assert_eq!(
                got_flt.result.records[0].get("total"),
                Some(&Value::Float(exp_flt_sum)),
                "float sum mismatch at step {step}"
            );
        }

        let stats_res = rt
            .execute_query("SELECT TS_ADAPTIVE_STATS() AS j")
            .expect("adaptive stats");
        let stats_json: serde_json::Value = match stats_res.result.records[0].get("j") {
            Some(Value::Text(s)) => serde_json::from_str(s).expect("parse stats json"),
            other => panic!("expected JSON text stats, got {other:?}"),
        };
        assert_eq!(
            stats_json["admissions"].as_u64(),
            Some(2),
            "expected both int table and float timeseries admitted, got {stats_json}"
        );
        assert!(
            stats_json["hits"].as_u64().unwrap_or(0) >= 6,
            "expected adaptive_moving_window_state hits >= 6, got {stats_json}"
        );
    }

    fn snapshot_all_rows(rt: &RedDBRuntime, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
        let res = rt.execute_query(sql).expect(sql);
        let cols: Vec<String> = res
            .result
            .columns
            .iter()
            .map(|c| c.to_ascii_lowercase())
            .collect();
        let rows: Vec<Vec<Value>> = res
            .result
            .records
            .iter()
            .map(|rec| {
                res.result
                    .columns
                    .iter()
                    .map(|c| rec.get(c).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect();
        (cols, rows)
    }

    #[test]
    fn b74c_prefix_range_and_grouped_subtree_agg_parity_and_observability() {
        let _lock = subtree_summary_agg_override_lock();
        if std::env::var_os("REDDB_BTREE_SUBTREE_SUMMARY").is_none() {
            assert!(
                !btree_subtree_summary_enabled(),
                "B-74c subtree summary SQL wiring must remain default-OFF"
            );
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b74c_grouped.rdb");

        // Build a mixed-size grouped dataset over an existing covering `(k, v)` BTREE:
        // - k = 10: 2,400 rows (spans ~5 leaves at span_capacity=512 -> skips interior leaves!)
        // - k = 20: 15 rows (small group <= 2 leaves -> clean SmallGroup bypass!)
        // - k = 30: 2,400 rows (spans ~5 leaves, includes NULL `v` rows!)
        // - k = 40: 2,200 rows (spans ~5 leaves!)
        // - k = NULL: 20 rows (tests NULLS FIRST / NULLS LAST parity!)
        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            rt.execute_query("CREATE TABLE grp_sales (id INTEGER, gk INTEGER, v INTEGER)")
                .expect("create table");
            rt.execute_query("CREATE INDEX idx_grp_kv ON grp_sales (gk, v) USING BTREE")
                .expect("create covering btree");

            let mut id = 1i64;
            let insert_group = |rt: &RedDBRuntime, k_sql: &str, count: i64, id_ref: &mut i64| {
                let mut batch = Vec::with_capacity(200);
                for j in 0..count {
                    let v_sql = if j % 23 == 0 {
                        "NULL".to_string()
                    } else {
                        ((j * 17) % 1000).to_string()
                    };
                    batch.push(format!("({}, {k_sql}, {v_sql})", *id_ref));
                    *id_ref += 1;
                    if batch.len() == 200 {
                        rt.execute_query(&format!(
                            "INSERT INTO grp_sales (id, gk, v) VALUES {}",
                            batch.join(",")
                        ))
                        .expect("batch insert");
                        batch.clear();
                    }
                }
                if !batch.is_empty() {
                    rt.execute_query(&format!(
                        "INSERT INTO grp_sales (id, gk, v) VALUES {}",
                        batch.join(",")
                    ))
                    .expect("final batch insert");
                }
            };

            insert_group(&rt, "10", 2_400, &mut id);
            insert_group(&rt, "20", 15, &mut id);
            insert_group(&rt, "30", 2_400, &mut id);
            insert_group(&rt, "40", 2_200, &mut id);
            insert_group(&rt, "NULL", 20, &mut id);
            rt.checkpoint().expect("checkpoint");
        }

        let disk_before = rdb_file_fingerprint(&db_path);

        let queries = [
            // 0. Large-group prefix-range (`WHERE gk = 10 AND v BETWEEN 50 AND 950`)
            (
                "SELECT COUNT(*), COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v) \
                 FROM grp_sales WHERE gk = 10 AND v BETWEEN 50 AND 950",
                true,
                false,
            ),
            // 1. Reversed predicate order (`WHERE v >= 50 AND v <= 950 AND gk = 30`)
            (
                "SELECT COUNT(*), SUM(v), MIN(v), MAX(v) \
                 FROM grp_sales WHERE v >= 50 AND v <= 950 AND gk = 30",
                true,
                false,
            ),
            // 2. Small-group prefix-range (`gk = 20` has only 15 rows -> SmallGroup fallback!)
            (
                "SELECT COUNT(*), SUM(v), MIN(v), MAX(v) \
                 FROM grp_sales WHERE gk = 20 AND v BETWEEN 0 AND 1000",
                false,
                false,
            ),
            // 3. Multi-group `GROUP BY gk ORDER BY gk ASC` (mixed large + small + NULL groups)
            (
                "SELECT gk, COUNT(*), COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v) \
                 FROM grp_sales GROUP BY gk ORDER BY gk ASC",
                true,
                true,
            ),
            // 4. Multi-group with `WHERE v BETWEEN 100 AND 900` + `ORDER BY gk ASC LIMIT 2 OFFSET 1`
            (
                "SELECT gk AS grp, COUNT(*), SUM(v), MIN(v), MAX(v) \
                 FROM grp_sales WHERE v BETWEEN 100 AND 900 GROUP BY gk ORDER BY grp ASC LIMIT 2 OFFSET 1",
                true,
                true,
            ),
            // 5. Multi-group `ORDER BY gk DESC LIMIT 3 OFFSET 1`
            (
                "SELECT gk, COUNT(*), SUM(v), AVG(v) \
                 FROM grp_sales GROUP BY gk ORDER BY gk DESC LIMIT 3 OFFSET 1",
                true,
                true,
            ),
            // 6. Multi-group `ORDER BY gk ASC NULLS FIRST LIMIT 2`
            (
                "SELECT gk, COUNT(*), SUM(v) \
                 FROM grp_sales GROUP BY gk ORDER BY gk ASC NULLS FIRST LIMIT 2",
                true,
                true,
            ),
        ];

        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");

            // Default-OFF baselines: zero summary engagement.
            let mut baselines = Vec::with_capacity(queries.len());
            let stats_before_off = rt.paged_btree_subtree_summary_stats();
            {
                let _off = ScopedSubtreeSummaryAggOverride::force(false);
                for (sql, _, _) in queries {
                    let _ = take_last_subtree_agg_telemetry();
                    baselines.push(snapshot_all_rows(&rt, sql));
                    assert!(
                        take_last_subtree_agg_telemetry().is_none(),
                        "default-OFF must never engage subtree summary: {sql}"
                    );
                }
            }
            assert_eq!(
                rt.paged_btree_subtree_summary_stats(),
                stats_before_off,
                "default-OFF must not mutate subtree summary counters"
            );
            assert!(
                !rt.paged_btree_has_subtree_summary("grp_sales", "idx_grp_kv"),
                "default-OFF must not attach in-RAM subtree summary"
            );

            // Opt-in ON: verify exact parity, interior leaf skips, SmallGroup bypass, and counters.
            let stats_before_on = rt.paged_btree_subtree_summary_stats();
            {
                let _on = ScopedSubtreeSummaryAggOverride::force(true);
                for (idx, (sql, expect_summary, _is_grouped)) in queries.iter().enumerate() {
                    let _ = take_last_subtree_agg_telemetry();
                    let got = snapshot_all_rows(&rt, sql);
                    assert_eq!(
                        got, baselines[idx],
                        "bit-for-bit parity mismatch for: {sql}"
                    );
                    let telem = take_last_subtree_agg_telemetry();
                    if *expect_summary {
                        let t = telem.unwrap_or_else(|| {
                            panic!("expected subtree summary telemetry for: {sql}")
                        });
                        assert!(t.used_summary, "summary must be used for: {sql}");
                        assert!(
                            t.leaves_skipped > 0,
                            "large group must skip interior leaves: {t:?} ({sql})"
                        );
                    } else {
                        assert!(
                            telem.is_none(),
                            "small <=2-leaf group must fall back via SmallGroup: {sql}"
                        );
                    }
                }
            }

            let stats_after_on = rt.paged_btree_subtree_summary_stats();
            assert!(
                stats_after_on.hits - stats_before_on.hits >= 6,
                "expected >= 6 hits, got delta={}",
                stats_after_on.hits - stats_before_on.hits
            );
            assert!(
                stats_after_on.prefix_range_hits - stats_before_on.prefix_range_hits >= 2,
                "expected >= 2 prefix_range_hits, got delta={}",
                stats_after_on.prefix_range_hits - stats_before_on.prefix_range_hits
            );
            assert!(
                stats_after_on.grouped_hits - stats_before_on.grouped_hits >= 4,
                "expected >= 4 grouped_hits, got delta={}",
                stats_after_on.grouped_hits - stats_before_on.grouped_hits
            );
            assert!(
                stats_after_on.interior_leaves_skipped - stats_before_on.interior_leaves_skipped
                    >= 15,
                "expected >= 15 interior leaves skipped, got delta={}",
                stats_after_on.interior_leaves_skipped - stats_before_on.interior_leaves_skipped
            );
            assert!(
                stats_after_on.fallback_small_group - stats_before_on.fallback_small_group >= 1,
                "small-group query must increment fallback_small_group counter"
            );
            let reasons = stats_after_on.fallbacks_by_reason();
            assert_eq!(reasons.len(), 8);
            assert_eq!(reasons[0].0, "small_group");
        }

        // Strict 0-byte `.rdb` disk diff after clean close.
        let disk_after = rdb_file_fingerprint(&db_path);
        assert_eq!(
            disk_before, disk_after,
            "pure in-RAM grouped subtree summary must write 0 bytes to the .rdb file"
        );
    }

    #[test]
    fn b74c_grouped_exact_i128_and_float_parity_live_mutations_and_safety_gates() {
        let _lock = subtree_summary_agg_override_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b74c_exact_mut.rdb");

        // 1. Exact > 2^53 i128 integer sums + Float(4.0) preservation + live mutations.
        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            rt.execute_query("CREATE TABLE big_int (id INTEGER, gk INTEGER, v INTEGER)")
                .expect("create big_int");
            rt.execute_query("CREATE INDEX idx_big_kv ON big_int (gk, v) USING BTREE")
                .expect("create idx_big_kv");
            rt.execute_query("CREATE TABLE flt_tbl (id INTEGER, gk INTEGER, v FLOAT)")
                .expect("create flt_tbl");
            rt.execute_query("CREATE INDEX idx_flt_kv ON flt_tbl (gk, v) USING BTREE")
                .expect("create idx_flt_kv");

            // Seed > 2^53 exact integers in group gk=1 (2,201 distinct (gk, v) keys -> >= 5 leaf spans)
            // Row 1 carries 2^53 + 1 = 9_007_199_254_740_993 (odd, > 2^53 — f64 would corrupt it!),
            // rows 2..=2201 carry 1..=2200 (sum = 2_421_100).
            rt.execute_query("INSERT INTO big_int (id, gk, v) VALUES (1, 1, 9007199254740993)")
                .expect("insert 2^53+1");
            let mut id = 2i64;
            let mut seq = 1i64;
            for _ in 0..11 {
                let vals: Vec<String> = (0..200)
                    .map(|_| {
                        let s = format!("({id}, 1, {seq})");
                        id += 1;
                        seq += 1;
                        s
                    })
                    .collect();
                rt.execute_query(&format!(
                    "INSERT INTO big_int (id, gk, v) VALUES {}",
                    vals.join(",")
                ))
                .expect("insert distinct gk=1");
            }
            // Group gk=2: 2,200 distinct keys -> >= 5 leaf spans
            let mut seq2 = 1i64;
            for _ in 0..11 {
                let vals: Vec<String> = (0..200)
                    .map(|_| {
                        let s = format!("({id}, 2, {seq2})");
                        id += 1;
                        seq2 += 1;
                        s
                    })
                    .collect();
                rt.execute_query(&format!(
                    "INSERT INTO big_int (id, gk, v) VALUES {}",
                    vals.join(",")
                ))
                .expect("insert gk=2");
            }

            // Seed Float table: 2,200 rows in gk=1 with exact dyadic rationals
            // (pair + 0.5) and (pair + 1.5) for pair in 0..1100 (> 1,100 distinct keys -> >= 5 spans)
            // -> exact whole-number SUM = Float(1_211_100.0).
            let mut fid = 1i64;
            let mut idx_flt = 0i64;
            for _ in 0..11 {
                let vals: Vec<String> = (0..200)
                    .map(|_| {
                        let pair = idx_flt / 2;
                        let v = if idx_flt % 2 == 0 {
                            format!("{pair}.5")
                        } else {
                            format!("{}.5", pair + 1)
                        };
                        let s = format!("({fid}, 1, {v})");
                        fid += 1;
                        idx_flt += 1;
                        s
                    })
                    .collect();
                rt.execute_query(&format!(
                    "INSERT INTO flt_tbl (id, gk, v) VALUES {}",
                    vals.join(",")
                ))
                .expect("insert floats");
            }
            rt.checkpoint().expect("checkpoint");

            let big_sql =
                "SELECT gk, COUNT(*), SUM(v), MIN(v), MAX(v) FROM big_int GROUP BY gk ORDER BY gk ASC";
            let flt_sql =
                "SELECT gk, COUNT(*), SUM(v), MIN(v), MAX(v) FROM flt_tbl GROUP BY gk ORDER BY gk ASC";

            let check_parity = |rt: &RedDBRuntime, sql: &str, label: &str| {
                let expected = {
                    let _off = ScopedSubtreeSummaryAggOverride::force(false);
                    snapshot_all_rows(rt, sql)
                };
                let got = {
                    let _on = ScopedSubtreeSummaryAggOverride::force(true);
                    let _ = take_last_subtree_agg_telemetry();
                    let rows = snapshot_all_rows(rt, sql);
                    let telem = take_last_subtree_agg_telemetry()
                        .unwrap_or_else(|| panic!("expected summary telemetry at {label}"));
                    assert!(
                        telem.used_summary && telem.leaves_skipped > 0,
                        "expected interior leaf skips at {label}: {telem:?}"
                    );
                    rows
                };
                assert_eq!(got, expected, "parity mismatch at {label}");
                got
            };

            let seq_sum: i64 = 2_200 * 2_201 / 2;
            let big_rows = check_parity(&rt, big_sql, "initial big_int");
            assert_eq!(
                big_rows.1[0][2],
                Value::Integer(9_007_199_254_740_993 + seq_sum),
                "exact >2^53 odd i128 integer sum must not lose precision via f64"
            );
            let flt_rows = check_parity(&rt, flt_sql, "initial flt_tbl");
            assert_eq!(
                flt_rows.1[0][2],
                Value::Float(1_211_100.0),
                "float sum must remain Value::Float(1_211_100.0), never Integer"
            );

            // Live overlay INSERT, UPDATE, and extreme-value DELETE (including float delete!)
            rt.execute_query("INSERT INTO big_int (id, gk, v) VALUES (99001, 1, 1)")
                .expect("live insert +1");
            rt.execute_query("DELETE FROM big_int WHERE id = 1")
                .expect("delete MAX extreme 2^53+1");
            rt.execute_query("UPDATE big_int SET v = 9007199254740995 WHERE id = 2")
                .expect("update id=2 (was 1) to 2^53+3");
            rt.execute_query("DELETE FROM flt_tbl WHERE id = 1")
                .expect("delete float row 0.5 (triggers targeted leaf sum repair)");
            rt.execute_query("INSERT INTO flt_tbl (id, gk, v) VALUES (99001, 1, 2.5)")
                .expect("insert float row 2.5");

            let big_after = check_parity(&rt, big_sql, "post-mutation big_int");
            assert_eq!(
                big_after.1[0][2],
                Value::Integer(9_007_199_254_740_995 + seq_sum),
                "exact >2^53 odd sum after live INSERT+DELETE+UPDATE"
            );
            let flt_after = check_parity(&rt, flt_sql, "post-mutation flt_tbl");
            assert_eq!(flt_after.1[0][2], Value::Float(1_211_102.0));

            // Active transaction must fail closed & increment `fallback_active_transaction`.
            let before_tx_stats = rt.paged_btree_subtree_summary_stats();
            rt.execute_query("BEGIN").expect("begin");
            rt.execute_query("INSERT INTO big_int (id, gk, v) VALUES (99999, 1, 500)")
                .expect("tx insert");
            {
                let _on = ScopedSubtreeSummaryAggOverride::force(true);
                let _ = take_last_subtree_agg_telemetry();
                let in_tx = snapshot_all_rows(&rt, big_sql);
                assert!(
                    take_last_subtree_agg_telemetry().is_none(),
                    "active transaction must fail closed"
                );
                assert_eq!(
                    in_tx.1[0][2],
                    Value::Integer(9_007_199_254_740_995 + seq_sum + 500),
                    "in-tx grouped query must observe uncommitted write"
                );
            }
            let after_tx_stats = rt.paged_btree_subtree_summary_stats();
            assert!(
                after_tx_stats.fallback_active_transaction
                    > before_tx_stats.fallback_active_transaction,
                "active tx must increment fallback_active_transaction counter"
            );
            rt.execute_query("ROLLBACK").expect("rollback");
            check_parity(&rt, big_sql, "post-rollback big_int");

            // Timed visibility (TTL) table must fail closed cleanly.
            rt.execute_query(
                "CREATE TABLE ttl_grp (id INTEGER, gk INTEGER, v INTEGER) WITH TTL 3600 s",
            )
            .expect("create ttl_grp");
            rt.execute_query("CREATE INDEX idx_ttl_kv ON ttl_grp (gk, v) USING BTREE")
                .expect("create idx_ttl_kv");
            rt.execute_query("INSERT INTO ttl_grp (id, gk, v) VALUES (1, 1, 10), (2, 1, 20)")
                .expect("insert ttl rows");
            rt.flush().expect("flush ttl");
            {
                let _on = ScopedSubtreeSummaryAggOverride::force(true);
                let _ = take_last_subtree_agg_telemetry();
                let res = snapshot_all_rows(
                    &rt,
                    "SELECT gk, COUNT(*), SUM(v) FROM ttl_grp GROUP BY gk ORDER BY gk ASC",
                );
                assert!(
                    take_last_subtree_agg_telemetry().is_none(),
                    "TTL table must fail closed to stock scan"
                );
                assert_eq!(res.1[0][2], Value::Integer(30));
            }
            rt.checkpoint().expect("checkpoint after live mutations");
        }

        // Cold reopen parity after live mutations + checkpoint.
        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            for sql in [
                "SELECT gk, COUNT(*), SUM(v), MIN(v), MAX(v) FROM big_int GROUP BY gk ORDER BY gk ASC",
                "SELECT gk, COUNT(*), SUM(v), MIN(v), MAX(v) FROM flt_tbl GROUP BY gk ORDER BY gk ASC",
            ] {
                let expected = {
                    let _off = ScopedSubtreeSummaryAggOverride::force(false);
                    snapshot_all_rows(&rt, sql)
                };
                let got = {
                    let _on = ScopedSubtreeSummaryAggOverride::force(true);
                    let _ = take_last_subtree_agg_telemetry();
                    let rows = snapshot_all_rows(&rt, sql);
                    assert!(
                        take_last_subtree_agg_telemetry()
                            .is_some_and(|t| t.used_summary && t.leaves_skipped > 0),
                        "expected summary hit after cold reopen: {sql}"
                    );
                    rows
                };
                assert_eq!(got, expected, "cold reopen parity mismatch: {sql}");
            }
        }
    }
}

#[cfg(test)]
mod b111_single_seg_group_by_tests {
    use super::{
        parse_disable_single_seg_direct_group_by_flag, reset_single_seg_group_by_route_counters,
        single_seg_direct_group_by_enabled, single_seg_group_by_route_counters,
        ScopedSingleSegDirectGroupByOverride, SINGLE_SEG_DIRECT_GROUP_BY_DISABLE_ENV,
    };
    use crate::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    use reddb_types::Value;

    fn mk_runtime() -> RedDBRuntime {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("memory runtime");
        runtime.hardware_governor().stay_balanced_for_test();
        runtime
    }

    fn open_persistent(path: &std::path::Path) -> RedDBRuntime {
        let options = RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("storage profile");
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("open paged runtime")
    }

    fn snapshot_all_rows(rt: &RedDBRuntime, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
        let res = rt.execute_query(sql).expect(sql);
        let cols: Vec<String> = res
            .result
            .columns
            .iter()
            .map(|c| c.to_ascii_lowercase())
            .collect();
        let rows: Vec<Vec<Value>> = res
            .result
            .records
            .iter()
            .map(|rec| {
                res.result
                    .columns
                    .iter()
                    .map(|c| rec.get(c).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect();
        (cols, rows)
    }

    #[test]
    fn b111_kill_switch_env_parser_defaults_enabled_and_honors_disable_values() {
        assert!(!parse_disable_single_seg_direct_group_by_flag(None));
        assert!(!parse_disable_single_seg_direct_group_by_flag(Some("")));
        assert!(!parse_disable_single_seg_direct_group_by_flag(Some("0")));
        assert!(!parse_disable_single_seg_direct_group_by_flag(Some(
            "false"
        )));
        assert!(!parse_disable_single_seg_direct_group_by_flag(Some("off")));
        assert!(parse_disable_single_seg_direct_group_by_flag(Some("1")));
        assert!(parse_disable_single_seg_direct_group_by_flag(Some(" 1 ")));
        assert!(parse_disable_single_seg_direct_group_by_flag(Some("true")));
        assert!(parse_disable_single_seg_direct_group_by_flag(Some("TRUE")));
        assert!(parse_disable_single_seg_direct_group_by_flag(Some("yes")));
        assert!(parse_disable_single_seg_direct_group_by_flag(Some("On")));
        if std::env::var_os(SINGLE_SEG_DIRECT_GROUP_BY_DISABLE_ENV).is_none() {
            assert!(
                single_seg_direct_group_by_enabled(),
                "single-segment direct GROUP BY should be enabled by default"
            );
        }
    }

    #[test]
    fn b111_single_segment_resident_20_1k_10k_groups_routes_direct_with_radix_parity() {
        let rt = mk_runtime();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt.execute_query(
            "CREATE TABLE m111_res (id INT, g20 INT, g1k INT, g10k TEXT, amt INT, wt FLOAT)",
        )
        .unwrap();

        let total_rows = 70_000usize;
        for base in (0..total_rows).step_by(1_000) {
            let end = (base + 1_000).min(total_rows);
            let values = (base..end)
                .map(|i| {
                    let g20 = (i % 20) as i64;
                    let g1k = (i % 1_000) as i64;
                    let g10k = i % 10_000;
                    let amt = ((i % 250) as i64) - 50;
                    let wt = ((i % 40) as f64) * 0.25;
                    format!("({i}, {g20}, {g1k}, 'k{g10k:05}', {amt}, {wt})")
                })
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO m111_res (id, g20, g1k, g10k, amt, wt) VALUES {values}"
            ))
            .unwrap();
        }

        let manager = rt
            .db()
            .store()
            .get_collection("m111_res")
            .expect("collection");
        assert!(!manager.has_backing(), "expected resident table");
        assert!(
            manager.has_at_most_one_resident_segment(),
            "expected <= 1 resident segment before sealing"
        );
        let expect_radix_when_disabled =
            super::resolve_htap_morsel_plan(&rt.db(), manager.count()).workers > 1;

        let canonical = |mut rows: Vec<Vec<Value>>| -> Vec<Vec<Value>> {
            rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            rows
        };

        let queries = [
            (
                "SELECT g20, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g20",
                20usize,
                false,
            ),
            (
                "SELECT g20, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g20 ORDER BY g20 ASC",
                20usize,
                true,
            ),
            (
                "SELECT g1k, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g1k",
                1_000usize,
                false,
            ),
            (
                "SELECT g1k, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g1k ORDER BY s DESC, g1k ASC LIMIT 10 OFFSET 5",
                10usize,
                true,
            ),
            (
                "SELECT g10k, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g10k",
                10_000usize,
                false,
            ),
            (
                "SELECT g10k, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g10k ORDER BY g10k DESC LIMIT 12 OFFSET 3",
                12usize,
                true,
            ),
        ];

        for (sql, expected_len, ordered) in queries {
            let (direct_cols, direct_rows, direct_hits, direct_radix_hits) = {
                let _on = ScopedSingleSegDirectGroupByOverride::force(true);
                reset_single_seg_group_by_route_counters();
                let (cols, rows) = snapshot_all_rows(&rt, sql);
                let (dh, rh) = single_seg_group_by_route_counters();
                (cols, rows, dh, rh)
            };
            assert_eq!(direct_rows.len(), expected_len, "row count mismatch: {sql}");
            assert_eq!(direct_hits, 1, "expected 1 direct hit for: {sql}");
            assert_eq!(direct_radix_hits, 0, "expected 0 radix hits for: {sql}");

            let (radix_cols, radix_rows, off_direct_hits, off_radix_hits) = {
                let _off = ScopedSingleSegDirectGroupByOverride::force(false);
                reset_single_seg_group_by_route_counters();
                let (cols, rows) = snapshot_all_rows(&rt, sql);
                let (dh, rh) = single_seg_group_by_route_counters();
                (cols, rows, dh, rh)
            };
            assert_eq!(off_direct_hits, 0, "kill-switch must disable direct: {sql}");
            if expect_radix_when_disabled {
                assert_eq!(
                    off_radix_hits, 1,
                    "kill-switch must route to radix on multi-worker hosts: {sql}"
                );
            }
            assert_eq!(direct_cols, radix_cols, "column mismatch: {sql}");
            if ordered {
                assert_eq!(direct_rows, radix_rows, "ordered parity mismatch: {sql}");
            } else {
                assert_eq!(
                    canonical(direct_rows),
                    canonical(radix_rows),
                    "unordered parity mismatch: {sql}"
                );
            }
        }
    }

    #[test]
    fn b111_single_segment_direct_edge_cases_nulls_i128_floats_order_and_mvcc() {
        let rt = mk_runtime();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt.execute_query("CREATE TABLE m111_edge (id INT, gk INT, amt BIGINT, score DOUBLE)")
            .unwrap();

        // Seed 65,600 base rows (>= RADIX_AGG_MIN_ROWS = 65,536) across groups 1..=16.
        let base_rows = 65_600usize;
        for base in (0..base_rows).step_by(1_000) {
            let end = (base + 1_000).min(base_rows);
            let values = (base..end)
                .map(|i| {
                    let gk = ((i % 16) + 1) as i64;
                    let amt = ((i % 20) as i64) - 5;
                    format!("({i}, {gk}, {amt}, 1.0)")
                })
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO m111_edge (id, gk, amt, score) VALUES {values}"
            ))
            .unwrap();
        }
        // Add edge groups: NULL key, all-NULL numeric group, negative key/values,
        // > 2^53 odd exact integer sum, and integral Float(4.0) preservation.
        rt.execute_query(
            "INSERT INTO m111_edge (id, gk, amt, score) VALUES \
             (70001, NULL, 50, 2.0), \
             (70002, NULL, NULL, 2.0), \
             (70003, NULL, -10, NULL), \
             (70004, 0, NULL, NULL), \
             (70005, 0, NULL, NULL), \
             (70006, -5, -30, 1.5), \
             (70007, -5, -20, 2.5), \
             (70008, 99, 9007199254740993, 2.0), \
             (70009, 99, 2, 2.0)",
        )
        .unwrap();

        let manager = rt
            .db()
            .store()
            .get_collection("m111_edge")
            .expect("collection");
        assert!(!manager.has_backing());
        assert!(manager.has_at_most_one_resident_segment());

        let queries = [
            "SELECT gk, COUNT(*) AS cnt, SUM(amt) AS s, SUM(score) AS fs FROM m111_edge GROUP BY gk ORDER BY gk ASC NULLS FIRST",
            "SELECT gk, COUNT(*) AS cnt, SUM(amt) AS s, SUM(score) AS fs FROM m111_edge GROUP BY gk ORDER BY gk DESC NULLS FIRST LIMIT 5",
            "SELECT gk, COUNT(*) AS cnt, SUM(amt) AS s, SUM(score) AS fs FROM m111_edge GROUP BY gk ORDER BY s DESC NULLS LAST, gk ASC LIMIT 6 OFFSET 1",
            "SELECT gk, COUNT(*) AS cnt, SUM(amt) AS s, SUM(score) AS fs FROM m111_edge GROUP BY gk ORDER BY s DESC NULLS FIRST, gk ASC LIMIT 4",
        ];

        for sql in queries {
            let direct = {
                let _on = ScopedSingleSegDirectGroupByOverride::force(true);
                reset_single_seg_group_by_route_counters();
                let res = snapshot_all_rows(&rt, sql);
                let (dh, rh) = single_seg_group_by_route_counters();
                assert_eq!(dh, 1, "expected direct hit for: {sql}");
                assert_eq!(rh, 0, "expected 0 radix hits for: {sql}");
                res
            };
            let radix = {
                let _off = ScopedSingleSegDirectGroupByOverride::force(false);
                snapshot_all_rows(&rt, sql)
            };
            assert_eq!(direct, radix, "edge-case parity mismatch: {sql}");
        }

        // Verify exact > 2^53 odd integer sum and Float(4.0) preservation on gk = 99 and gk = -5.
        let full = {
            let _on = ScopedSingleSegDirectGroupByOverride::force(true);
            snapshot_all_rows(&rt, queries[0])
        };
        let row_99 = full
            .1
            .iter()
            .find(|r| r[0] == Value::Integer(99))
            .expect("group 99");
        assert_eq!(row_99[1], Value::Integer(2));
        assert_eq!(row_99[2], Value::Integer(9_007_199_254_740_995));
        assert_eq!(row_99[3], Value::Float(4.0));
        let row_neg = full
            .1
            .iter()
            .find(|r| r[0] == Value::Integer(-5))
            .expect("group -5");
        assert_eq!(row_neg[2], Value::Integer(-50));
        assert_eq!(row_neg[3], Value::Float(4.0));
        let row_zero = full
            .1
            .iter()
            .find(|r| r[0] == Value::Integer(0))
            .expect("group 0");
        assert_eq!(row_zero[2], Value::Null);
        assert_eq!(row_zero[3], Value::Null);

        // MVCC active transaction: uncommitted insert/update/delete visible in-tx and clean on rollback.
        rt.execute_query("BEGIN").unwrap();
        rt.execute_query("INSERT INTO m111_edge (id, gk, amt, score) VALUES (70010, 99, 10, 1.0)")
            .unwrap();
        rt.execute_query("UPDATE m111_edge SET amt = -100 WHERE id = 70006")
            .unwrap();
        rt.execute_query("DELETE FROM m111_edge WHERE id = 70007")
            .unwrap();
        {
            let _on = ScopedSingleSegDirectGroupByOverride::force(true);
            reset_single_seg_group_by_route_counters();
            let in_tx = snapshot_all_rows(&rt, queries[0]);
            let (dh, rh) = single_seg_group_by_route_counters();
            assert_eq!(dh, 1, "in-tx query should use direct single-seg path");
            assert_eq!(rh, 0);
            let in_tx_99 = in_tx
                .1
                .iter()
                .find(|r| r[0] == Value::Integer(99))
                .expect("in-tx group 99");
            assert_eq!(in_tx_99[1], Value::Integer(3));
            assert_eq!(in_tx_99[2], Value::Integer(9_007_199_254_741_005));
            let in_tx_neg = in_tx
                .1
                .iter()
                .find(|r| r[0] == Value::Integer(-5))
                .expect("in-tx group -5");
            assert_eq!(in_tx_neg[1], Value::Integer(1));
            assert_eq!(in_tx_neg[2], Value::Integer(-100));
            let in_tx_radix = {
                let _off = ScopedSingleSegDirectGroupByOverride::force(false);
                snapshot_all_rows(&rt, queries[0])
            };
            assert_eq!(in_tx, in_tx_radix, "in-tx direct/radix parity mismatch");
        }
        rt.execute_query("ROLLBACK").unwrap();
        let after_rb = {
            let _on = ScopedSingleSegDirectGroupByOverride::force(true);
            snapshot_all_rows(&rt, queries[0])
        };
        assert_eq!(after_rb, full, "post-rollback mismatch");
    }

    #[test]
    fn b111_multi_segment_resident_keeps_parallel_radix_path() {
        let rt = mk_runtime();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt.execute_query("CREATE TABLE m111_multi (id INT, grp INT, amt INT)")
            .unwrap();

        let insert_range = |start: usize, end: usize| {
            for base in (start..end).step_by(1_000) {
                let stop = (base + 1_000).min(end);
                let values = (base..stop)
                    .map(|i| format!("({i}, {}, {})", i % 32, (i % 50) as i64))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO m111_multi (id, grp, amt) VALUES {values}"
                ))
                .unwrap();
            }
        };

        insert_range(0, 35_000);
        let manager = rt
            .db()
            .store()
            .get_collection("m111_multi")
            .expect("collection");
        assert!(manager.has_at_most_one_resident_segment());
        manager.force_seal().expect("seal segment 1");
        // 1 sealed segment + empty/no growing segment is still <= 1 non-empty resident segment.
        assert!(
            manager.has_at_most_one_resident_segment(),
            "1 sealed + no growing should count as <= 1 resident segment"
        );

        // Add second batch so we have 1 sealed + 1 non-empty growing (>= 2 resident segments).
        insert_range(35_000, 70_000);
        assert!(
            !manager.has_at_most_one_resident_segment(),
            "1 sealed + 1 non-empty growing must not trigger single-segment direct path"
        );

        let sql = "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS s FROM m111_multi GROUP BY grp ORDER BY grp ASC";
        let oracle_sql = "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS s FROM m111_multi GROUP BY grp HAVING COUNT(*) > 0 ORDER BY grp ASC";
        let expect_radix = super::resolve_htap_morsel_plan(&rt.db(), manager.count()).workers > 1;

        let oracle = snapshot_all_rows(&rt, oracle_sql);
        {
            let _on = ScopedSingleSegDirectGroupByOverride::force(true);
            reset_single_seg_group_by_route_counters();
            let got = snapshot_all_rows(&rt, sql);
            let (dh, rh) = single_seg_group_by_route_counters();
            assert_eq!(
                dh, 0,
                "multi-segment (sealed+growing) must not take direct path"
            );
            if expect_radix {
                assert_eq!(rh, 1, "multi-segment (sealed+growing) must use radix path");
            }
            assert_eq!(got, oracle);
        }

        // Seal second segment so we have 2 sealed segments + no growing segment.
        manager.force_seal().expect("seal segment 2");
        assert!(
            !manager.has_at_most_one_resident_segment(),
            "2 sealed segments must not trigger single-segment direct path"
        );
        {
            let _on = ScopedSingleSegDirectGroupByOverride::force(true);
            reset_single_seg_group_by_route_counters();
            let got = snapshot_all_rows(&rt, sql);
            let (dh, rh) = single_seg_group_by_route_counters();
            assert_eq!(dh, 0, "2 sealed segments must not take direct path");
            if expect_radix {
                assert_eq!(rh, 1, "2 sealed segments must use radix path");
            }
            assert_eq!(got, oracle);
        }
    }

    #[test]
    fn b111_backed_table_keeps_paged_path_untouched_before_and_after_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b111_backed.rdb");
        let sql = "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS s FROM m111_backed GROUP BY grp ORDER BY grp ASC";
        let oracle_sql = "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS s FROM m111_backed GROUP BY grp HAVING COUNT(*) > 0 ORDER BY grp ASC";

        let expected = {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .unwrap();
            rt.execute_query("CREATE TABLE m111_backed (id INT, grp INT, amt INT)")
                .unwrap();
            for base in (0..70_000usize).step_by(1_000) {
                let end = (base + 1_000).min(70_000);
                let values = (base..end)
                    .map(|i| format!("({i}, {}, {})", i % 25, (i % 100) as i64))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO m111_backed (id, grp, amt) VALUES {values}"
                ))
                .unwrap();
            }
            rt.checkpoint().expect("checkpoint");
            let manager = rt
                .db()
                .store()
                .get_collection("m111_backed")
                .expect("collection");
            assert!(
                manager.has_backing(),
                "checkpointed persistent table should be backed"
            );

            let oracle = snapshot_all_rows(&rt, oracle_sql);
            for forced in [true, false] {
                let _guard = ScopedSingleSegDirectGroupByOverride::force(forced);
                reset_single_seg_group_by_route_counters();
                let got = snapshot_all_rows(&rt, sql);
                let (dh, rh) = single_seg_group_by_route_counters();
                assert_eq!(
                    dh, 0,
                    "backed table must keep paged path untouched (forced={forced})"
                );
                assert_eq!(
                    rh, 0,
                    "backed table must keep paged path untouched (forced={forced})"
                );
                assert_eq!(got, oracle, "backed parity mismatch (forced={forced})");
            }
            oracle
        };

        // Cold reopen parity: backed path stays untouched and matches oracle bit-for-bit.
        {
            let rt = open_persistent(&db_path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .unwrap();
            let manager = rt
                .db()
                .store()
                .get_collection("m111_backed")
                .expect("collection");
            assert!(manager.has_backing(), "reopened table should be backed");
            let _on = ScopedSingleSegDirectGroupByOverride::force(true);
            reset_single_seg_group_by_route_counters();
            let got = snapshot_all_rows(&rt, sql);
            let (dh, rh) = single_seg_group_by_route_counters();
            assert_eq!(
                dh, 0,
                "reopened backed table must not take resident direct path"
            );
            assert_eq!(
                rh, 0,
                "reopened backed table must not take resident radix path"
            );
            assert_eq!(got, expected, "cold reopen backed parity mismatch");
        }
    }
}

#[cfg(test)]
mod publication_lock_tests {
    use super::*;
    use crate::RedDBRuntime;

    /// The answer of `sql` on another thread, while this thread holds the
    /// publication lock, as a long statement or a checkpoint does.
    fn read_beside_the_publication_lock(
        rt: &RedDBRuntime,
        sql: &str,
    ) -> (crate::runtime::RuntimeQueryResult, table_scan::Stats) {
        let store = rt.db().store();
        let _publication = store.vault_publication_lock.lock();
        let (send, answer) = std::sync::mpsc::channel();
        let (reader, sql) = (rt.clone(), sql.to_string());
        let reader = std::thread::Builder::new()
            .stack_size(16 << 20)
            .spawn(move || {
                // Not the connection of the test, whose transaction may be open.
                crate::runtime::execution_context::set_current_connection_id(838);
                let (result, stats) = table_scan::observe(|| reader.execute_query(&sql));
                let _ = send.send((result.expect("read"), stats));
            });
        drop(reader.expect("reader thread"));
        answer
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("a read must not wait for the publication lock")
    }

    #[test]
    fn b838_an_aggregate_does_not_wait_for_the_publication_lock() {
        const SQL: &str = "SELECT COUNT(*) AS c, SUM(v) AS s FROM t";
        const ROWS: &str = "SELECT COUNT(*) AS c FROM t";
        for bounded in [true, false] {
            let dir = tempfile::tempdir().expect("tempdir");
            let opts = crate::RedDBOptions::persistent(dir.path().join("b838.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(bounded)
                .with_auto_checkpoint(0);
            let rt = RedDBRuntime::with_options(opts).expect("open runtime");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            rt.execute_query("CREATE TABLE t (id INTEGER PRIMARY KEY, v BIGINT)")
                .expect("create");
            for start in (0..5_000i64).step_by(500) {
                let rows: Vec<_> = (start..start + 500).map(|i| format!("({i}, 1)")).collect();
                rt.execute_query(&format!("INSERT INTO t (id, v) VALUES {}", rows.join(",")))
                    .expect("insert");
            }
            rt.checkpoint().expect("checkpoint");
            let check = |result: &crate::runtime::RuntimeQueryResult, sum: i64| {
                let row = &result.result.records[0];
                assert_eq!(row.get("c"), Some(&Value::Integer(5_000)), "{bounded}");
                assert_eq!(row.get("s"), Some(&Value::Integer(sum)), "{bounded}");
            };
            let check_rows = || {
                let (held, _) = read_beside_the_publication_lock(&rt, ROWS);
                let count = held.result.records[0].get("c").cloned();
                assert_eq!(count, Some(Value::Integer(5_000)), "{bounded}");
            };

            // Only a table on disk has saved columns here.
            let check_reason = |stats: &table_scan::Stats, reason: &str| {
                assert!(!bounded || stats.reason == reason, "{}", stats.reason);
            };

            // The lock is free: the saved columns answer.
            let read = || table_scan::observe(|| rt.execute_query(SQL).expect("read"));
            let (mut free, mut stats) = read();
            for _ in 0..100 {
                if stats.reason != "publication lock is busy" {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
                (free, stats) = read();
            }
            check(&free, 5_000);
            assert!(!bounded || stats.plan == "columnar", "{}", stats.reason);

            // Another statement holds it: the rows answer.
            let (held, stats) = read_beside_the_publication_lock(&rt, SQL);
            check(&held, 5_000);
            check_reason(&stats, "publication lock is busy");
            check_rows();

            // A changed table never asks for the lock, and a change that is
            // not committed does not show.
            rt.execute_query("BEGIN").expect("begin");
            rt.execute_query("UPDATE t SET v = 2 WHERE id < 1000")
                .expect("update");
            let (held, stats) = read_beside_the_publication_lock(&rt, SQL);
            check(&held, 5_000);
            check_reason(&stats, "missing or stale generation");
            check_rows();
            rt.execute_query("COMMIT").expect("commit");
            let (held, _) = read_beside_the_publication_lock(&rt, SQL);
            check(&held, 6_000);
            check_rows();
        }
    }

    #[test]
    fn b838_a_hypertable_range_does_not_wait_for_the_publication_lock() {
        const SECOND: u64 = 1_000_000_000;
        const BASE: u64 = 1_700_000_000 * SECOND;
        let dir = tempfile::tempdir().expect("tempdir");
        let opts = crate::RedDBOptions::persistent(dir.path().join("b838_ts.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let rt = RedDBRuntime::with_options(opts).expect("open runtime");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
        rt.execute_query("CREATE HYPERTABLE h TIME_COLUMN ts CHUNK_INTERVAL '1s'")
            .expect("create hypertable");
        let rows: Vec<_> = (0..200u64)
            .map(|i| format!("({}, 0.5)", BASE + i * SECOND / 100))
            .collect();
        rt.execute_query(&format!(
            "INSERT INTO h (ts, value) VALUES {}",
            rows.join(",")
        ))
        .expect("insert");
        assert_eq!(rt.seal_hypertable_chunks("h").expect("seal"), 2);
        rt.checkpoint().expect("checkpoint");
        assert!(
            rt.db()
                .hypertables()
                .sql_projection("h")
                .is_some_and(|proof| proof.backing_revision.is_some()),
            "the blocks must describe the saved table"
        );

        let sql = format!("SELECT COUNT(*) AS c, SUM(value) AS s FROM h WHERE ts >= {BASE}");
        let (held, _) = read_beside_the_publication_lock(&rt, &sql);
        let row = &held.result.records[0];
        assert_eq!(row.get("c"), Some(&Value::Integer(200)));
        assert_eq!(row.get("s"), Some(&Value::Float(100.0)));
    }
}
