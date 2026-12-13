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

use reddb_engine::query::planning::aggregation::{
    prepare_aggregate_runtime_plan, validate_aggregate_projection_shape_with_host,
    AggregateGroupBinding, AggregateShapeHost,
};
use reddb_engine::query::runtime::aggregation::{
    array_agg_order_keys, build_aggregate_group_key, sum_f64_to_value, AggregateGroupKey,
    AggregateHost, CompiledAggPlan, GroupKeyPart, ProjSlot, SlottedAggState,
};
pub(crate) use reddb_engine::query::runtime::aggregation::{
    base_function_name, has_aggregate_projections, is_aggregate_function,
};
use reddb_engine::query::runtime::text::RegexCache;

use super::filter_compiled::{classify_field, EntityColumnResolver};
use crate::api::{RedDBError, RedDBResult};
use crate::runtime::join_filter::{
    eval_projection_value_with_db, evaluate_aggregate_filter_with_db,
    evaluate_runtime_filter_result_with_db, evaluate_runtime_filter_with_db,
    evaluate_runtime_filter_with_exists, field_ref_name, projection_name, resolve_runtime_field,
    sort_records_by_order_by_with_db, try_eval_projection_value_with_db, try_secret_runtime_input,
    ExistsEvaluator,
};
use crate::runtime::runtime_table_record_from_entity_ref;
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
        crate::runtime::join_filter::runtime_partial_cmp(left, right)
    }
    fn evaluate_static_projection(&self, projection: &Projection) -> Option<Value> {
        eval_projection_value_with_db(None, projection, &UnifiedRecord::new())
    }
}
struct NativeAggregateResultHost<'a> {
    db: &'a RedDB,
    exists: Option<&'a ExistsEvaluator<'a>>,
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
        crate::runtime::materialization_limit::guard(self.db, "aggregation", groups)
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
}

/// The rows an index names for an aggregate's filter, and what proves after
/// the read that no change of the table ran beside it.
struct IndexedAggregateRows<'a> {
    index_store: &'a IndexStore,
    ids: crate::storage::unified::hash_index::HashCandidates,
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
    let column = match (query.group_by_exprs.as_slice(), query.group_by.as_slice()) {
        (
            [Expr::Column {
                field: FieldRef::TableColumn { column, .. },
                ..
            }],
            _,
        ) => column.as_str(),
        ([], [column]) => column.as_str(),
        _ => return None,
    };
    let names = |field: &FieldRef| matches!(field, FieldRef::TableColumn { column: candidate, .. } if candidate == column);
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
        Filter::And(left, right) | Filter::Or(left, right) => {
            aggregate_filter_can_repeat(left) && aggregate_filter_can_repeat(right)
        }
        Filter::Not(inner) => aggregate_filter_can_repeat(inner),
        _ => false,
    }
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
        || snapshot.as_ref().is_some_and(|ctx| {
            crate::runtime::dml_target_scan::snapshot_requires_index_fallback_for(ctx, table)
        })
        || !super::runtime_indexes_queryable(table, index_store)
        || index_store.indexed_mutation_active_for(table)
        || !index_store.await_insert_publications(table, snapshot.as_ref().map(|ctx| &ctx.snapshot))
        || snapshot
            .as_ref()
            .is_some_and(|ctx| ctx.manager.real_writer_of_began_after(&ctx.snapshot, table))
    {
        return Ok(None);
    }
    let generation = index_store.indexed_mutation_generation_for(table);
    if let Some((column, limit, offset)) = distinct_group_column(query) {
        let groups_max = limit.map_or(usize::MAX, |limit| limit.saturating_add(offset));
        if let Some(walk) =
            index_store.paged_btree_distinct_groups(table, &filter, column, groups_max)?
        {
            // Fewer groups than wanted only when the range holds no more.
            if walk.groups == groups_max || walk.exhausted {
                return Ok(Some(IndexedAggregateRows {
                    index_store,
                    ids: walk.ids,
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
        .map(|ids| IndexedAggregateRows {
            index_store,
            ids,
            generation,
            groups_rows: None,
        }))
}

#[cfg(test)]
thread_local! {
    /// Aggregates this thread answered from the rows an index named.
    pub(crate) static INDEXED_AGGREGATES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// An aggregate reads through an index at most one row in this many of the
/// table, and never fewer than [`INDEXED_AGGREGATE_ROWS_MIN`]: the bound a
/// range read through a paged index has.
const INDEXED_AGGREGATE_SELECTIVITY: usize = 32;
const INDEXED_AGGREGATE_ROWS_MIN: usize = 64;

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
    if let Some(index_store) = index_store {
        if let Some(indexed) = indexed_aggregate_rows(db, query, index_store)? {
            let groups_rows = indexed.groups_rows;
            if let Some(result) = aggregate_rows(db, query, Some(indexed), exists)?
                .filter(|result| groups_rows.is_none_or(|rows| rows == result.records.len()))
            {
                #[cfg(test)]
                INDEXED_AGGREGATES.with(|answered| answered.set(answered.get() + 1));
                return Ok(result);
            }
        }
    }
    aggregate_rows(db, query, None, exists)?.ok_or_else(|| {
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
                        "GROUPING SETS aggregation",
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
                    table.unwrap_or_default(),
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
        &NativeAggregateResultHost { db, exists },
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
) -> RedDBResult<Option<UnifiedResult>> {
    validate_aggregate_projection_shape_with_host(&NativeAggregateShapeHost, query)?;
    let mut sensitivity_source = UnifiedRecord::new();
    let contract = db.collection_contract(&query.table);
    let declared_table = contract
        .as_ref()
        .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Table);
    let declared_schema = contract
        .as_ref()
        .is_some_and(|contract| !contract.declared_columns.is_empty());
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

    // Fast path — SELECT <col>, COUNT/SUM/AVG(...) FROM t GROUP BY <col>
    // parallelised across segments via rayon + Maor Kern L1/L2 cache-resident
    // radix partitioning for high-cardinality groupings. Runs before the
    // single-threaded pushdown planner so eligible unfiltered GROUP BY queries
    // take full advantage of multi-core radix partitioning.
    if declared_schema
        && !sensitive_query
        && indexed.is_none()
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
    if declared_schema && !sensitive_query && indexed.is_none() {
        if let Some(result) =
            super::aggregate_pushdown_dispatch::try_execute_pushdown_aggregate(db, query)?
        {
            return Ok(Some(result));
        }
    }

    let effective_projections = effective_table_projections(query);
    let effective_filter = super::bound_table_filter(db, query);
    let runtime_plan = prepare_aggregate_runtime_plan(query)
        .map_err(|message| RedDBError::Query(message.into()))?;
    let all_aggregate_projections = &runtime_plan.aggregate_projections;
    let effective_group_by = &runtime_plan.group_bindings;

    let manager = db
        .store()
        .get_collection(query.table.as_str())
        .ok_or_else(|| RedDBError::NotFound(query.table.clone()))?;

    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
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
    let compiled_filter = effective_filter.as_ref().map(|filter| {
        use super::filter_compiled::CompiledEntityFilter;
        if let Some(schema) = declared_table.then(|| manager.column_schema()).flatten() {
            CompiledEntityFilter::compile_with_schema(filter, table_name, table_alias, &schema)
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
                        let kind = classify_field(field, table_name, table_alias);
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
                        let kind = classify_field(field, table_name, table_alias);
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
                        let kind = classify_field(&field, table_name, table_alias);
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
    let finish_count = |count: Option<u64>, sensitivity_source: Option<&UnifiedRecord>| {
        use reddb_engine::query::runtime::aggregate_results::{
            finish_aggregate_results_with_host, AggregateGroupRef, AggregateResultContext,
        };
        let mut state = SlottedAggState::new(&agg_plan);
        state.count = count.unwrap_or(0);
        finish_aggregate_results_with_host(
            &NativeAggregateResultHost { db, exists },
            AggregateResultContext {
                query,
                visible_projections: &effective_projections,
                runtime_plan: &runtime_plan,
                slots: &agg_plan,
                sensitivity_source,
            },
            count
                .map(|_| AggregateGroupRef {
                    group_values: &[],
                    state: &state,
                })
                .into_iter(),
        )
        .map(Some)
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

    // Work-mem cap: 64 MB mirrors PostgreSQL's work_mem GUC default.
    // When the in-memory HashMap exceeds `max_groups` entries, we flush the
    // current partial state to a SpilledHashAgg batch file in the scratch dir and reset
    // the local HashMap.  The final drain() merges all on-disk batches back.
    const WORK_MEM_BYTES: usize = 64 * 1024 * 1024;
    // Approximate per-entry cost: 128 B for AggState + 64 B for group key + overhead
    const ESTIMATED_ENTRY_BYTES: usize = 256;
    let max_groups = WORK_MEM_BYTES / ESTIMATED_ENTRY_BYTES;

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
    let time_filter = effective_filter
        .as_ref()
        .zip(hypertable.as_ref())
        .and_then(|(filter, spec)| super::helpers::sealed_time_filter(spec, query, filter));
    let mut matched_count = 0u64;
    let mut consume = |entity: &crate::storage::UnifiedEntity| -> RedDBResult<bool> {
        // ── Lazy record materialisation ──────────────────────────────────
        // We defer `runtime_table_record_from_entity` until we actually
        // need it (complex filters, GROUP BY exprs or aggregate args that
        // can't be read directly from the entity).
        let mut record_cache: Option<UnifiedRecord> = None;

        macro_rules! get_or_make_record {
            () => {{
                if record_cache.is_none() {
                    record_cache = runtime_table_record_from_entity_ref(entity);
                }
                record_cache.as_ref()
            }};
        }

        if !declared_schema {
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

        if let Some(c) = compiled_filter.as_ref().filter(|_| !filter_proven.get()) {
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
        None => crate::runtime::function_budget::try_scan_result(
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
                manager.try_for_each_entity_observed(
                    usize::MAX,
                    observed.as_mut(),
                    time_filter,
                    |entity| !visible(entity) || visit(entity),
                )
            },
            |entity| {
                if db.entity_visible_in_collection_at_read(table_name, &manager, entity) {
                    consume(entity)
                } else {
                    Ok(true)
                }
            },
        )?,
        Some(rows) => {
            let mut wanted = true;
            // Each candidate is resolved to the version this statement sees,
            // including the TTL check inside indexed_table_records. `None` is an index
            // entry whose row is gone.
            let complete = super::table::indexed_table_records(
                db,
                table_name,
                &rows.ids,
                &[],
                usize::MAX,
                |entity| {
                    if wanted {
                        wanted = consume(entity)?;
                    }
                    Ok(false)
                },
            )?
            .is_some();
            if !complete
                || rows.index_store.indexed_mutation_active_for(table_name)
                || rows.generation != rows.index_store.indexed_mutation_generation_for(table_name)
                || snapshot.as_ref().is_some_and(|ctx| {
                    ctx.manager
                        .real_writer_of_began_after(&ctx.snapshot, table_name)
                })
            {
                return Ok(None);
            }
        }
    }

    if scalar_count {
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

    // Flush the remaining in-memory groups to spill_agg, then drain all
    // on-disk batches back into a single merged HashMap.
    // When no spill occurred, spill_agg holds only the in-memory table.
    let groups = if sensitive_query {
        groups
    } else {
        for (k, v) in groups {
            spill_agg
                .accumulate(k, v)
                .map_err(|e| RedDBError::Query(format!("agg spill flush: {e}")))?;
        }
        spill_agg
            .drain()
            .map_err(|e| RedDBError::Query(format!("agg spill drain: {e}")))?
    };

    reddb_engine::query::runtime::aggregate_results::finish_aggregate_results_with_host(
        &NativeAggregateResultHost { db, exists },
        reddb_engine::query::runtime::aggregate_results::AggregateResultContext {
            query,
            visible_projections: &effective_projections,
            runtime_plan: &runtime_plan,
            slots: &agg_plan,
            sensitivity_source: sensitive_query.then_some(&sensitivity_source),
        },
        groups.values().map(|group| {
            reddb_engine::query::runtime::aggregate_results::AggregateGroupRef {
                group_values: &group.group_values,
                state: &group.state,
            }
        }),
    )
    .map(Some)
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

    macro_rules! canonical_family_tags {
        ($($tag:literal => $variant:ident),* $(,)?) => {
            fn family_to_tag(family: CanonicalKeyFamily) -> u8 {
                match family { $(CanonicalKeyFamily::$variant => $tag),* }
            }
            fn tag_to_family(tag: u8) -> Result<CanonicalKeyFamily, SpillError> {
                match tag {
                    $($tag => Ok(CanonicalKeyFamily::$variant),)*
                    other => Err(SpillError::Codec(format!("unknown canonical key family tag {other}"))),
                }
            }
        };
    }

    canonical_family_tags! {
        0 => Null, 1 => Boolean, 2 => Integer, 3 => BigInt, 4 => UnsignedInteger,
        5 => Float, 6 => Text, 7 => Blob, 8 => Timestamp, 9 => Duration,
        10 => IpAddr, 11 => MacAddr, 12 => Json, 13 => Uuid, 14 => NodeRef,
        15 => EdgeRef, 16 => VectorRef, 17 => RowRef, 18 => Color, 19 => Email,
        20 => Url, 21 => Phone, 22 => Semver, 23 => Cidr, 24 => Date,
        25 => Time, 26 => Decimal, 27 => EnumValue, 28 => TimestampMs, 29 => Ipv4,
        30 => Ipv6, 31 => Subnet, 32 => Port, 33 => Latitude, 34 => Longitude,
        35 => GeoPoint, 36 => Country2, 37 => Country3, 38 => Lang2, 39 => Lang5,
        40 => Currency, 41 => ColorAlpha, 42 => KeyRef, 43 => DocRef, 44 => TableRef,
        45 => PageRef, 46 => Password,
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

    #[inline]
    fn w_vec<W: Write, T>(
        w: &mut W,
        v: &[T],
        mut f: impl FnMut(&mut W, &T) -> std::io::Result<usize>,
    ) -> std::io::Result<usize> {
        w.write_all(&(v.len() as u32).to_le_bytes())?;
        let mut t = 4;
        for item in v {
            t += f(w, item)?;
        }
        Ok(t)
    }

    #[inline]
    fn r_vec<R: Read, T>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
        mut f: impl FnMut(&mut R, &mut SpillDecodeBudget) -> std::io::Result<T>,
    ) -> std::io::Result<Vec<T>> {
        let n = r_len(r)?;
        budget.charge_elements::<T>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(f(r, budget)?);
        }
        Ok(v)
    }

    fn w_opt_val<W: Write>(w: &mut W, opt: &Option<Value>) -> std::io::Result<usize> {
        match opt {
            None => {
                w.write_all(&[0u8])?;
                Ok(1)
            }
            Some(val) => {
                w.write_all(&[1u8])?;
                Ok(1 + w_val(w, val)?)
            }
        }
    }

    fn r_opt_val<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Option<Value>> {
        Ok(if r_u8(r)? == 0 {
            None
        } else {
            Some(r_val(r, budget)?)
        })
    }

    fn w_opt_set_str<W: Write>(w: &mut W, opt: &Option<HashSet<String>>) -> std::io::Result<usize> {
        match opt {
            None => {
                w.write_all(&[0u8])?;
                Ok(1)
            }
            Some(set) => {
                w.write_all(&[1u8])?;
                w.write_all(&(set.len() as u32).to_le_bytes())?;
                let mut t = 5;
                for s in set {
                    t += w_str(w, s)?;
                }
                Ok(t)
            }
        }
    }

    fn r_opt_set_str<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> std::io::Result<Option<HashSet<String>>> {
        if r_u8(r)? == 0 {
            return Ok(None);
        }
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
        Ok(Some(set))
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

    impl SpillCodec for AggregateGroup {
        fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
            let mut t = 0;
            t += w_vec(w, &self.group_values, |w, v| w_val(w, v)).map_err(SpillError::Io)?;
            let s = &self.state;
            t += w_u64(w, s.count).map_err(SpillError::Io)?;
            t += w_vec(w, &s.sums, |w, &f| w_f64(w, f)).map_err(SpillError::Io)?;
            t += w_vec(w, &s.sum_agg_counts, |w, &n| w_u64(w, n)).map_err(SpillError::Io)?;
            t += w_vec(w, &s.sum_squares, |w, &f| w_f64(w, f)).map_err(SpillError::Io)?;
            t += w_vec(w, &s.count_only, |w, &n| w_u64(w, n)).map_err(SpillError::Io)?;
            t += w_vec(w, &s.mins, w_opt_val).map_err(SpillError::Io)?;
            t += w_vec(w, &s.maxs, w_opt_val).map_err(SpillError::Io)?;
            t += w_vec(w, &s.all_values, |w, inner| {
                w_vec(w, inner, |w, &f| w_f64(w, f))
            })
            .map_err(SpillError::Io)?;
            t += w_vec(w, &s.concat_values, |w, inner| {
                w_vec(w, inner, |w, s| w_str(w, s))
            })
            .map_err(SpillError::Io)?;
            t += w_vec(w, &s.first_values, w_opt_val).map_err(SpillError::Io)?;
            t += w_vec(w, &s.last_values, w_opt_val).map_err(SpillError::Io)?;
            t += w_vec(w, &s.array_values, |w, inner| {
                w_vec(w, inner, |w, v| w_val(w, v))
            })
            .map_err(SpillError::Io)?;
            t += w_vec(w, &s.distinct_sets, w_opt_set_str).map_err(SpillError::Io)?;
            t += w_sum_distinct_sets(w, &s.sum_distinct_values)?;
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
            Ok(Some(AggregateGroup {
                group_values,
                state: SlottedAggState {
                    count: r_u64(r).map_err(SpillError::Io)?,
                    sums: r_vec(r, budget, |r, _| r_f64(r)).map_err(SpillError::Io)?,
                    sum_agg_counts: r_vec(r, budget, |r, _| r_u64(r)).map_err(SpillError::Io)?,
                    sum_squares: r_vec(r, budget, |r, _| r_f64(r)).map_err(SpillError::Io)?,
                    count_only: r_vec(r, budget, |r, _| r_u64(r)).map_err(SpillError::Io)?,
                    mins: r_vec(r, budget, r_opt_val).map_err(SpillError::Io)?,
                    maxs: r_vec(r, budget, r_opt_val).map_err(SpillError::Io)?,
                    all_values: r_vec(r, budget, |r, b| r_vec(r, b, |r, _| r_f64(r)))
                        .map_err(SpillError::Io)?,
                    concat_values: r_vec(r, budget, |r, b| r_vec(r, b, |r, b| r_str(r, b)))
                        .map_err(SpillError::Io)?,
                    first_values: r_vec(r, budget, r_opt_val).map_err(SpillError::Io)?,
                    last_values: r_vec(r, budget, r_opt_val).map_err(SpillError::Io)?,
                    array_values: r_vec(r, budget, |r, b| r_vec(r, b, |r, b| r_val(r, b)))
                        .map_err(SpillError::Io)?,
                    distinct_sets: r_vec(r, budget, r_opt_set_str).map_err(SpillError::Io)?,
                    sum_distinct_values: r_sum_distinct_sets(r, budget)?,
                },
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

/// Inline numeric aggregate accumulator — avoids per-group heap `Vec`
/// allocations (pointer chasing in DRAM) for the common case of <= 4 numeric
/// aggregates (`COUNT`, `SUM`, `AVG`), falling back to boxed vectors only when
/// a query requests more than 4 numeric slots.
struct FastNumericGroupState {
    rows: u64,
    sums: [f64; INLINE_NUMERIC_SLOTS],
    counts: [u64; INLINE_NUMERIC_SLOTS],
    extra: Option<Box<(Vec<f64>, Vec<u64>)>>,
}

impl FastNumericGroupState {
    #[inline]
    fn new(numeric_slots: usize) -> Self {
        let extra = if numeric_slots > INLINE_NUMERIC_SLOTS {
            let extra_len = numeric_slots - INLINE_NUMERIC_SLOTS;
            Some(Box::new((vec![0.0; extra_len], vec![0u64; extra_len])))
        } else {
            None
        };
        Self {
            rows: 0,
            sums: [0.0; INLINE_NUMERIC_SLOTS],
            counts: [0; INLINE_NUMERIC_SLOTS],
            extra,
        }
    }

    #[inline]
    fn add_slot(&mut self, slot: usize, num: f64) {
        if slot < INLINE_NUMERIC_SLOTS {
            self.sums[slot] += num;
            self.counts[slot] += 1;
        } else if let Some(extra) = self.extra.as_mut() {
            let idx = slot - INLINE_NUMERIC_SLOTS;
            if let Some(sum) = extra.0.get_mut(idx) {
                *sum += num;
            }
            if let Some(cnt) = extra.1.get_mut(idx) {
                *cnt += 1;
            }
        }
    }

    #[inline]
    fn slot_sum(&self, slot: usize) -> f64 {
        if slot < INLINE_NUMERIC_SLOTS {
            self.sums[slot]
        } else {
            self.extra
                .as_ref()
                .and_then(|extra| extra.0.get(slot - INLINE_NUMERIC_SLOTS).copied())
                .unwrap_or_default()
        }
    }

    #[inline]
    fn slot_count(&self, slot: usize) -> u64 {
        if slot < INLINE_NUMERIC_SLOTS {
            self.counts[slot]
        } else {
            self.extra
                .as_ref()
                .and_then(|extra| extra.1.get(slot - INLINE_NUMERIC_SLOTS).copied())
                .unwrap_or(0)
        }
    }

    #[inline]
    fn merge(&mut self, other: Self) {
        self.rows += other.rows;
        for i in 0..INLINE_NUMERIC_SLOTS {
            self.sums[i] += other.sums[i];
            self.counts[i] += other.counts[i];
        }
        if let (Some(dst), Some(src)) = (self.extra.as_mut(), other.extra) {
            for (d, s) in dst.0.iter_mut().zip(src.0.into_iter()) {
                *d += s;
            }
            for (d, s) in dst.1.iter_mut().zip(src.1.into_iter()) {
                *d += s;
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
    valid_mask: u8,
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
        for (dst, mut src) in self.partitions.iter_mut().zip(other.partitions.into_iter()) {
            dst.append(&mut src);
        }
    }
}

fn try_execute_parallel_single_col_numeric_aggs(
    db: &RedDB,
    query: &TableQuery,
) -> RedDBResult<Option<UnifiedResult>> {
    if query.limit.is_some()
        || query.offset.is_some()
        || query.filter.is_some()
        || query.where_expr.is_some()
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
    if manager.has_backing() || db.collection_has_timed_visibility(query.table.as_str()) {
        return Ok(None);
    }

    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let schema_cols = manager.column_schema();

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

    let order_by = match fast_group_order_by(query, &group_col) {
        Some(order_by) => order_by,
        None => return Ok(None),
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
    // Keep WebAssembly on the serial path. The native radix path uses the worker pool.
    let use_radix = !cfg!(target_family = "wasm")
        && numeric_slots <= INLINE_NUMERIC_SLOTS
        && manager.count() >= RADIX_AGG_MIN_ROWS;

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
    #[inline]
    fn materialize_fast_record(
        key: SingleGroupKey,
        state: &FastNumericGroupState,
        outputs: &[FastAggOutput],
        output_slots: &[usize],
        output_schema: &std::sync::Arc<Vec<std::sync::Arc<str>>>,
    ) -> UnifiedRecord {
        let mut group_val = Some(key.into_value());
        let mut values = vec![Value::Null; output_schema.len()];
        for (output, &col_idx) in outputs.iter().zip(output_slots.iter()) {
            values[col_idx] = match output {
                FastAggOutput::Group { .. } => {
                    group_val.take().unwrap_or_else(|| values[col_idx].clone())
                }
                FastAggOutput::CountStar { .. } => Value::Integer(state.rows as i64),
                FastAggOutput::Sum { slot, .. } => {
                    if state.slot_count(*slot) == 0 {
                        Value::Null
                    } else {
                        sum_f64_to_value(state.slot_sum(*slot))
                    }
                }
                FastAggOutput::Avg { slot, .. } => {
                    let count = state.slot_count(*slot);
                    if count == 0 {
                        Value::Null
                    } else {
                        Value::Float(state.slot_sum(*slot) / count as f64)
                    }
                }
            };
        }
        UnifiedRecord::with_schema(std::sync::Arc::clone(output_schema), values)
    }

    let make_result = |records: Vec<UnifiedRecord>| UnifiedResult {
        columns: outputs
            .iter()
            .map(|o| o.output_name().to_string())
            .collect(),
        records,
        stats: Default::default(),
        pre_serialized_json: None,
    };

    // Direct single-pass L1/L2-resident fast path for small/medium resident tables
    // (< 65,536 rows): avoids 2-stage radix scatter allocations, parallel dispatch,
    // per-row Cow wrapping, and per-row schema string comparisons.
    if !use_radix && numeric_slots <= INLINE_NUMERIC_SLOTS {
        if let (Some(ref row_schema_arc), Some(g_idx_u16)) =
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
            if all_direct {
                let mut map: crate::runtime::fast_hash::FastHashMap<
                    SingleGroupKey,
                    FastNumericGroupState,
                > = crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(
                    manager.count().min(max_groups).min(1024),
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
                    let Some(key) = SingleGroupKey::from_value(&row.columns[g_idx]) else {
                        bail = true;
                        return false;
                    };
                    let next_len = map.len() + 1;
                    let state = match map.entry(key) {
                        std::collections::hash_map::Entry::Occupied(occ) => occ.into_mut(),
                        std::collections::hash_map::Entry::Vacant(vac) => {
                            if let Err(err) = crate::runtime::materialization_limit::check(
                                "aggregation",
                                next_len,
                                max_groups,
                            ) {
                                limit_err = Some(err);
                                return false;
                            }
                            vac.insert(FastNumericGroupState::new(numeric_slots))
                        }
                    };
                    state.rows += 1;
                    for &(slot, col_idx) in &agg_cols {
                        if let Some(num) = super::aggregate_value_to_f64(&row.columns[col_idx]) {
                            state.sums[slot] += num;
                            state.counts[slot] += 1;
                        }
                    }
                    true
                });
                if let Some(err) = cancel_err {
                    return Err(err);
                }
                if let Some(err) = limit_err {
                    return Err(err);
                }
                if !bail && order_by.is_none() {
                    let records = map
                        .into_iter()
                        .map(|(k, s)| {
                            materialize_fast_record(k, &s, &outputs, &output_slots, &output_schema)
                        })
                        .collect();
                    return Ok(Some(make_result(records)));
                }
            }
        }
    }

    // When a tight `stream.executor.max_materialized_rows` ceiling is smaller
    // than the table size, yield to the streaming pushdown/generic executor so
    // group admission terminates immediately at `limit + 1` instead of scanning
    // all remaining rows in parallel first.
    if max_groups < manager.count() {
        return Ok(None);
    }

    let cancelled_flag = std::sync::atomic::AtomicBool::new(false);
    let cancel_ref = &cancel;
    let cancelled_ref = &cancelled_flag;
    let check_cancel = |scanned: &mut u32| -> bool {
        if !cancel_ref.is_active() {
            return false;
        }
        *scanned = scanned.wrapping_add(1);
        if (*scanned & 255) == 0
            && (cancelled_ref.load(std::sync::atomic::Ordering::Acquire)
                || cancel_ref.check().is_err())
        {
            cancelled_ref.store(true, std::sync::atomic::Ordering::Release);
            return true;
        }
        false
    };

    let mut groups: Vec<(SingleGroupKey, FastNumericGroupState)> = if use_radix {
        // Maor Kern L1/L2 cache-resident 2-stage radix-partitioned aggregation.
        let scattered = manager.scan_fold_parallel_mut(
            snapshot.as_ref(),
            RadixScatterAccumulator::new,
            |local, entity| {
                if local.unsupported_value || check_cancel(&mut local.scanned) {
                    local.unsupported_value = true;
                    return;
                }
                let Some(key) = group_accessor
                    .get_value(entity)
                    .and_then(|v| SingleGroupKey::from_value(v.as_ref()))
                else {
                    local.unsupported_value = true;
                    return;
                };
                let partition = (hasher.hash_val(&key) >> (64 - RADIX_AGG_BITS)) as usize;
                let mut vals = [0.0f64; INLINE_NUMERIC_SLOTS];
                let mut valid_mask = 0u8;
                for output in &outputs {
                    if let FastAggOutput::Sum { slot, accessor, .. }
                    | FastAggOutput::Avg { slot, accessor, .. } = output
                    {
                        if let Some(num) = accessor
                            .get_value(entity)
                            .and_then(|v| super::aggregate_value_to_f64(v.as_ref()))
                        {
                            vals[*slot] = num;
                            valid_mask |= 1u8 << *slot;
                        }
                    }
                }
                local.push(
                    partition,
                    RadixAggEntry {
                        key,
                        vals,
                        valid_mask,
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
        #[inline]
        fn fold_radix_partition(
            part_chunks: &[Vec<RadixAggEntry>],
            map: &mut crate::runtime::fast_hash::FastHashMap<SingleGroupKey, FastNumericGroupState>,
            numeric_slots: usize,
        ) -> bool {
            if part_chunks.iter().all(Vec::is_empty) {
                return false;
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
                        state.sums[slot] += entry.vals[slot];
                        state.counts[slot] += 1;
                        mask &= mask - 1;
                    }
                }
            }
            true
        }

        fn finish_partitions<T: Send>(
            partitions: &[Vec<Vec<RadixAggEntry>>],
            capacity: usize,
            hasher: crate::runtime::fast_hash::SeededFastBuildHasher,
            numeric_slots: usize,
            cancel: &crate::runtime::query_budget::QueryCancellationHandle,
            emit: impl Fn((SingleGroupKey, FastNumericGroupState)) -> T + Sync,
        ) -> RedDBResult<Vec<Vec<T>>> {
            super::radix_batches(partitions.len(), |range| {
                let mut map = crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(
                    capacity, hasher,
                );
                let mut out = Vec::new();
                for part_chunks in &partitions[range] {
                    if cancel.is_active() {
                        cancel.check()?;
                    }
                    if fold_radix_partition(part_chunks, &mut map, numeric_slots) {
                        out.extend(map.drain().map(&emit));
                    }
                }
                Ok(out)
            })
        }

        if order_by.is_none() {
            let batches = finish_partitions(
                &partitions,
                512,
                hasher,
                numeric_slots,
                &cancel,
                |(key, state)| {
                    materialize_fast_record(key, &state, &outputs, &output_slots, &output_schema)
                },
            )?;
            let total = batches.iter().map(Vec::len).sum();
            crate::runtime::materialization_limit::guard(db, "aggregation", total)?;
            let mut records = Vec::with_capacity(total);
            for mut batch in batches {
                records.append(&mut batch);
            }
            return Ok(Some(make_result(records)));
        }
        let batches = finish_partitions(
            &partitions,
            256,
            hasher,
            numeric_slots,
            &cancel,
            std::convert::identity,
        )?;
        let mut groups = Vec::with_capacity(batches.iter().map(Vec::len).sum());
        for mut batch in batches {
            groups.append(&mut batch);
        }
        groups
    } else {
        let acc = manager.scan_fold_parallel_mut(
            snapshot.as_ref(),
            || FastNumericGroupAccumulator {
                groups: crate::runtime::fast_hash::FastHashMap::with_hasher(hasher),
                unsupported_value: false,
                scanned: 0,
            },
            |local, entity| {
                if local.unsupported_value || check_cancel(&mut local.scanned) {
                    local.unsupported_value = true;
                    return;
                }
                let Some(key) = group_accessor
                    .get_value(entity)
                    .and_then(|v| SingleGroupKey::from_value(v.as_ref()))
                else {
                    local.unsupported_value = true;
                    return;
                };
                let group = local
                    .groups
                    .entry(key)
                    .or_insert_with(|| FastNumericGroupState::new(numeric_slots));
                group.rows += 1;

                for output in &outputs {
                    if let FastAggOutput::Sum { slot, accessor, .. }
                    | FastAggOutput::Avg { slot, accessor, .. } = output
                    {
                        if let Some(num) = accessor
                            .get_value(entity)
                            .and_then(|v| super::aggregate_value_to_f64(v.as_ref()))
                        {
                            group.add_slot(*slot, num);
                        }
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

    if let Some((ascending, nulls_first)) = order_by {
        groups.sort_by(|(left, _), (right, _)| {
            let ord = compare_single_group_key(left, right, nulls_first);
            if ascending {
                ord
            } else {
                ord.reverse()
            }
        });
    }

    crate::runtime::materialization_limit::guard(db, "aggregation", groups.len())?;

    let records = groups
        .into_iter()
        .map(|(k, s)| materialize_fast_record(k, &s, &outputs, &output_slots, &output_schema))
        .collect();
    Ok(Some(make_result(records)))
}

fn projection_matches_group_col(projection: &Projection, group_col: &str) -> bool {
    match projection {
        Projection::Column(name) => name == group_col,
        Projection::Alias(name, _) => name == group_col,
        Projection::Field(FieldRef::TableColumn { column, .. }, _) => column == group_col,
        _ => false,
    }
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

pub(crate) fn is_scalar_count_query(query: &TableQuery) -> bool {
    effective_table_group_by_exprs(query).is_empty()
        && matches!(effective_table_projections(query).as_slice(),
        [Projection::Function(name, args)] if base_function_name(name) == "COUNT" && projection_is_count_star(args))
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

fn fast_group_order_by(query: &TableQuery, group_col: &str) -> Option<Option<(bool, bool)>> {
    if query.order_by.is_empty() {
        return Some(None);
    }
    if query.order_by.len() != 1 {
        return None;
    }
    let clause = &query.order_by[0];
    if let Some(expr) = &clause.expr {
        match expr {
            Expr::Column { field, .. } if field_ref_name(field) == group_col => {}
            _ => return None,
        }
    }
    if field_ref_name(&clause.field) != group_col {
        return None;
    }
    Some(Some((clause.ascending, clause.nulls_first)))
}

fn compare_single_group_key(
    left: &SingleGroupKey,
    right: &SingleGroupKey,
    nulls_first: bool,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (left, right) {
        (SingleGroupKey::Null, SingleGroupKey::Null) => Ordering::Equal,
        (SingleGroupKey::Null, _) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (_, SingleGroupKey::Null) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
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

#[cfg(test)]
mod parallel_group_by_tests {
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;

    fn mk_runtime() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime")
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
        let mut out: Vec<_> = r
            .result
            .records
            .iter()
            .filter_map(|rec| {
                let Value::Text(city) = rec.get("city")? else {
                    return None;
                };
                let cnt = match rec
                    .get("COUNT")
                    .or_else(|| rec.get("COUNT(*)"))
                    .or_else(|| rec.get("count"))?
                {
                    Value::UnsignedInteger(n) => *n,
                    Value::Integer(n) => *n as u64,
                    _ => return None,
                };
                Some((city.to_string(), cnt))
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
        assert!(counts.iter().all(|(_, n)| *n == 100));
    }

    #[test]
    fn single_col_count_many_cities() {
        let rt = mk_runtime();
        seed_cities(&rt, 1000, &["A", "B", "C", "D", "E"]);
        let counts = count_by_city(&rt);
        assert_eq!(counts.len(), 5);
        assert!(counts.iter().all(|(_, n)| *n == 200));
    }

    #[test]
    fn single_col_count_single_group() {
        let rt = mk_runtime();
        seed_cities(&rt, 50, &["NYC"]);
        assert_eq!(count_by_city(&rt), vec![("NYC".to_string(), 50)]);
    }

    #[test]
    fn single_col_count_avg_sum_ordered_by_group_col() {
        let rt = mk_runtime();
        for sql in [
            "CREATE TABLE users (id INT, city TEXT, age INT, score INT)",
            "INSERT INTO users (id, city, age, score) VALUES (1, 'NYC', 20, 10), (2, 'LA', 40, 5), (3, 'NYC', 30, 30), (4, 'LA', 20, 15)",
        ] {
            rt.execute_query(sql).unwrap();
        }
        let r = rt.execute_query("SELECT city, COUNT(*) AS cnt, AVG(age) AS avg_age, SUM(score) AS sum_score FROM users GROUP BY city ORDER BY city").expect("group fast path");
        assert_eq!(
            r.result.columns,
            vec!["city", "cnt", "avg_age", "sum_score"]
        );
        assert_eq!(r.result.records.len(), 2);
        for (rec, (city, cnt, avg, sum)) in r
            .result
            .records
            .iter()
            .zip([("LA", 2.0, 30.0, 20.0), ("NYC", 2.0, 25.0, 40.0)])
        {
            assert_eq!(rec.get("city"), Some(&Value::text(city)));
            assert_eq!(number(rec.get("cnt").unwrap()), cnt);
            assert_eq!(number(rec.get("avg_age").unwrap()), avg);
            assert_eq!(number(rec.get("sum_score").unwrap()), sum);
        }
    }

    #[test]
    fn single_col_count_empty_table() {
        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE users (id INT, city TEXT)")
            .unwrap();
        assert_eq!(
            rt.execute_query("SELECT city, COUNT(*) FROM users GROUP BY city")
                .unwrap()
                .result
                .records
                .len(),
            0
        );
    }

    #[test]
    fn fallback_when_where_clause_present() {
        let rt = mk_runtime();
        seed_cities(&rt, 300, &["NYC", "LA", "CHI"]);
        let r = rt
            .execute_query("SELECT city, COUNT(*) FROM users WHERE age > 40 GROUP BY city")
            .expect("with WHERE");
        let total: u64 = r
            .result
            .records
            .iter()
            .filter_map(|rec| {
                rec.iter_fields().find_map(|(k, v)| {
                    if k.as_ref() == "city" {
                        return None;
                    }
                    match v {
                        Value::UnsignedInteger(n) => Some(*n),
                        Value::Integer(n) => Some(*n as u64),
                        _ => None,
                    }
                })
            })
            .sum();
        assert!(!r.result.records.is_empty() && total > 0);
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
    const LEGACY_SUM_QUERY: &str =
        "SELECT bucket, SUM(value) FROM samples GROUP BY bucket HAVING COUNT(*) > 0";
    const LEGACY_AVG_QUERY: &str =
        "SELECT bucket, AVG(value) FROM samples GROUP BY bucket HAVING COUNT(*) > 0";

    fn runtime_with_table(value_type: &str) -> RedDBRuntime {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query(&format!(
            "CREATE TABLE samples (bucket TEXT, value {value_type})"
        ))
        .expect("table");
        rt
    }

    fn insert(rt: &RedDBRuntime, bucket: &str, value: Value) {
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
        rt.db().store().insert("samples", entity).expect("insert");
    }

    fn aggregate_rows(rt: &RedDBRuntime, query: &str) -> Vec<(String, f64)> {
        let res = rt.execute_query(query).expect(query);
        let col = res
            .result
            .columns
            .iter()
            .find(|c| c.as_str() != "bucket")
            .expect("agg col")
            .clone();
        let mut rows: Vec<_> = res
            .result
            .records
            .iter()
            .map(|rec| {
                let Value::Text(b) = rec.get("bucket").expect("bucket") else {
                    panic!("bucket text")
                };
                (b.to_string(), number(rec.get(&col).expect("agg")))
            })
            .collect();
        rows.sort_by(|l, r| l.0.cmp(&r.0));
        rows
    }

    fn number(value: &Value) -> f64 {
        match value {
            Value::Integer(v) => *v as f64,
            Value::UnsignedInteger(v) => *v as f64,
            Value::BigInt(v) => *v as f64,
            Value::Float(v) => *v,
            other => panic!("expected numeric aggregate, got {other:?}"),
        }
    }

    #[test]
    fn shared_group_bindings_preserve_aliases_and_output_columns() {
        let rt = runtime_with_table("INTEGER");
        for (b, v) in [("red", -10), ("red", 10), ("blue", 20)] {
            insert(&rt, b, Value::Integer(v));
        }
        let grouped = rt.execute_query("SELECT bucket AS tenant, SUM(value) AS amount FROM samples GROUP BY TENANT HAVING COUNT(*) > 0 ORDER BY tenant ASC").expect("alias");
        assert_eq!(grouped.result.columns, ["tenant", "amount"]);
        assert_eq!(grouped.result.records.len(), 2);
        for (rec, (t, amt)) in grouped
            .result
            .records
            .iter()
            .zip([("blue", 20.0), ("red", 0.0)])
        {
            assert_eq!(rec.get("tenant"), Some(&Value::text(t)));
            assert_eq!(rec.get("bucket"), Some(&Value::text(t)));
            assert_eq!(number(rec.get("amount").unwrap()), amt);
        }
        let grouped = rt.execute_query("SELECT SUM(value) AS amount, bucket AS tenant, ABS(value) AS magnitude FROM samples GROUP BY tenant, magnitude HAVING COUNT(*) > 0 ORDER BY tenant ASC").expect("fn alias");
        assert_eq!(grouped.result.columns, ["tenant", "magnitude", "amount"]);
        assert_eq!(grouped.result.records.len(), 2);
        for (rec, (t, mag, amt)) in grouped
            .result
            .records
            .iter()
            .zip([("blue", 20.0, 20.0), ("red", 10.0, 0.0)])
        {
            assert_eq!(rec.get("tenant"), Some(&Value::text(t)));
            assert_eq!(number(rec.get("magnitude").unwrap()), mag);
            assert_eq!(number(rec.get("amount").unwrap()), amt);
        }
        let err = rt.execute_query("SELECT bucket AS tenant, SUM(value) FROM samples AS s GROUP BY s.tenant HAVING COUNT(*) > 0").expect_err("qualified alias");
        assert!(err.to_string().contains("must appear in GROUP BY"));
    }

    #[test]
    fn shared_shape_validation_retains_native_h3_admission() {
        let rt = runtime_with_table("BIGINT");
        for sql in [
            "SELECT H3_PARENT(bucket, 16) AS cell, COUNT(*) FROM samples GROUP BY cell",
            "SELECT COUNT(*) FROM samples GROUP BY H3_PARENT(bucket, 16)",
        ] {
            assert!(rt
                .execute_query(sql)
                .expect_err(sql)
                .to_string()
                .contains("H3_PARENT H3 resolution 16 is invalid"));
        }
    }

    #[test]
    fn hidden_aggregate_parameters_and_visible_aliases_do_not_collide() {
        let rt = runtime_with_table("BIGINT");
        for (b, vals) in [("red", [10, 10, 20, 90]), ("blue", [10, 10, 50, 60])] {
            for v in vals {
                insert(&rt, b, Value::BigInt(v));
            }
        }
        for (sql, col) in [
            ("SELECT bucket, COUNT(*) AS n FROM samples GROUP BY bucket HAVING PERCENTILE(value, 0.25) = 10 ORDER BY PERCENTILE(value, 0.75) DESC, bucket ASC LIMIT 1 OFFSET 1", "n"),
            (r#"SELECT bucket, COUNT(*) AS "sum(value)" FROM samples GROUP BY bucket HAVING SUM(value) >= 15 ORDER BY SUM(value) DESC, bucket ASC LIMIT 1 OFFSET 1"#, "sum(value)"),
        ] {
            let res = rt.execute_query(sql).expect(sql);
            assert_eq!(res.result.columns, vec!["bucket", col]);
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(res.result.records[0].get("bucket"), Some(&Value::text("red")));
            assert_eq!(number(res.result.records[0].get(col).unwrap()), 4.0);
        }
    }

    #[test]
    fn shared_result_phase_preserves_empty_aggregates_and_wide_pages() {
        let rt = runtime_with_table("BIGINT");
        for (b, v) in [("red", 10), ("red", 20), ("blue", 5), ("blue", 10)] {
            insert(&rt, b, Value::BigInt(v));
        }
        for limit in [1u64 << 32, (1u64 << 32) + 1, i64::MAX as u64] {
            let res = rt.execute_query(&format!("SELECT bucket, SUM(value) AS amount FROM samples GROUP BY bucket HAVING MAX(value) > 0 ORDER BY SUM(value) DESC LIMIT {limit}")).expect("wide page");
            assert_eq!(res.result.columns, vec!["bucket", "amount"]);
            assert_eq!(res.result.records.len(), 2);
            assert_eq!(
                res.result.records[0].get("bucket"),
                Some(&Value::text("red"))
            );
        }
        assert!(rt.execute_query("SELECT bucket, SUM(value) AS amount FROM samples GROUP BY bucket HAVING MAX(value) > 0 ORDER BY SUM(value) DESC LIMIT 1 OFFSET 4294967296").expect("wide offset").result.records.is_empty());
        let empty = rt.execute_query("SELECT COUNT(*) AS n, SUM(value) AS amount, MEDIAN(value) AS middle FROM samples WHERE value > 1000").expect("empty scalar");
        assert_eq!(empty.result.records.len(), 1);
        assert_eq!(number(empty.result.records[0].get("n").unwrap()), 0.0);
        assert_eq!(empty.result.records[0].get("amount"), Some(&Value::Null));
        assert_eq!(empty.result.records[0].get("middle"), Some(&Value::Null));
        assert!(rt.execute_query("SELECT bucket, COUNT(*) AS n FROM samples WHERE value > 1000 GROUP BY bucket HAVING MAX(value) > 0").expect("empty grouped").result.records.is_empty());
    }

    #[test]
    fn shared_planning_reuses_aliases_and_hidden_aggregates() {
        let rt = runtime_with_table("BIGINT");
        for (b, v) in [("red", 10), ("red", 20), ("blue", 5), ("blue", 10)] {
            insert(&rt, b, Value::BigInt(v));
        }
        let vis = rt.execute_query("SELECT bucket, SUM(value) AS amount FROM samples GROUP BY bucket HAVING SUM(value) >= 10 ORDER BY SUM(value) DESC, bucket ASC").expect("visible");
        assert_eq!(vis.result.columns, vec!["bucket", "amount"]);
        assert_eq!(vis.result.records.len(), 2);
        for (rec, (b, amt)) in vis
            .result
            .records
            .iter()
            .zip([("red", 30.0), ("blue", 15.0)])
        {
            assert_eq!(rec.get("bucket"), Some(&Value::text(b)));
            assert_eq!(number(rec.get("amount").unwrap()), amt);
        }
        let hid = rt.execute_query("SELECT bucket, COUNT(*) AS n FROM samples GROUP BY bucket HAVING SUM(value) >= 10 ORDER BY SUM(value) DESC, bucket ASC LIMIT 1 OFFSET 1").expect("hidden");
        assert_eq!(hid.result.columns, vec!["bucket", "n"]);
        assert_eq!(hid.result.records.len(), 1);
        assert_eq!(
            hid.result.records[0].get("bucket"),
            Some(&Value::text("blue"))
        );
        assert_eq!(number(hid.result.records[0].get("n").unwrap()), 2.0);
    }

    #[test]
    fn shared_numeric_slots_accumulate_each_row_once() {
        let rt = runtime_with_table("BIGINT");
        for v in [10, 20] {
            insert(&rt, "all", Value::BigInt(v));
        }
        for sel in [
            "SUM(value) AS total, AVG(value) AS mean, VARIANCE(value) AS variance, STDDEV(value) AS deviation",
            "STDDEV(value) AS deviation, VARIANCE(value) AS variance, AVG(value) AS mean, SUM(value) AS total",
        ] {
            let res = rt.execute_query(&format!("SELECT bucket, {sel} FROM samples GROUP BY bucket HAVING COUNT(*) > 0")).expect("slots");
            assert_eq!(res.result.records.len(), 1);
            for (name, exp) in [("total", 30.0), ("mean", 15.0), ("variance", 25.0), ("deviation", 5.0)] {
                assert_eq!(number(res.result.records[0].get(name).unwrap()), exp);
            }
        }
    }

    #[test]
    fn sum_and_avg_bigint_agree_on_planner_and_legacy_routes() {
        let rt = runtime_with_table("BIGINT");
        for v in [10, 20] {
            insert(&rt, "all", Value::BigInt(v));
        }
        assert_eq!(
            aggregate_rows(&rt, PLANNER_SUM_QUERY),
            vec![("all".into(), 30.0)]
        );
        assert_eq!(
            aggregate_rows(&rt, LEGACY_SUM_QUERY),
            vec![("all".into(), 30.0)]
        );
        assert_eq!(
            aggregate_rows(&rt, PLANNER_AVG_QUERY),
            vec![("all".into(), 15.0)]
        );
        assert_eq!(
            aggregate_rows(&rt, LEGACY_AVG_QUERY),
            vec![("all".into(), 15.0)]
        );
    }

    #[test]
    fn sum_boolean_counts_true_values_on_planner_and_legacy_routes() {
        let rt = runtime_with_table("BOOLEAN");
        for v in [true, false, true] {
            insert(&rt, "all", Value::Boolean(v));
        }
        assert_eq!(aggregate_rows(&rt, PLANNER_SUM_QUERY)[0].1, 2.0);
        assert_eq!(aggregate_rows(&rt, LEGACY_SUM_QUERY)[0].1, 2.0);
    }

    #[test]
    fn nonfinite_float_propagates_on_planner_and_legacy_routes() {
        let rt = runtime_with_table("FLOAT");
        for (b, v) in [
            ("infinity", 1.0),
            ("infinity", f64::INFINITY),
            ("nan", 1.0),
            ("nan", f64::NAN),
        ] {
            insert(&rt, b, Value::Float(v));
        }
        for q in [PLANNER_SUM_QUERY, LEGACY_SUM_QUERY] {
            let rows = aggregate_rows(&rt, q);
            assert_eq!(rows[0], ("infinity".into(), f64::INFINITY));
            assert_eq!(rows[1].0, "nan");
            assert!(rows[1].1.is_nan());
        }
    }
}

/// Issue #769 (S10) — `stream.executor.max_materialized_rows` ceiling on aggregating/sorting/windowing executors.
#[cfg(test)]
mod materialization_limit_tests {
    use crate::api::RedDBError;
    use crate::{RedDBOptions, RedDBRuntime};

    const AGG_SQL: &str = "SELECT COUNT(*), city FROM big_table GROUP BY city";
    const SORT_SQL: &str = "SELECT * FROM big_table ORDER BY name";
    const WIN_SQL: &str = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM big_table";

    fn seeded(distinct: usize, limit: Option<u64>) -> RedDBRuntime {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        rt.execute_query("CREATE TABLE big_table (id INT, name TEXT, city TEXT)")
            .unwrap();
        for i in 0..distinct {
            rt.execute_query(&format!(
                "INSERT INTO big_table (id, name, city) VALUES ({i}, 'n{i}', 'c{i}')"
            ))
            .unwrap();
        }
        if let Some(lim) = limit {
            set_limit(&rt, lim);
        }
        rt
    }

    fn set_limit(rt: &RedDBRuntime, limit: u64) {
        rt.execute_query(&format!(
            "SET CONFIG stream.executor.max_materialized_rows = {limit}"
        ))
        .expect("set config");
    }

    fn assert_over_limit(sql: &str, expected_exec: &str) {
        let rt = seeded(25, Some(10));
        match rt.execute_query(sql).expect_err(sql) {
            RedDBError::MaterializationLimitExceeded {
                executor,
                limit,
                current,
            } => {
                assert_eq!(executor, expected_exec);
                assert_eq!(limit, 10);
                assert!(current > 10, "current ({current}) should exceed 10");
            }
            other => panic!("expected MaterializationLimitExceeded, got {other:?}"),
        }
    }

    #[test]
    fn aggregation_over_limit_terminates_with_named_error() {
        assert_over_limit(AGG_SQL, "aggregation");
    }

    #[test]
    fn sort_over_limit_terminates_with_named_error() {
        assert_over_limit(SORT_SQL, "sort");
    }

    #[test]
    fn aggregation_within_limit_returns_full_result() {
        assert_eq!(
            seeded(25, Some(1000))
                .execute_query(AGG_SQL)
                .expect("ok")
                .result
                .records
                .len(),
            25
        );
    }

    #[test]
    fn sort_within_limit_returns_full_result() {
        assert_eq!(
            seeded(25, Some(1000))
                .execute_query(SORT_SQL)
                .expect("ok")
                .result
                .records
                .len(),
            25
        );
    }

    #[test]
    fn default_ceiling_leaves_small_queries_untouched() {
        let rt = seeded(25, None);
        assert_eq!(
            rt.execute_query(AGG_SQL).expect("agg").result.records.len(),
            25
        );
        assert_eq!(
            rt.execute_query(SORT_SQL)
                .expect("sort")
                .result
                .records
                .len(),
            25
        );
    }

    #[test]
    fn window_over_limit_terminates_with_named_error() {
        assert_over_limit(WIN_SQL, "window");
    }

    #[test]
    fn window_within_limit_returns_full_result() {
        assert_eq!(
            seeded(25, Some(1000))
                .execute_query(WIN_SQL)
                .expect("ok")
                .result
                .records
                .len(),
            25
        );
    }

    #[test]
    fn config_hot_reload_affects_new_queries_only() {
        let rt = seeded(25, Some(5));
        assert!(matches!(
            rt.execute_query(AGG_SQL),
            Err(RedDBError::MaterializationLimitExceeded { .. })
        ));
        set_limit(&rt, 1000);
        assert_eq!(
            rt.execute_query(AGG_SQL)
                .expect("raised ceiling")
                .result
                .records
                .len(),
            25
        );
    }
}

#[cfg(test)]
mod shared_kernel_spill_tests {
    use super::*;
    use crate::storage::query::executors::agg_spill::{Mergeable, SpillCodec, SpillDecodeBudget};

    #[test]
    fn native_spill_prefixes_do_not_treat_truncation_as_clean_eof() {
        assert!(AggregateGroupKey::decode(&mut &[][..])
            .expect("EOF")
            .is_none());
        assert!(AggregateGroup::decode(&mut &[][..]).expect("EOF").is_none());
        for len in 1..4 {
            assert!(AggregateGroupKey::decode(&mut &vec![0_u8; len][..]).is_err());
            assert!(AggregateGroup::decode(&mut &vec![0_u8; len][..]).is_err());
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
        .map(|n| Projection::Function(n.into(), vec![Projection::Column("value".into())]));
        let plan = CompiledAggPlan::compile(&projections).expect("plan");
        let group = |values: &[Value]| {
            let mut state = SlottedAggState::new(&plan);
            for v in values {
                state.count += 1;
                for slot in &plan.proj_slots {
                    state.accumulate(&NativeAggregateHost, slot, v.clone());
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
        let mut encoded = Vec::new();
        group(&source[..2]).encode(&mut encoded).expect("encode");
        let mut input = encoded.as_slice();
        let mut decoded = AggregateGroup::decode(&mut input)
            .expect("decode")
            .expect("group");
        assert!(input.is_empty());
        decoded.merge(group(&source[2..]));
        assert_eq!(decoded.group_values, expected.group_values);
        assert_eq!(decoded.state.count, expected.state.count);
        for p in &projections {
            assert_eq!(
                reddb_engine::query::runtime::aggregation::aggregate_projection_result_with_host(
                    &NativeAggregateHost,
                    p,
                    &decoded.state,
                    &plan
                ),
                reddb_engine::query::runtime::aggregation::aggregate_projection_result_with_host(
                    &NativeAggregateHost,
                    p,
                    &expected.state,
                    &plan
                )
            );
        }
    }

    #[test]
    fn sum_distinct_spill_charges_the_root_node_for_a_single_value() {
        let proj = Projection::Function("SUM_DISTINCT".into(), vec![Projection::column("n")]);
        let plan = CompiledAggPlan::compile(&[proj]).expect("plan");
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
        group.encode(&mut encoded).expect("encode");
        let small = 8 * std::mem::size_of::<reddb_types::CanonicalKey>();
        assert!(encoded.len() < small);
        assert!(AggregateGroup::decode_with_budget(
            &mut encoded.as_slice(),
            &mut SpillDecodeBudget::new(small)
        )
        .is_err());
        let decoded = AggregateGroup::decode_with_budget(
            &mut encoded.as_slice(),
            &mut SpillDecodeBudget::new(4096),
        )
        .expect("decode")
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
        let dir = tempfile::tempdir().expect("spill dir");
        let plan = CompiledAggPlan::compile(&[]).expect("plan");
        let group = AggregateGroup {
            group_values: values,
            state: SlottedAggState::new(&plan),
        };
        let mut agg =
            SpilledHashAgg::<AggregateGroupKey, AggregateGroup>::new(dir.path(), limit, 1);
        agg.accumulate(Vec::new(), group)
            .map_err(|e| e.to_string())?;
        agg.spill_partition().map_err(|e| e.to_string())?;
        assert!(agg.total_spilled_bytes < 1024);
        let mut res = agg.drain().map_err(|e| e.to_string())?;
        assert_eq!(res.len(), 1);
        Ok(res.remove(&Vec::new()).expect("key").group_values)
    }

    #[test]
    fn spill_decode_respects_expanded_state_allocation_limit() {
        let values = vec![Value::Array(vec![Value::text("x".repeat(32 * 1024))])];
        let err = drain_values(values.clone(), 4096).expect_err("denied");
        assert!(err.contains("limit"));
        assert_eq!(
            drain_values(values.clone(), 128 * 1024).expect("admitted"),
            values
        );
    }

    #[test]
    fn spill_decode_shares_the_allocation_allowance_across_state_values() {
        let value = Value::Array(vec![Value::Blob(vec![b'x'; 2400])]);
        assert_eq!(
            drain_values(vec![value.clone()], 4096).expect("fits"),
            vec![value.clone()]
        );
        let values = vec![value.clone(), value.clone(), value];
        assert!(drain_values(values.clone(), 4096).is_err());
        assert_eq!(
            drain_values(values.clone(), 128 * 1024).expect("admitted"),
            values
        );
    }

    #[test]
    fn spill_decode_shares_the_allowance_between_key_and_state() {
        let key = vec![GroupKeyPart::Rendered("k".repeat(1500))];
        let values = vec![Value::Array(vec![Value::Blob(vec![b'x'; 2400])])];
        let plan = CompiledAggPlan::compile(&[]).expect("plan");
        let group = AggregateGroup {
            group_values: values.clone(),
            state: SlottedAggState::new(&plan),
        };
        let mut key_bytes = Vec::new();
        key.encode(&mut key_bytes).expect("key");
        AggregateGroupKey::decode_with_budget(
            &mut key_bytes.as_slice(),
            &mut SpillDecodeBudget::new(4096),
        )
        .expect("key fits");
        assert_eq!(
            drain_values(values.clone(), 4096).expect("state fits"),
            values
        );
        for limit in [4096, 128 * 1024] {
            let dir = tempfile::tempdir().expect("spill dir");
            let mut agg = SpilledHashAgg::new(dir.path(), limit, 1);
            agg.accumulate(key.clone(), group.clone()).expect("acc");
            agg.spill_partition().expect("spill");
            assert!(agg.total_spilled_bytes < limit as u64);
            match agg.drain() {
                Err(e) if limit == 4096 => assert!(e.to_string().contains("limit"), "{e}"),
                Ok(mut g) if limit > 4096 => {
                    assert_eq!(g.remove(&key).expect("key").group_values, values)
                }
                _ => panic!("key and state must share decode allowance"),
            }
        }
    }

    #[test]
    fn hostile_vector_lengths_fail_admission_before_allocation_or_body_reads() {
        let prefix = 100_000_u32.to_le_bytes();
        let mut budget = SpillDecodeBudget::new(4096);
        assert!(
            AggregateGroupKey::decode_with_budget(&mut &prefix[..], &mut budget)
                .map(|_| ())
                .expect_err("key")
                .to_string()
                .contains("allocation limit")
        );
        assert!(
            AggregateGroup::decode_with_budget(&mut &prefix[..], &mut budget)
                .map(|_| ())
                .expect_err("group")
                .to_string()
                .contains("allocation limit")
        );
        let mut state = Vec::from(0_u32.to_le_bytes());
        state.extend_from_slice(&0_u64.to_le_bytes());
        state.extend_from_slice(&prefix);
        assert!(
            AggregateGroup::decode_with_budget(&mut state.as_slice(), &mut budget)
                .map(|_| ())
                .expect_err("nested")
                .to_string()
                .contains("allocation limit")
        );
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
        assert!(AggregateGroup::decode(&mut bytes.as_slice())
            .map(|_| ())
            .expect_err("trailing")
            .to_string()
            .contains("trailing bytes"));
        let mut unknown = Vec::from(1_u32.to_le_bytes());
        unknown.push(254);
        assert!(AggregateGroup::decode(&mut unknown.as_slice())
            .map(|_| ())
            .expect_err("tag")
            .to_string()
            .contains("unknown spill value tag"));
    }

    #[test]
    fn spill_decode_shares_the_allowance_across_every_group_in_a_batch() {
        let proj =
            Projection::Function("ARRAY_AGG".into(), vec![Projection::Column("value".into())]);
        let plan = CompiledAggPlan::compile(std::slice::from_ref(&proj)).expect("plan");
        let value = Value::Array(vec![Value::Blob(vec![b'x'; 2400])]);
        for limit in [4096, 128 * 1024] {
            let dir = tempfile::tempdir().expect("spill dir");
            let mut agg = SpilledHashAgg::new(dir.path(), limit, 1);
            for idx in 0..3 {
                let mut state = SlottedAggState::new(&plan);
                state.count = 1;
                for slot in &plan.proj_slots {
                    state.accumulate(&NativeAggregateHost, slot, value.clone());
                }
                let group = AggregateGroup {
                    group_values: vec![Value::Integer(idx)],
                    state,
                };
                let mut enc = Vec::new();
                group.encode(&mut enc).expect("encode");
                AggregateGroup::decode_with_budget(
                    &mut enc.as_slice(),
                    &mut SpillDecodeBudget::new(4096),
                )
                .map(|_| ())
                .expect("fits individually");
                agg.accumulate(build_aggregate_group_key(&group.group_values), group)
                    .expect("acc");
            }
            agg.spill_partition().expect("spill");
            assert_eq!(agg.spilled_batch_count(), 1);
            assert!(agg.total_spilled_bytes < 1024);
            match agg.drain() {
                Err(e) if limit == 4096 => assert!(e.to_string().contains("limit"), "{e}"),
                Ok(groups) if limit > 4096 => {
                    assert_eq!(groups.len(), 3);
                    for idx in 0..3 {
                        let g = &groups[&build_aggregate_group_key(&[Value::Integer(idx)])];
                        let (_, res) = reddb_engine::query::runtime::aggregation::aggregate_projection_result_with_host(&NativeAggregateHost, &proj, &g.state, &plan).expect("res");
                        assert_eq!(res, Value::Array(vec![value.clone()]));
                        assert_eq!(g.group_values, vec![Value::Integer(idx)]);
                    }
                }
                _ => panic!("batch allocation allowance"),
            }
            assert_eq!(std::fs::read_dir(dir.path()).expect("dir").count(), 0);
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
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("fixture");
        rt.execute_query("CREATE TABLE grouped_rows (cohort INTEGER, amount INTEGER)")
            .expect("schema");
        let fields = vec!["cohort".to_string(), "amount".to_string()];
        rt.db()
            .store()
            .bulk_insert(
                "grouped_rows",
                (0..8192)
                    .map(|_| {
                        let mut e =
                            UnifiedEntity::table_row(EntityId::new(0), "grouped_rows", 0, vec![]);
                        e.data =
                            EntityData::Row(crate::storage::unified::entity::RowData::with_names(
                                vec![Value::Integer(1), Value::Integer(2)],
                                fields.clone(),
                            ));
                        e
                    })
                    .collect(),
            )
            .expect("rows");
        rt
    }

    #[test]
    fn grouped_sql_shares_output_schema_and_preserves_nullable_slots() {
        let rt = RedDBRuntime::in_memory().expect("rt");
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE events (g INTEGER, v INTEGER)",
            "INSERT INTO events (g, v) VALUES (NULL, NULL), (7, 3), (7, NULL)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let out = rt
            .execute_query("SELECT g, COUNT(*), COUNT(v), SUM(v) FROM events GROUP BY g")
            .expect("sql")
            .result;
        assert_eq!(out.columns, ["g", "COUNT(*)", "COUNT(v)", "SUM(v)"]);
        assert_eq!(out.records.len(), 2);
        let null = out
            .records
            .iter()
            .find(|r| r.get("g") == Some(&Value::Null))
            .unwrap();
        let seven = out
            .records
            .iter()
            .find(|r| r.get("g") == Some(&Value::Integer(7)))
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(
            null.columnar_schema().unwrap(),
            seven.columnar_schema().unwrap()
        ));
        for (row, cnt, nn, sum) in [(null, 1, 0, Value::Null), (seven, 2, 1, Value::Integer(3))] {
            assert_eq!(row.get("COUNT(*)"), Some(&Value::Integer(cnt)));
            assert_eq!(row.get("COUNT(v)"), Some(&Value::Integer(nn)));
            assert_eq!(row.get("SUM(v)"), Some(&sum));
        }
    }

    #[test]
    fn count_star_between_column_aggregates_keeps_their_inputs_aligned() {
        let rt = RedDBRuntime::in_memory().expect("rt");
        for sql in [
            "CREATE TABLE events (g INTEGER, amount INTEGER, stamp INTEGER)",
            "INSERT INTO events (g, amount, stamp) VALUES (4, 7, NULL), (4, 12, 1)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let res = rt
            .execute_query("SELECT g, SUM(amount), COUNT(*), COUNT(stamp) FROM events GROUP BY g")
            .expect("sql")
            .result;
        assert_eq!(res.records.len(), 1);
        let row = &res.records[0];
        assert_eq!(row.get("SUM(amount)"), Some(&Value::Integer(19)));
        assert_eq!(row.get("COUNT(*)"), Some(&Value::Integer(2)));
        assert_eq!(row.get("COUNT(stamp)"), Some(&Value::Integer(1)));
    }

    #[test]
    fn aggregate_output_keeps_last_value_for_colliding_column_names() {
        let rt = RedDBRuntime::in_memory().expect("rt");
        for sql in [
            r#"CREATE TABLE events ("COUNT(*)" INTEGER)"#,
            r#"INSERT INTO events ("COUNT(*)") VALUES (7), (7)"#,
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let res = rt
            .execute_query(r#"SELECT "COUNT(*)", COUNT(*) FROM events GROUP BY "COUNT(*)""#)
            .expect("sql")
            .result;
        assert_eq!(res.columns, ["COUNT(*)", "COUNT(*)"]);
        assert_eq!(res.records.len(), 1);
        assert_eq!(res.records[0].get("COUNT(*)"), Some(&Value::Integer(2)));
    }

    #[test]
    fn group_by_one_group_does_not_buffer_every_input_row() {
        let rt = grouped_runtime();
        rt.execute_query("SET CONFIG stream.executor.max_materialized_rows = 1")
            .expect("cfg");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("cfg");
        let (res, alloc) = measure_allocations(|| {
            rt.execute_query(
                "SELECT cohort, COUNT(*), SUM(amount) FROM grouped_rows GROUP BY cohort",
            )
        });
        let res = res.expect("streamed");
        assert_eq!(res.result.records.len(), 1);
        assert_eq!(
            res.result.records[0].get("COUNT(*)"),
            Some(&Value::Integer(8192))
        );
        assert_eq!(
            res.result.records[0].get("SUM(amount)"),
            Some(&Value::Integer(16384))
        );
        assert!(alloc.largest_allocation_bytes <= 64 * 1024, "{alloc:?}");
    }

    #[test]
    fn group_by_rejects_next_group_before_scanning_remaining_rows() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
        rt.execute_query("CREATE TABLE grouped_many (cohort INTEGER)")
            .expect("schema");
        for id in 0..25 {
            rt.execute_query(&format!("INSERT INTO grouped_many (cohort) VALUES ({id})"))
                .expect("row");
        }
        rt.execute_query("SET CONFIG stream.executor.max_materialized_rows = 10")
            .expect("cfg");
        match rt
            .execute_query("SELECT cohort, COUNT(*) FROM grouped_many GROUP BY cohort")
            .expect_err("limit")
        {
            crate::RedDBError::MaterializationLimitExceeded {
                executor,
                limit,
                current,
            } => {
                assert_eq!((executor, limit, current), ("aggregation", 10, 11));
            }
            other => panic!("expected materialization limit, got {other:?}"),
        }
    }

    #[test]
    fn an_absent_integer_still_charges_the_filtered_count_scan() {
        let rt = grouped_runtime();
        let budget = crate::runtime::function_budget::Scope::enter(256, 10_000).expect("budget");
        let sql = "SELECT COUNT(*) AS n FROM grouped_rows WHERE cohort=99999";
        assert!(rt
            .execute_query(sql)
            .expect_err("charge")
            .to_string()
            .contains("work_max"));
        drop(budget);
        assert_eq!(
            rt.execute_query(sql).expect("ok").result.records[0].get("n"),
            Some(&Value::Integer(0))
        );
    }

    #[test]
    fn interrupted_group_scan_does_not_return_or_cache_partial_aggregates() {
        let rt = grouped_runtime();
        let sql = "SELECT cohort, COUNT(*) FROM grouped_rows GROUP BY cohort";
        {
            let _budget =
                crate::runtime::function_budget::Scope::enter(256, 10_000).expect("budget");
            assert!(rt
                .execute_query(sql)
                .expect_err("abort")
                .to_string()
                .contains("work_max"));
        }
        let res = rt.execute_query(sql).expect("retry");
        assert_eq!(res.result.records.len(), 1);
        assert_eq!(
            res.result.records[0].get("COUNT(*)"),
            Some(&Value::Integer(8192))
        );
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

    fn exec(rt: &RedDBRuntime, sql: &str) -> crate::RuntimeQueryResult {
        rt.execute_query(sql).expect(sql)
    }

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

    fn load(rt: &RedDBRuntime, rows: &[Row]) {
        for q in [
            "CREATE TABLE ledger (id TEXT PRIMARY KEY, environment TEXT, organization_id TEXT, occurred_at TEXT, item TEXT, amount INTEGER)",
            "CREATE INDEX ledger_period ON ledger (environment, organization_id, occurred_at)",
            "CREATE INDEX ledger_item ON ledger (item) USING HASH",
        ] { exec(rt, q); }
        for batch in rows.chunks(250) {
            let vals = batch
                .iter()
                .map(|r| {
                    format!(
                        "('{}','stg','{}','{}','{}',{})",
                        r.id, r.organization, r.occurred_at, r.item, r.amount
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            exec(rt, &format!("INSERT INTO ledger (id, environment, organization_id, occurred_at, item, amount) VALUES {vals}"));
        }
    }

    fn integer(rec: &UnifiedRecord, alias: &str, expr: &str) -> Option<i64> {
        match rec.get(alias).or_else(|| rec.get(expr))? {
            Value::Integer(n) => Some(*n),
            Value::UnsignedInteger(n) => Some(*n as i64),
            Value::BigInt(n) => Some(*n),
            Value::Float(n) => Some(*n as i64),
            Value::Null => None,
            other => panic!("{alias}: expected number, got {other:?}"),
        }
    }

    fn text(rec: &UnifiedRecord, alias: &str, expr: &str) -> Option<String> {
        match rec.get(alias).or_else(|| rec.get(expr))? {
            Value::Text(t) => Some(t.to_string()),
            Value::Null => None,
            other => panic!("{alias}: expected text, got {other:?}"),
        }
    }

    fn check(rt: &RedDBRuntime, rows: &[Row], org: &str, from: &str, to: &str) {
        let within: Vec<_> = rows
            .iter()
            .filter(|r| {
                r.organization == org
                    && r.occurred_at.as_str() >= from
                    && r.occurred_at.as_str() < to
            })
            .collect();
        let filter = format!("environment = 'stg' AND organization_id = '{org}' AND occurred_at >= '{from}' AND occurred_at < '{to}'");
        let res = exec(rt, &format!("SELECT COUNT(*) AS n, SUM(amount) AS total, MIN(occurred_at) AS first_at, MAX(occurred_at) AS last_at FROM ledger WHERE {filter}"));
        assert_eq!(res.result.records.len(), 1, "{filter}");
        let rec = &res.result.records[0];
        assert_eq!(
            integer(rec, "n", "COUNT(*)").unwrap_or(0),
            within.len() as i64,
            "{filter}"
        );
        assert_eq!(
            integer(rec, "total", "SUM(amount)").unwrap_or(0),
            within.iter().map(|r| r.amount).sum::<i64>(),
            "{filter}"
        );
        assert_eq!(
            text(rec, "first_at", "MIN(occurred_at)"),
            within.iter().map(|r| r.occurred_at.clone()).min(),
            "{filter}"
        );
        assert_eq!(
            text(rec, "last_at", "MAX(occurred_at)"),
            within.iter().map(|r| r.occurred_at.clone()).max(),
            "{filter}"
        );

        let mut expected = BTreeMap::<String, (i64, i64)>::new();
        for r in &within {
            let e = expected.entry(r.item.to_string()).or_default();
            e.0 += 1;
            e.1 += r.amount;
        }
        for grp in ["item", "organization_id, item"] {
            let res = exec(rt, &format!("SELECT {grp}, COUNT(*) AS n, SUM(amount) AS total FROM ledger WHERE {filter} GROUP BY {grp}"));
            let got: BTreeMap<_, _> = res
                .result
                .records
                .iter()
                .map(|rec| {
                    (
                        text(rec, "item", "item").expect("item"),
                        (
                            integer(rec, "n", "COUNT(*)").expect("n"),
                            integer(rec, "total", "SUM(amount)").expect("total"),
                        ),
                    )
                })
                .collect();
            assert_eq!(got, expected, "{filter} GROUP BY {grp}");
        }
    }

    fn indexed_aggregates() -> u64 {
        INDEXED_AGGREGATES.with(|a| a.get())
    }

    fn count(rt: &RedDBRuntime, filter: &str) -> i64 {
        integer(
            &exec(
                rt,
                &format!("SELECT COUNT(*) AS n FROM ledger WHERE {filter}"),
            )
            .result
            .records[0],
            "n",
            "COUNT(*)",
        )
        .unwrap_or(0)
    }

    #[test]
    fn a_proven_integer_match_does_not_apply_to_the_next_row() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
        exec(&rt, "CREATE TABLE ledger (bucket INT)");
        exec(
            &rt,
            "INSERT INTO ledger (bucket) VALUES (7),(NULL),(7),(9),(NULL)",
        );
        assert_eq!(count(&rt, "bucket=7"), 2);
        assert_eq!(count(&rt, "bucket=9"), 1);
        assert_eq!(count(&rt, "bucket=8"), 0);
    }

    #[test]
    fn scalar_count_preserves_empty_results_aliases_and_other_aggregate_slots() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
        exec(&rt, "CREATE TABLE ledger (bucket INT, amount INT)");
        let query = |sql: &str| exec(&rt, sql).result.records;
        let empty = query("SELECT COUNT(*) AS n FROM ledger WHERE bucket=7");
        assert_eq!(empty.len(), 1);
        assert_eq!(empty[0].get("n"), Some(&Value::Integer(0)));
        exec(
            &rt,
            "INSERT INTO ledger (bucket, amount) VALUES (7,10),(7,NULL),(1,20)",
        );
        let same = query("SELECT COUNT(*) AS n, COUNT(*) AS total FROM ledger WHERE bucket=7");
        for alias in ["n", "total"] {
            assert_eq!(same[0].get(alias), Some(&Value::Integer(2)));
        }
        let mixed =
            query("SELECT COUNT(*) AS n, COUNT(amount) AS present FROM ledger WHERE bucket=7");
        assert_eq!(mixed[0].get("n"), Some(&Value::Integer(2)));
        assert_eq!(mixed[0].get("present"), Some(&Value::Integer(1)));
        assert_eq!(
            query("SELECT COUNT(*) FILTER (WHERE amount=10) AS n FROM ledger")[0].get("n"),
            Some(&Value::Integer(1))
        );
        assert_eq!(
            query("SELECT COUNT(*) AS n FROM ledger WHERE bucket=7 HAVING SUM(amount)=10")[0]
                .get("n"),
            Some(&Value::Integer(2))
        );
        assert!(
            query("SELECT COUNT(*) AS n FROM ledger WHERE bucket=8 HAVING COUNT(*)>0").is_empty()
        );
        assert!(
            query("SELECT COUNT(*) AS n FROM ledger WHERE bucket=7 LIMIT 1 OFFSET 1").is_empty()
        );
    }

    #[test]
    fn filtered_count_ignores_expired_and_deleted_matching_rows() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
        for sql in [
            "CREATE TABLE ledger (entry INT, bucket INT)",
            "INSERT INTO ledger (entry, bucket) VALUES (1,7),(2,7),(3,9)",
            "INSERT INTO ledger (entry, bucket, _expires_at) VALUES (4,7,1)",
            "DELETE FROM ledger WHERE entry=2",
        ] {
            exec(&rt, sql);
        }
        for (b, exp) in [(7, 1), (9, 1), (8, 0)] {
            assert_eq!(count(&rt, &format!("bucket={b}")), exp);
        }
    }

    #[test]
    fn negative_filter_literals_retain_their_sign_on_one_connection() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
        exec(&rt, "CREATE TABLE ledger (bucket INTEGER)");
        exec(
            &rt,
            "INSERT INTO ledger (bucket) VALUES (-10),(0),(29),(30),(31)",
        );
        for (pred, exp) in [
            ("bucket < -2", 1),
            ("bucket < -30", 0),
            ("bucket < -2", 1),
            ("bucket < - 30", 0),
            ("bucket < 30", 3),
            ("bucket < -0", 1),
        ] {
            assert_eq!(count(&rt, pred), exp, "{pred}");
        }
    }

    fn disk_resident(dir: &tempfile::TempDir) -> RedDBRuntime {
        let mut rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("ledger.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("runtime");
        drop(rt.background_tasks.take());
        rt
    }

    #[test]
    fn the_organizations_of_a_period_are_listed_from_the_groups_of_an_index() {
        let dir = tempfile::tempdir().expect("dir");
        let rt = disk_resident(&dir);
        exec(&rt, "CREATE TABLE ledger (id TEXT PRIMARY KEY, environment TEXT, organization_id TEXT, occurred_at TEXT, amount INTEGER)");
        exec(
            &rt,
            "CREATE INDEX ledger_period ON ledger (environment, organization_id, occurred_at)",
        );
        let mut rows: Vec<(String, String, String, String, i64)> = Vec::new();
        for org in 0..120 {
            let name = format!("org-{org:03}");
            for k in 0..40 {
                rows.push((
                    format!("{name}-o{k:02}"),
                    "stg".into(),
                    name.clone(),
                    format!("2026-10-{:02}T00:{k:02}:00.000Z", 1 + k % 28),
                    k,
                ));
            }
            if org % 5 != 3 {
                for k in 0..3 {
                    rows.push((
                        format!("{name}-n{k}"),
                        "stg".into(),
                        name.clone(),
                        format!("2026-11-{:02}T0{k}:00:00.000Z", 1 + org % 28),
                        k,
                    ));
                }
            }
        }
        for org in 200..230 {
            rows.push((
                format!("prd-{org}"),
                "prd".into(),
                format!("org-{org:03}"),
                "2026-11-05T00:00:00.000Z".into(),
                1,
            ));
        }
        let insert = |batch: &[(String, String, String, String, i64)]| {
            let vals = batch
                .iter()
                .map(|(id, env, org, at, amt)| format!("('{id}','{env}','{org}','{at}',{amt})"))
                .collect::<Vec<_>>()
                .join(",");
            exec(&rt, &format!("INSERT INTO ledger (id, environment, organization_id, occurred_at, amount) VALUES {vals}"));
        };
        for batch in rows.chunks(250) {
            insert(batch);
        }
        rt.checkpoint().expect("rows on disk");

        let late = (
            "late-1".into(),
            "stg".into(),
            "org-500".into(),
            "2026-11-20T00:00:00.000Z".into(),
            1,
        );
        insert(std::slice::from_ref(&late));
        rows.push(late);
        exec(
            &rt,
            "DELETE FROM ledger WHERE organization_id = 'org-010' AND occurred_at >= '2026-11-01'",
        );
        rows.retain(|r| !(r.2 == "org-010" && r.3.as_str() >= "2026-11-01"));
        exec(
            &rt,
            "UPDATE ledger SET organization_id = 'org-600' WHERE id = 'org-020-n0'",
        );
        for r in &mut rows {
            if r.0 == "org-020-n0" {
                r.2 = "org-600".into();
            }
        }

        let expected = |cursor: &str, amount: Option<i64>, limit: usize, offset: usize| {
            rows.iter()
                .filter(|r| {
                    r.1 == "stg"
                        && r.3.as_str() >= "2026-11-01"
                        && r.3.as_str() < "2026-12-01"
                        && r.2.as_str() > cursor
                        && amount.is_none_or(|a| r.4 == a)
                })
                .map(|r| r.2.clone())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .skip(offset)
                .take(limit)
                .collect::<Vec<_>>()
        };
        let listed = |sql: &str| {
            exec(&rt, sql)
                .result
                .records
                .iter()
                .map(|r| text(r, "organization_id", "organization_id").expect("org"))
                .collect::<Vec<_>>()
        };
        let period = "environment = 'stg' AND occurred_at >= '2026-11-01T00:00:00.000Z' AND occurred_at < '2026-12-01T00:00:00.000Z'";

        let (mut cursor, mut listed_all) = (String::new(), Vec::new());
        loop {
            let sql = format!("SELECT organization_id FROM ledger WHERE {period} AND organization_id > '{cursor}' GROUP BY organization_id ORDER BY organization_id LIMIT 25");
            let before = indexed_aggregates();
            let page = listed(&sql);
            assert_eq!(page, expected(&cursor, None, 25, 0), "{sql}");
            assert_eq!(indexed_aggregates(), before + 1, "{sql}");
            let Some(last) = page.last() else { break };
            cursor = last.clone();
            listed_all.extend(page);
        }
        assert_eq!(listed_all, expected("", None, usize::MAX, 0));
        for present in ["org-500", "org-600", "org-020"] {
            assert!(listed_all.contains(&present.to_string()));
        }
        for absent in ["org-010", "org-013"] {
            assert!(!listed_all.contains(&absent.to_string()));
        }

        let before = indexed_aggregates();
        assert_eq!(listed(&format!("SELECT organization_id FROM ledger WHERE {period} AND organization_id > '' GROUP BY organization_id ORDER BY organization_id LIMIT 10 OFFSET 30")), expected("", None, 10, 30));
        assert_eq!(indexed_aggregates(), before + 1);
        let mut every = listed(&format!("SELECT organization_id FROM ledger WHERE {period} AND organization_id > 'org-100' GROUP BY organization_id"));
        every.sort();
        assert_eq!(every, expected("org-100", None, usize::MAX, 0));
        assert_eq!(indexed_aggregates(), before + 2);

        assert_eq!(listed(&format!("SELECT organization_id FROM ledger WHERE {period} AND amount = 2 AND organization_id > '' GROUP BY organization_id ORDER BY organization_id LIMIT 25")), expected("", Some(2), 25, 0));
        let mut last_five = expected("", None, usize::MAX, 0);
        last_five.reverse();
        last_five.truncate(5);
        assert_eq!(listed(&format!("SELECT organization_id FROM ledger WHERE {period} AND organization_id > '' GROUP BY organization_id ORDER BY organization_id DESC LIMIT 5")), last_five);
    }

    #[test]
    fn an_aggregate_over_a_small_part_of_a_table_reads_the_rows_its_index_names() {
        let dir = tempfile::tempdir().expect("dir");
        let rt = disk_resident(&dir);
        let rows = ledger();
        load(&rt, &rows);
        rt.checkpoint().expect("rows on disk");

        let before = indexed_aggregates();
        assert_eq!(count(&rt, "id = 'b-17-042'"), 1);
        assert_eq!(count(&rt, "id = 'absent'"), 0);
        assert_eq!(indexed_aggregates(), before + 2);

        for (org, from, to) in [
            ("small", "2026-11-05", "2026-11-06"),
            ("big", "2026-11-17", "2026-11-18"),
            ("small", "2026-12-01", "2026-12-02"),
        ] {
            let before = indexed_aggregates();
            check(&rt, &rows, org, from, to);
            assert_eq!(indexed_aggregates(), before + 3);
        }
        let before = indexed_aggregates();
        check(&rt, &rows, "big", "2026-11-17", "2026-11-19");
        check(&rt, &rows, "big", "2026-11-01", "2026-12-01");
        assert_eq!(indexed_aggregates(), before);

        let before = indexed_aggregates();
        assert_eq!(count(&rt, "item = 'rare'"), 10);
        assert_eq!(count(&rt, "item = 'unknown'"), 0);
        assert_eq!(indexed_aggregates(), before + 2);
        assert_eq!(count(&rt, "item = 'cpu'"), 1600);
    }

    #[test]
    fn an_indexed_aggregate_sees_what_a_walk_of_the_table_sees_as_rows_change() {
        let dir = tempfile::tempdir().expect("dir");
        let rt = disk_resident(&dir);
        let mut rows = ledger();
        load(&rt, &rows);
        rt.checkpoint().expect("rows on disk");
        let day = |rt: &RedDBRuntime, rows: &[Row]| {
            check(rt, rows, "small", "2026-11-05", "2026-11-06");
            check(rt, rows, "small", "2026-11-06", "2026-11-07");
        };
        day(&rt, &rows);
        let change = |rt: &RedDBRuntime, rows: &mut Vec<Row>, round: i64| {
            exec(rt, &format!("UPDATE ledger SET amount = amount + {round} WHERE organization_id = 'small' AND occurred_at >= '2026-11-05' AND occurred_at < '2026-11-06'"));
            for r in rows.iter_mut().filter(|r| {
                r.organization == "small"
                    && r.occurred_at.as_str() >= "2026-11-05"
                    && r.occurred_at.as_str() < "2026-11-06"
            }) {
                r.amount += round;
            }
            for (id, at) in [
                (
                    format!("s-05-{round:03}"),
                    format!("2026-11-06T23:{round:02}:00.000Z"),
                ),
                (
                    format!("s-06-{round:03}"),
                    format!("2026-11-05T23:{round:02}:00.000Z"),
                ),
            ] {
                exec(
                    rt,
                    &format!("UPDATE ledger SET occurred_at = '{at}' WHERE id = '{id}'"),
                );
                rows.iter_mut()
                    .find(|r| r.id == id)
                    .expect("row")
                    .occurred_at = at;
            }
            let deleted = format!("s-05-{:03}", 10 + round);
            exec(rt, &format!("DELETE FROM ledger WHERE id = '{deleted}'"));
            rows.retain(|r| r.id != deleted);
            let added = Row {
                id: format!("n-{round:03}"),
                organization: "small",
                occurred_at: format!("2026-11-05T12:{round:02}:30.000Z"),
                item: "cpu",
                amount: 5,
            };
            exec(rt, &format!("INSERT INTO ledger (id, environment, organization_id, occurred_at, item, amount) VALUES ('{}','stg','small','{}','cpu',5)", added.id, added.occurred_at));
            rows.push(added);
        };
        change(&rt, &mut rows, 1);
        day(&rt, &rows);
        rt.checkpoint().expect("changes on disk");
        day(&rt, &rows);
        change(&rt, &mut rows, 2);
        day(&rt, &rows);

        set_current_connection_id(11);
        exec(&rt, "BEGIN");
        exec(
            &rt,
            "UPDATE ledger SET amount = amount + 100 WHERE id = 's-05-005'",
        );
        exec(&rt, "INSERT INTO ledger (id, environment, organization_id, occurred_at, item, amount) VALUES ('pending','stg','small','2026-11-05T13:00:00.000Z','ram',9)");
        set_current_connection_id(12);
        day(&rt, &rows);

        set_current_connection_id(13);
        exec(&rt, "BEGIN");
        day(&rt, &rows);
        let seen = rows.clone();
        set_current_connection_id(11);
        exec(&rt, "COMMIT");
        rows.iter_mut()
            .find(|r| r.id == "s-05-005")
            .expect("row")
            .amount += 100;
        rows.push(Row {
            id: "pending".into(),
            organization: "small",
            occurred_at: "2026-11-05T13:00:00.000Z".into(),
            item: "ram",
            amount: 9,
        });
        set_current_connection_id(13);
        day(&rt, &seen);
        exec(&rt, "COMMIT");
        set_current_connection_id(12);
        day(&rt, &rows);

        drop(rt);
        day(&disk_resident(&dir), &rows);
    }

    #[test]
    fn an_indexed_aggregate_agrees_with_the_walk_for_rows_held_in_memory() {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
        let rows = ledger();
        load(&rt, &rows);
        check(&rt, &rows, "small", "2026-11-05", "2026-11-06");
        check(&rt, &rows, "big", "2026-11-17", "2026-11-18");
        check(&rt, &rows, "big", "2026-11-01", "2026-12-01");
        assert_eq!(count(&rt, "id = 'b-17-042'"), 1);
        assert_eq!(count(&rt, "item = 'rare'"), 10);
        assert_eq!(count(&rt, "item = 'unknown'"), 0);
    }
}
