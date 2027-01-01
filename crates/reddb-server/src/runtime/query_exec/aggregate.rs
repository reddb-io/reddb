use crate::catalog::CollectionModel;
use crate::runtime::fast_hash::{FastHashMap, SeededFastBuildHasher};
use crate::runtime::impl_core::SnapshotContext;
use crate::runtime::query_budget::QueryCancellationHandle;
use crate::runtime::{function_budget, masking, materialization_limit, query_budget};
use crate::storage::doc_bitmap_cache::DocBitmapScanOutcome;
use crate::storage::elastic_projection::{
    ElasticFoldGroupKey, ElasticParallelIntGroupState, ElasticProjectionRequest,
    ElasticProjectionScanOutcome, ProjectedRange,
};
use crate::storage::query::executors::agg_spill::SpilledHashAgg;
use crate::storage::timeseries::adaptive_regions::AdaptiveRegionMode;
use crate::storage::unified::hash_index::HashCandidates;
use crate::storage::unified::SegmentManager;
use crate::storage::{EntityId, UnifiedEntity};
use crate::utils::hardware_envelope::MorselExecutionPlan;
use reddb_engine::query::runtime::aggregate_results::AggregateResultHost;
use reddb_engine::storage::entity_codec::{GroupAggProjectionSpec, MAX_PROJECTED_AGG_SLOTS};
use reddb_engine::storage::error::StoreError;
use reddb_engine::storage::manager::{PinnedBackingView, ProjectedGroupScanItem};
use reddb_engine::storage::scan_metrics::CountScan;
use std::collections::HashMap;
use std::sync::Arc;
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

use super::filter_compiled::{
    classify_field, classify_field_with_schema, CompiledEntityFilter, EntityColumnResolver,
    EntityFieldKind,
};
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
impl AggregateResultHost for NativeAggregateResultHost<'_> {
    type Error = RedDBError;
    fn guard_materialization(&self, groups: usize) -> RedDBResult<()> {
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
            .ok_or_else(|| RedDBError::query("unsupported computed aggregate expression"))?;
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
    Candidates(HashCandidates),
    Count(u64),
}

struct IndexedAggregateRows<'a> {
    index_store: &'a IndexStore,
    input: IndexedAggregateInput,
    generation: u64,
    groups_rows: Option<usize>,
}

fn distinct_group_column(query: &TableQuery) -> Option<(&str, Option<usize>, usize)> {
    if query.distinct
        || query.having.is_some()
        || query.having_expr.is_some()
        || query.limit_param.is_some()
        || query.offset_param.is_some()
    {
        return None;
    }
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
    snapshot: Option<&SnapshotContext>,
) -> Option<(crate::RedDBRuntime, &'a str, &'a Value)> {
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
    if contract.declared_model != CollectionModel::TABLE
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
    if rt.tenant_column(&query.table).is_some()
        || !covering_btree_query_allowed(db, &rt, snapshot, query, index_store)
    {
        return None;
    }
    Some((rt, column, value))
}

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
    let session = super::before_session_tests(&filter);
    let tests_session = session.is_some();
    let filter = session.unwrap_or(filter);
    let Some(manager) = db.store().get_collection(table) else {
        return Ok(None);
    };
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    if !matches!(query.source, None | Some(TableSource::Name(_)))
        || query.as_of.is_some()
        || query.has_expansion()
        || query.sessionize.is_some()
        || !aggregate_filter_can_repeat(&filter)
        || function_budget::stored_function_active()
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
    let distinct = (!tests_session).then(|| distinct_group_column(query));
    if let Some((column, limit, offset)) = distinct.flatten() {
        let groups_max = limit.map_or(usize::MAX, |limit| limit.saturating_add(offset));
        if let Some(walk) =
            index_store.paged_btree_distinct_groups(table, &filter, column, groups_max)?
        {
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

fn geo_index_rows(
    db: &RedDB,
    query: &TableQuery,
    filter: &Filter,
    count: usize,
) -> Option<HashCandidates> {
    use crate::storage::geo_envelope::{geo_envelope_enabled, record_h3_reuse};
    if !geo_envelope_enabled() {
        return None;
    }
    let runtime = db.runtime.get()?.upgrade()?;
    let alias = query.alias.as_deref().unwrap_or(&query.table);
    let ids = runtime.existing_h3_filter_candidate_ids(&query.table, alias, filter)?;
    if ids.len() > (count / GEO_AGGREGATE_SELECTIVITY).max(INDEXED_AGGREGATE_ROWS_MIN) {
        return None;
    }
    record_h3_reuse(0);
    Some(ids.into())
}

#[cfg(test)]
thread_local! {
    pub(crate) static INDEXED_AGGREGATES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

const INDEXED_AGGREGATE_SELECTIVITY: usize =
    crate::runtime::paged_btree_index::COUNT_CANDIDATE_SELECTIVITY;
const INDEXED_AGGREGATE_ROWS_MIN: usize = 64;
const GEO_AGGREGATE_SELECTIVITY: usize = 4;

pub(super) fn execute_aggregate_query(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&IndexStore>,
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<UnifiedResult> {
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
                masking::filter_references_masked_column(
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
    aggregate_rows(db, query, None, exists, group_limit)?
        .ok_or_else(|| RedDBError::internal("an aggregate over the collection has no result"))
}

pub(super) fn aggregate_materialized_records(
    db: &RedDB,
    query: &TableQuery,
    records: &[UnifiedRecord],
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<UnifiedResult> {
    validate_aggregate_projection_shape_with_host(&NativeAggregateShapeHost, query)?;
    let runtime_plan = prepare_aggregate_runtime_plan(query)
        .map_err(|message| RedDBError::Query(message.into()))?;
    let projections = effective_table_projections(query);
    let slots = CompiledAggPlan::compile(&runtime_plan.aggregate_projections)
        .ok_or_else(|| RedDBError::query("aggregate projection exceeds nesting limit"))?;
    let mut groups = HashMap::new();
    let table = Some(query.table.as_str());
    let alias = query.alias.as_deref().or(table);
    let group_limit = materialization_limit::max_materialized_rows(db)?;
    let mut sensitivity_source = UnifiedRecord::new();
    let regex_cache = RegexCache::default();
    for record in records {
        function_budget::charge(1)?;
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
                    materialization_limit::guard(db, "aggregation", group_limit.saturating_add(1))?;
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
        .is_some_and(|c| c.declared_model == CollectionModel::TABLE);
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
    let uses_secrets = |src: &UnifiedRecord| {
        use crate::runtime::join_filter::{
            expression_uses_secret as e_sec, filter_uses_secret as f_sec,
            projection_uses_secret as p_sec,
        };
        let (t, a) = (Some(query.table.as_str()), query.alias.as_deref());
        effective_table_filter(query)
            .as_ref()
            .is_some_and(|f| f_sec(f, src, t, a))
            || effective_table_having_filter(query)
                .as_ref()
                .is_some_and(|f| f_sec(f, src, t, a))
            || projections.iter().any(|p| p_sec(p, src, t, a))
            || effective_table_group_by_exprs(query)
                .iter()
                .any(|e| e_sec(e, src, t, a))
            || query.order_by.iter().any(|o| {
                o.expr.as_ref().is_some_and(|e| e_sec(e, src, t, a))
                    || resolve_runtime_field(src, &o.field, t, a)
                        .is_some_and(|v| matches!(v, Value::Secret(_)))
            })
    };
    let mut sensitive_query = uses_secrets(&sensitivity_source);
    let table_masked = masking::active_table_has_masking(&query.table);
    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let runtime_plan = prepare_aggregate_runtime_plan(query)
        .map_err(|message| RedDBError::Query(message.into()))?;
    let all_aggregate_projections = &runtime_plan.aggregate_projections;
    let effective_group_by = &runtime_plan.group_bindings;
    let nested_fields = nested_fields(
        db,
        table_name,
        table_alias,
        effective_group_by,
        all_aggregate_projections,
    );
    if group_limit.is_none()
        && declared_schema
        && !sensitive_query
        && !table_masked
        && indexed.is_none()
        && nested_fields.is_empty()
        && !function_budget::stored_function_active()
    {
        if let Some(result) = try_execute_parallel_single_col_numeric_aggs(db, query)? {
            return Ok(Some(result));
        }
    }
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
    let inferred_schema = declared_table.then(|| manager.column_schema()).flatten();
    let compiled_filter = effective_filter.as_ref().map(|filter| {
        if let Some(ref schema) = inferred_schema {
            CompiledEntityFilter::compile_with_schema(filter, table_name, table_alias, schema)
        } else {
            CompiledEntityFilter::compile(filter, table_name, table_alias)
        }
    });
    let classify_fast = |field: &FieldRef| {
        let kind = match inferred_schema.as_deref() {
            Some(schema) => classify_field_with_schema(field, table_name, table_alias, schema),
            None => classify_field(field, table_name, table_alias),
        };
        (!matches!(
            kind,
            EntityFieldKind::DocumentPath(_) | EntityFieldKind::Unknown
        ))
        .then_some(kind)
    };
    let group_by_kinds: Vec<Option<EntityColumnResolver>> = if has_group_by {
        effective_group_by
            .iter()
            .map(|expr| {
                if parse_time_bucket_group_expr(expr.key.as_deref().unwrap_or_default()).is_some() {
                    return None;
                }
                match &expr.expression {
                    Expr::Column { field, .. } => {
                        classify_fast(field).map(|k| EntityColumnResolver { kinds: vec![k] })
                    }
                    _ => None,
                }
            })
            .collect()
    } else {
        Vec::new()
    };
    let group_by_all_fast = has_group_by && group_by_kinds.iter().all(|k| k.is_some());
    let agg_arg_kinds: Vec<Option<EntityFieldKind>> = all_aggregate_projections
        .iter()
        .map(|proj| {
            let Projection::Function(_, args) = proj else {
                return None;
            };
            match args.first() {
                Some(Projection::Field(field, _)) => classify_fast(field),
                Some(Projection::Column(col)) if !col.starts_with("LIT:") && col != "*" => {
                    classify_fast(&FieldRef::TableColumn {
                        table: String::new(),
                        column: col.clone(),
                    })
                }
                _ => None,
            }
        })
        .collect();
    let agg_plan = CompiledAggPlan::compile(all_aggregate_projections)
        .ok_or_else(|| RedDBError::query("aggregate projection exceeds nesting limit"))?;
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
        && !query.has_expansion()
        && !function_budget::stored_function_active()
    {
        query_budget::charge(0)?;
        if declared_table && !sensitive_query && indexed.is_none() {
            if let Some(scan) = db
                .store()
                .try_resident_row_count(table_name, snapshot.as_ref())
            {
                query_budget::charge(0)?;
                reddb_engine::storage::scan_metrics::record_count(scan);
                return finish_count((scan.matched != 0).then_some(scan.matched), None);
            }
        }
        if let Some(count) = db
            .store()
            .try_count_from_index(table_name, snapshot.as_ref())?
        {
            query_budget::charge(0)?;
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
        && !query.has_expansion()
        && !function_budget::stored_function_active()
        && crate::storage::timeseries::adaptive_regions::current_config(db).mode
            != AdaptiveRegionMode::Off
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
        && !query.has_expansion()
        && !function_budget::stored_function_active()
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
                reddb_engine::storage::scan_metrics::record_count(CountScan {
                    matched: state.count,
                    ..Default::default()
                });
            }
            return finish_scalar((state.count != 0).then_some(&state), None);
        }
    }
    if declared_table
        && declared_schema
        && !has_group_by
        && !scalar_count
        && !sensitive_query
        && !table_masked
        && indexed.is_none()
        && nested_fields.is_empty()
        && count_projection_has_no_expiry
        && runtime_plan.hidden_aggregates.is_empty()
        && effective_table_having_filter(query).is_none()
        && query.order_by.is_empty()
        && !query.has_expansion()
        && !function_budget::stored_function_active()
        && aggregate_filters.iter().all(Option::is_none)
        && masking::active_row_policy_for_table(table_name).is_none()
    {
        if let Some(state) = try_execute_fast_ungrouped_numeric_aggs(
            db,
            query,
            &manager,
            snapshot.as_ref(),
            &effective_projections,
            &agg_plan,
        )? {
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
                query_budget::charge(0)?;
                if let Some(count) = crate::storage::doc_bitmap_cache::try_count_document_ge(
                    db,
                    &manager,
                    table_name,
                    table_alias,
                    filter,
                    ctx,
                ) {
                    query_budget::charge(0)?;
                    reddb_engine::storage::scan_metrics::record_count(CountScan {
                        matched: count,
                        ..Default::default()
                    });
                    return finish_count((count != 0).then_some(count), None);
                }
            }
        }
    }
    const WORK_MEM_BYTES: usize = 64 * 1024 * 1024;
    const ESTIMATED_ENTRY_BYTES: usize = 256;
    let max_groups = (WORK_MEM_BYTES / ESTIMATED_ENTRY_BYTES)
        .min(group_limit.map_or(usize::MAX, |(_, limit)| limit));
    let mut groups: std::collections::HashMap<AggregateGroupKey, AggregateGroup> = HashMap::new();
    let mut spill_agg = SpilledHashAgg::<AggregateGroupKey, AggregateGroup>::temporary(
        WORK_MEM_BYTES,
        ESTIMATED_ENTRY_BYTES,
    );
    let mut spill_err: Option<String> = None;
    let integer_equality = if indexed.is_none()
        && declared_table
        && declared_schema
        && !sensitive_query
        && !table_masked
        && !function_budget::stored_function_active()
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
    if let Some((compare, _workers)) = integer_equality
        .as_ref()
        .filter(|_| {
            scalar_count
                && count_projection_has_no_expiry
                && !manager.has_backing()
                && manager.sealed_segment_count() >= 2
        })
        .and_then(|compare| super::try_scan_workers(db, 2).map(|workers| (compare, workers)))
    {
        let cancel = QueryCancellationHandle::capture();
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
                compare(row)
                    .map(|matched| matched && SegmentManager::scan_entity_visible(snapshot, row))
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
    let metadata_filter = effective_filter
        .as_ref()
        .filter(|filter| super::helpers::filters_metadata(filter, table_name));
    let filter_proven = std::cell::Cell::new(false);
    let mut observed =
        (scalar_count && indexed.is_none() && reddb_engine::storage::scan_metrics::active())
            .then(CountScan::default);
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
    let mut consume = |entity: &UnifiedEntity| -> RedDBResult<bool> {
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
                        crate::err!(
                            Internal,
                            "the tags of series {id} in '{table_name}' are missing"
                        )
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
        if !masking::stored_row_admitted(db, table_name, &hydrated) {
            return Ok(true);
        }
        let masked_entity = masking::mask_entity_cow(
            table_name,
            hydrated,
            agg_mask_schema.as_deref().map(Vec::as_slice),
        );
        let entity = masked_entity.as_ref();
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
            let mut values = Vec::with_capacity(effective_group_by.len());
            for (i, expr) in effective_group_by.iter().enumerate() {
                let fast = if group_by_all_fast {
                    group_by_kinds[i]
                        .as_ref()
                        .and_then(|r| r.get_value(0, entity))
                        .map(|v| try_secret_runtime_input(v.into_owned()))
                        .transpose()?
                        .flatten()
                } else {
                    None
                };
                let v = match fast {
                    Some(v) => v,
                    None => {
                        let Some(rec) = get_or_make_record!() else {
                            return Ok(true);
                        };
                        let Some(v) = resolve_group_by_value(db, expr, rec)? else {
                            return Ok(true);
                        };
                        v
                    }
                };
                values.push(v);
            }
            values
        } else {
            Vec::new()
        };
        let group_key = if has_group_by {
            build_aggregate_group_key(&group_values)
        } else {
            Vec::new()
        };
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
                    let fresh_key = vac.key().clone();
                    drop(vac);
                    let batch = std::mem::take(&mut groups);
                    for (k, v) in batch {
                        if let Err(e) = spill_agg.accumulate(k, v) {
                            spill_err = Some(format!("agg spill error: {e}"));
                            return Ok(false);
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
        for (proj_idx, proj) in all_aggregate_projections.iter().enumerate() {
            let Projection::Function(func, args) = proj else {
                continue;
            };
            let func_name = base_function_name(func);
            if !is_aggregate_function(func_name) {
                continue;
            }
            let Some(slot) = agg_plan.proj_slots.get(proj_idx) else {
                continue;
            };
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
            if matches!(args.first(), Some(Projection::Field(field, _)) if absent.contains(&field))
            {
                continue;
            }
            let fast_val = agg_arg_kinds
                .get(proj_idx)
                .and_then(|k| k.as_ref())
                .and_then(|kind| super::filter_compiled::resolve_kind(kind, entity))
                .map(|v| v.into_owned());
            let val = match fast_val {
                Some(v) => Some(v),
                None => match get_or_make_record!() {
                    Some(rec) => resolve_aggregate_argument_value(db, args.first(), rec)?,
                    None => continue,
                },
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
    let visible =
        |entity: &UnifiedEntity| SegmentManager::scan_entity_visible(snapshot.as_ref(), entity);
    match &indexed {
        None => {
            let try_doc_agg = || {
                super::document_scan::try_accumulate_paged_document_aggregate(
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
                )
            };
            let mut doc_agg_handled = false;
            if time_filter.is_none()
                && !initial_sensitive_query
                && !table_masked
                && (has_group_by || effective_filter.is_none())
            {
                if let super::document_scan::PagedDocumentAggOutcome::Handled {
                    groups: doc_groups,
                    matched_count: doc_matched,
                } = try_doc_agg()?
                {
                    doc_agg_result = Some((doc_groups, doc_matched));
                    doc_agg_handled = true;
                }
            }
            if !doc_agg_handled {
                let mut bitmap_handled = false;
                if time_filter.is_none() {
                    if let Some(doc_filter) = effective_filter.as_ref() {
                        function_budget::try_scan_result(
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
                                    !initial_sensitive_query
                                        && !table_masked
                                        && !has_group_by
                                        && aggregate_filters.iter().all(Option::is_none)
                                        && super::document_scan::can_use_borrowed_document_scan(
                                            db, &manager, query, table_name,
                                        ),
                                    observed.as_mut(),
                                    visit,
                                )? == DocBitmapScanOutcome::Handled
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
                    } = try_doc_agg()?
                    {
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
                            && !function_budget::stored_function_active()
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
                                let resident_set: std::collections::HashSet<EntityId> =
                                    resident_ids.iter().copied().collect();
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
                                let cancel = QueryCancellationHandle::capture();
                                let mut seen = 0u32;
                                let mut res_idx = 0usize;
                                let mut stopped_early = false;
                                #[allow(clippy::too_many_arguments)]
                                fn flush_residents<V, C>(
                                    db: &RedDB,
                                    table_name: &str,
                                    manager: &SegmentManager,
                                    view: &PinnedBackingView<'_>,
                                    resident_ids: &[EntityId],
                                    limit_id: Option<EntityId>,
                                    res_idx: &mut usize,
                                    seen: &mut u32,
                                    stopped_early: &mut bool,
                                    cb_err: &mut Option<RedDBError>,
                                    cancel: &QueryCancellationHandle,
                                    visible: &V,
                                    consume: &mut C,
                                ) -> Result<bool, StoreError>
                                where
                                    V: Fn(&UnifiedEntity) -> bool,
                                    C: FnMut(&UnifiedEntity) -> RedDBResult<bool>,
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
                                            if let Err(err) = query_budget::charge(1) {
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
                                        cb_err = Some(RedDBError::internal(
                                            "hypertable block cursor unavailable mid-scan",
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
                                        if let Err(err) = query_budget::charge(1) {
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
                                query_budget::charge(0)?;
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
                        let mut learning_scan = CountScan::default();
                        function_budget::try_scan_result(
                            |visit| {
                                if let Some(mut compare) = integer_equality {
                                    let mut check = |entity: &UnifiedEntity| {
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
    if spill_agg.in_memory_groups() == 0 && spill_agg.spilled_batch_count() == 0 {
        results.extend(groups.values().map(AggregateGroup::as_ref))?;
    } else if sensitive_query {
        return Err(RedDBError::query(
            "secret aggregation exceeded its in-memory group limit",
        ));
    } else {
        for (key, state) in groups {
            spill_agg
                .accumulate(key, state)
                .map_err(|e| crate::err!(Query, "agg spill flush: {e}"))?;
        }
        spill_agg.try_drain_partitions(
            max_groups,
            |partition| results.extend(partition.values().map(AggregateGroup::as_ref)),
            |e| crate::err!(Query, "agg spill drain: {e}"),
        )?;
    }
    results.finish().map(Some)
}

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
        Some(Projection::All) | None => Ok(None),
        Some(arg) => try_eval_projection_value_with_db(Some(db), arg, record),
    }
}

fn validate_h3_projection_resolutions(projection: &Projection) -> RedDBResult<()> {
    if let Projection::Function(name, args) = projection {
        validate_h3_function_projection_resolution(base_function_name(name), args)?;
        for arg in args {
            validate_h3_projection_resolutions(arg)?;
        }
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
        Expr::UnaryOp { operand, .. }
        | Expr::Cast { inner: operand, .. }
        | Expr::IsNull { operand, .. } => validate_h3_expr_resolutions(operand)?,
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
    let res_arg = match name.to_ascii_uppercase().as_str() {
        "H3_CELL" | "H3_PARENT" => args.get(1),
        _ => None,
    };
    let Some(res) = res_arg.and_then(literal_projection_i64) else {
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

fn literal_projection_i64(projection: &Projection) -> Option<i64> {
    let value = eval_projection_value_with_db(None, projection, &UnifiedRecord::new())?;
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
    Err(crate::err!(Query, "{function_name} H3 resolution {resolution} is invalid; expected H3 resolution in range 0..=15"))
}

struct NestedField {
    field: FieldRef,
    name: String,
    path: Vec<String>,
}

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
                CollectionModel::Document => {
                    !parent.eq_ignore_ascii_case(table) && !parent.eq_ignore_ascii_case(alias)
                }
                CollectionModel::TABLE => parse_runtime_document_path(parent)
                    .first()
                    .is_some_and(|root| contract.declared_columns.iter().any(|c| c.name == *root)),
                _ => false,
            }
    };
    let series = contract
        .as_ref()
        .is_some_and(|contract| matches!(contract.declared_model, CollectionModel::TimeSeries(_)));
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
        Expr::Column { field, .. } => match resolve_runtime_field(record, field, None, None) {
            Some(value) => try_secret_runtime_input(value),
            None => Ok(Some(Value::Null)),
        },
        _ => {
            let Some(projection) = lower_expr_to_projection(group_expr) else {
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
    ["timestamp_ns", "timestamp_ms", "timestamp"]
        .into_iter()
        .find_map(|c| record.get(c).and_then(value_to_bucket_timestamp_ns))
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

mod agg_spill_codec {
    use super::{AggregateGroup, AggregateGroupKey, GroupKeyPart, SlottedAggState};
    use crate::storage::query::executors::agg_spill::{
        read_spill_header, Mergeable, SpillCodec, SpillDecodeBudget, SpillError,
        DEFAULT_SPILL_DECODE_BYTES,
    };
    use reddb_engine::query::runtime::aggregation::HistogramSlotState;
    use reddb_engine::query::runtime::histogram::ExplicitBucketHistogram;
    use reddb_engine::query::runtime::sketches::{HyperLogLog, SpaceSavingTopK, TDigest};
    use reddb_types::{CanonicalKey, CanonicalKeyFamily, Value};
    use std::collections::{BTreeSet, HashSet};
    use std::io::{self, ErrorKind, Read, Write};
    use std::sync::Arc;
    use SpillError::Io;
    fn invalid(msg: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
        io::Error::new(ErrorKind::InvalidData, msg)
    }
    fn w_raw<W: Write>(w: &mut W, b: &[u8]) -> io::Result<usize> {
        w.write_all(b)?;
        Ok(b.len())
    }
    fn r_fixed<R: Read, const N: usize>(r: &mut R) -> io::Result<[u8; N]> {
        let mut b = [0u8; N];
        r.read_exact(&mut b)?;
        Ok(b)
    }
    fn w_u8<W: Write>(w: &mut W, v: u8) -> io::Result<usize> {
        w_raw(w, &[v])
    }
    fn r_u8<R: Read>(r: &mut R) -> io::Result<u8> {
        Ok(r_fixed::<_, 1>(r)?[0])
    }
    fn w_u32<W: Write>(w: &mut W, v: u32) -> io::Result<usize> {
        w_raw(w, &v.to_le_bytes())
    }
    fn r_u32<R: Read>(r: &mut R) -> io::Result<u32> {
        Ok(u32::from_le_bytes(r_fixed(r)?))
    }
    fn r_len<R: Read>(r: &mut R) -> io::Result<usize> {
        Ok(r_u32(r)? as usize)
    }
    fn w_u64<W: Write>(w: &mut W, v: u64) -> io::Result<usize> {
        w_raw(w, &v.to_le_bytes())
    }
    fn r_u64<R: Read>(r: &mut R) -> io::Result<u64> {
        Ok(u64::from_le_bytes(r_fixed(r)?))
    }
    fn w_f64<W: Write>(w: &mut W, v: f64) -> io::Result<usize> {
        w_raw(w, &v.to_le_bytes())
    }
    fn r_f64<R: Read>(r: &mut R) -> io::Result<f64> {
        Ok(f64::from_le_bytes(r_fixed(r)?))
    }
    fn w_bytes<W: Write>(w: &mut W, b: &[u8]) -> io::Result<usize> {
        Ok(w_u32(w, b.len() as u32)? + w_raw(w, b)?)
    }
    fn r_bytes<R: Read>(r: &mut R, budget: &mut SpillDecodeBudget) -> io::Result<Vec<u8>> {
        let n = r_len(r)?;
        budget.charge_bytes(n)?;
        let mut buf = vec![0u8; n];
        r.read_exact(&mut buf)?;
        Ok(buf)
    }
    fn w_str<W: Write>(w: &mut W, s: &str) -> io::Result<usize> {
        w_bytes(w, s.as_bytes())
    }
    fn r_str<R: Read>(r: &mut R, budget: &mut SpillDecodeBudget) -> io::Result<String> {
        String::from_utf8(r_bytes(r, budget)?).map_err(invalid)
    }
    fn w_vec<W: Write, T>(
        w: &mut W,
        v: &[T],
        mut f: impl FnMut(&mut W, &T) -> io::Result<usize>,
    ) -> io::Result<usize> {
        let mut t = w_u32(w, v.len() as u32)?;
        for item in v {
            t += f(w, item)?;
        }
        Ok(t)
    }
    fn r_vec<R: Read, T>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
        mut f: impl FnMut(&mut R, &mut SpillDecodeBudget) -> io::Result<T>,
    ) -> io::Result<Vec<T>> {
        let n = r_len(r)?;
        budget.charge_elements::<T>(n)?;
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(f(r, budget)?);
        }
        Ok(v)
    }
    fn w_val<W: Write>(w: &mut W, v: &Value) -> io::Result<usize> {
        match v {
            Value::Null => w_u8(w, 0),
            Value::Boolean(b) => w_raw(w, &[1, *b as u8]),
            Value::Integer(n) => Ok(w_u8(w, 2)? + w_raw(w, &n.to_le_bytes())?),
            Value::UnsignedInteger(n) => Ok(w_u8(w, 3)? + w_u64(w, *n)?),
            Value::Float(f) => Ok(w_u8(w, 4)? + w_f64(w, *f)?),
            Value::Text(s) => Ok(w_u8(w, 5)? + w_str(w, s)?),
            other => Ok(w_u8(w, 255)? + w_bytes(w, &other.to_bytes())?),
        }
    }
    fn r_val<R: Read>(r: &mut R, budget: &mut SpillDecodeBudget) -> io::Result<Value> {
        match r_u8(r)? {
            0 => Ok(Value::Null),
            1 => Ok(Value::Boolean(r_u8(r)? != 0)),
            2 => Ok(Value::Integer(i64::from_le_bytes(r_fixed(r)?))),
            3 => Ok(Value::UnsignedInteger(r_u64(r)?)),
            4 => Ok(Value::Float(r_f64(r)?)),
            5 => {
                let text = r_str(r, budget)?;
                budget.charge_bytes(text.len())?;
                budget.charge_elements::<usize>(2)?;
                Ok(Value::text(text))
            }
            255 => {
                let buf = r_bytes(r, budget)?;
                let before = budget.remaining_bytes();
                let mut remaining = before;
                let (value, consumed) = Value::from_bytes_with_budget(&buf, &mut remaining)
                    .map_err(|e| invalid(format!("spill decode: {e}")))?;
                crate::bail_if!(
                    consumed != buf.len(),
                    invalid("spill canonical value has trailing bytes")
                );
                budget.charge_bytes(
                    before
                        .checked_sub(remaining)
                        .expect("invariant: value decoding consumes its allowance"),
                )?;
                Ok(value)
            }
            _ => Err(invalid("unknown spill value tag")),
        }
    }
    fn w_opt_val<W: Write>(w: &mut W, v: &Option<Value>) -> io::Result<usize> {
        match v {
            None => w_u8(w, 0),
            Some(val) => Ok(w_u8(w, 1)? + w_val(w, val)?),
        }
    }
    fn r_opt_val<R: Read>(r: &mut R, budget: &mut SpillDecodeBudget) -> io::Result<Option<Value>> {
        Ok(if r_u8(r)? == 0 {
            None
        } else {
            Some(r_val(r, budget)?)
        })
    }
    macro_rules! family_tags {
        ($($tag:literal => $var:ident),* $(,)?) => {
            fn family_to_tag(family: CanonicalKeyFamily) -> u8 {
                match family { $(CanonicalKeyFamily::$var => $tag,)* }
            }
            fn tag_to_family(tag: u8) -> Result<CanonicalKeyFamily, SpillError> {
                match tag {
                    $($tag => Ok(CanonicalKeyFamily::$var),)*
                    other => Err(SpillError::Codec(format!(
                        "unknown canonical key family tag {other}"
                    ))),
                }
            }
        };
    }
    family_tags!(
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
    );
    fn w_canonical_key<W: Write>(w: &mut W, key: &CanonicalKey) -> Result<usize, SpillError> {
        fn wf<W: Write>(w: &mut W, tag: u8, fam: CanonicalKeyFamily) -> io::Result<usize> {
            w_raw(w, &[tag, family_to_tag(fam)])
        }
        let res: io::Result<usize> = match key {
            CanonicalKey::Null => w_u8(w, 0),
            CanonicalKey::Boolean(v) => w_raw(w, &[1, *v as u8]),
            CanonicalKey::Signed(f, v) => Ok(wf(w, 2, *f)? + w_raw(w, &v.to_le_bytes())?),
            CanonicalKey::Unsigned(f, v) => Ok(wf(w, 3, *f)? + w_u64(w, *v)?),
            CanonicalKey::Float(bits) => Ok(w_u8(w, 4)? + w_u64(w, *bits)?),
            CanonicalKey::Text(f, v) => Ok(wf(w, 5, *f)? + w_str(w, v)?),
            CanonicalKey::Bytes(f, v) => Ok(wf(w, 6, *f)? + w_bytes(w, v)?),
            CanonicalKey::PairTextU64(f, p) => Ok(wf(w, 7, *f)? + w_str(w, &p.0)? + w_u64(w, p.1)?),
            CanonicalKey::PairTextText(f, p) => {
                Ok(wf(w, 8, *f)? + w_str(w, &p.0)? + w_str(w, &p.1)?)
            }
            CanonicalKey::PairU32U8(f, l, r) => Ok(wf(w, 9, *f)? + w_u32(w, *l)? + w_u8(w, *r)?),
            CanonicalKey::PairU32U32(f, l, r) => Ok(wf(w, 10, *f)? + w_u32(w, *l)? + w_u32(w, *r)?),
            CanonicalKey::PairI32I32(f, l, r) => {
                Ok(wf(w, 11, *f)? + w_raw(w, &l.to_le_bytes())? + w_raw(w, &r.to_le_bytes())?)
            }
        };
        res.map_err(Io)
    }
    fn r_canonical_key<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> Result<CanonicalKey, SpillError> {
        let rf = |r: &mut R| tag_to_family(r_u8(r).map_err(Io)?);
        match r_u8(r).map_err(Io)? {
            0 => Ok(CanonicalKey::Null),
            1 => Ok(CanonicalKey::Boolean(r_u8(r).map_err(Io)? != 0)),
            2 => Ok(CanonicalKey::Signed(
                rf(r)?,
                i64::from_le_bytes(r_fixed(r).map_err(Io)?),
            )),
            3 => Ok(CanonicalKey::Unsigned(rf(r)?, r_u64(r).map_err(Io)?)),
            4 => Ok(CanonicalKey::Float(r_u64(r).map_err(Io)?)),
            5 => {
                let family = rf(r)?;
                let s = r_str(r, budget).map_err(Io)?;
                budget.charge_bytes(s.len()).map_err(Io)?;
                budget.charge_elements::<usize>(2).map_err(Io)?;
                Ok(CanonicalKey::Text(family, Arc::from(s.as_str())))
            }
            6 => Ok(CanonicalKey::Bytes(
                rf(r)?,
                r_bytes(r, budget).map_err(Io)?.into_boxed_slice(),
            )),
            7 => {
                let family = rf(r)?;
                let pair = (r_str(r, budget).map_err(Io)?, r_u64(r).map_err(Io)?);
                budget
                    .charge_bytes(std::mem::size_of::<(String, u64)>())
                    .map_err(Io)?;
                Ok(CanonicalKey::PairTextU64(family, Box::new(pair)))
            }
            8 => {
                let family = rf(r)?;
                let pair = (r_str(r, budget).map_err(Io)?, r_str(r, budget).map_err(Io)?);
                budget
                    .charge_bytes(std::mem::size_of::<(String, String)>())
                    .map_err(Io)?;
                Ok(CanonicalKey::PairTextText(family, Box::new(pair)))
            }
            9 => Ok(CanonicalKey::PairU32U8(
                rf(r)?,
                r_u32(r).map_err(Io)?,
                r_u8(r).map_err(Io)?,
            )),
            10 => Ok(CanonicalKey::PairU32U32(
                rf(r)?,
                r_u32(r).map_err(Io)?,
                r_u32(r).map_err(Io)?,
            )),
            11 => Ok(CanonicalKey::PairI32I32(
                rf(r)?,
                i32::from_le_bytes(r_fixed(r).map_err(Io)?),
                i32::from_le_bytes(r_fixed(r).map_err(Io)?),
            )),
            other => Err(SpillError::Codec(format!(
                "unknown canonical key tag {other}"
            ))),
        }
    }
    fn w_opt_set_str<W: Write>(w: &mut W, opt: &Option<HashSet<String>>) -> io::Result<usize> {
        match opt {
            None => w_u8(w, 0),
            Some(set) => {
                let mut t = w_u8(w, 1)? + w_u32(w, set.len() as u32)?;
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
    ) -> io::Result<Option<HashSet<String>>> {
        if r_u8(r)? == 0 {
            return Ok(None);
        }
        let m = r_len(r)?;
        let slots = m
            .checked_mul(4)
            .and_then(|n| n.checked_add(8))
            .ok_or_else(|| {
                io::Error::new(
                    ErrorKind::OutOfMemory,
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
    fn w_sum_distinct_sets<W: Write>(
        w: &mut W,
        values: &[BTreeSet<CanonicalKey>],
    ) -> Result<usize, SpillError> {
        let len_u32 = |n| {
            u32::try_from(n).map_err(|_| {
                SpillError::Codec("SUM DISTINCT spill set exceeds length limit".into())
            })
        };
        let mut bytes = w_u32(w, len_u32(values.len())?).map_err(Io)?;
        for set in values {
            bytes += w_u32(w, len_u32(set.len())?).map_err(Io)?;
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
        let length = r_len(r).map_err(Io)?;
        budget.charge_elements::<BTreeSet<CanonicalKey>>(length)?;
        let mut sets = Vec::with_capacity(length);
        for _ in 0..length {
            let size = r_len(r).map_err(Io)?;
            if size != 0 {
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
                crate::bail_if!(
                    !matches!(
                        key,
                        CanonicalKey::Signed(Integer | Decimal, _)
                            | CanonicalKey::Unsigned(UnsignedInteger, _)
                            | CanonicalKey::Float(_)
                    ),
                    SpillError::Codec("invalid SUM DISTINCT spill key".into())
                );
                set.insert(key);
            }
            sets.push(set);
        }
        Ok(sets)
    }
    impl SpillCodec for GroupKeyPart {
        fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
            match self {
                GroupKeyPart::Canonical(key) => {
                    Ok(w_u8(w, 0).map_err(Io)? + w_canonical_key(w, key)?)
                }
                GroupKeyPart::Rendered(value) => {
                    Ok((w_u8(w, 1).map_err(Io)?) + (w_str(w, value).map_err(Io)?))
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
                Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(None),
                Err(e) => return Err(Io(e)),
            };
            match tag {
                0 => Ok(Some(GroupKeyPart::Canonical(r_canonical_key(r, budget)?))),
                1 => Ok(Some(GroupKeyPart::Rendered(r_str(r, budget).map_err(Io)?))),
                other => Err(SpillError::Codec(format!(
                    "unknown group key part tag {other}"
                ))),
            }
        }
    }
    impl SpillCodec for AggregateGroupKey {
        fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
            let mut t = w_u32(w, self.len() as u32).map_err(Io)?;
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
                parts.push(
                    GroupKeyPart::decode_with_budget(r, budget)?
                        .ok_or_else(|| SpillError::Codec("truncated group key".to_string()))?,
                );
            }
            Ok(Some(parts))
        }
    }
    fn w_vec_option_bytes<W: Write, T>(
        w: &mut W,
        v: &[Option<T>],
        encode: impl Fn(&T) -> Vec<u8>,
    ) -> io::Result<usize> {
        w_vec(w, v, |w, item| match item {
            None => w_u8(w, 0),
            Some(inner) => Ok(w_u8(w, 1)? + w_bytes(w, &encode(inner))?),
        })
    }
    fn r_vec_option_bytes<R: Read, T>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
        decode: impl Fn(Vec<u8>) -> Option<T>,
    ) -> io::Result<Vec<Option<T>>> {
        r_vec(r, budget, |r, budget| {
            if r_u8(r)? == 0 {
                Ok(None)
            } else {
                decode(r_bytes(r, budget)?)
                    .map(Some)
                    .ok_or_else(|| invalid("invalid spilled statistical sketch state"))
            }
        })
    }
    fn w_vec_histogram_slots<W: Write>(
        w: &mut W,
        slots: &[HistogramSlotState],
    ) -> io::Result<usize> {
        let len_u32 = u32::try_from(slots.len())
            .map_err(|_| invalid("histogram spill slot count exceeds u32"))?;
        let mut total = w_u32(w, len_u32)?;
        for slot in slots {
            let (tag, bytes, err_msg) = match slot {
                HistogramSlotState::Empty => {
                    total += w_u8(w, 0)?;
                    continue;
                }
                HistogramSlotState::Configured(h) => (
                    1u8,
                    h.encode_binary(),
                    "histogram spill payload exceeds u32",
                ),
                HistogramSlotState::Populated(h) => (
                    2u8,
                    h.encode_binary(),
                    "histogram spill payload exceeds u32",
                ),
                HistogramSlotState::Failed(msg) => (
                    3u8,
                    msg.as_bytes().to_vec(),
                    "histogram spill error exceeds u32",
                ),
            };
            let blen = u32::try_from(bytes.len()).map_err(|_| invalid(err_msg))?;
            total += w_u8(w, tag)? + w_u32(w, blen)? + w_raw(w, &bytes)?;
        }
        Ok(total)
    }
    fn r_vec_histogram_slots<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> io::Result<Vec<HistogramSlotState>> {
        r_vec(r, budget, |r, budget| match r_u8(r)? {
            0 => Ok(HistogramSlotState::Empty),
            tag @ (1 | 2) => {
                let buf = r_bytes(r, budget)?;
                let hist = ExplicitBucketHistogram::decode_binary(&buf)
                    .map_err(|e| invalid(format!("invalid spilled histogram state: {e}")))?;
                Ok(if tag == 1 {
                    HistogramSlotState::Configured(hist)
                } else {
                    HistogramSlotState::Populated(hist)
                })
            }
            3 => {
                let msg = String::from_utf8(r_bytes(r, budget)?)
                    .map_err(|_| invalid("invalid UTF-8 in spilled histogram error"))?;
                Ok(HistogramSlotState::Failed(msg))
            }
            tag => Err(invalid(format!(
                "unknown spilled histogram slot tag: {tag}"
            ))),
        })
    }
    impl SpillCodec for AggregateGroup {
        fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
            let s = &self.state;
            let (sums, sum_ints, sum_has_float) = s.spill_sums();
            let mut t = 0;
            t += w_vec(w, &self.group_values, w_val).map_err(Io)?;
            t += w_u64(w, s.count).map_err(Io)?;
            t += w_vec(w, sums, |w, &v| w_f64(w, v)).map_err(Io)?;
            t += w_vec(w, sum_ints, |w, &v| w_raw(w, &v.to_le_bytes())).map_err(Io)?;
            t += w_vec(w, sum_has_float, |w, &b| w_u8(w, u8::from(b))).map_err(Io)?;
            t += w_vec(w, &s.sum_agg_counts, |w, &v| w_u64(w, v)).map_err(Io)?;
            t += w_vec(w, &s.sum_squares, |w, &v| w_f64(w, v)).map_err(Io)?;
            t += w_vec(w, &s.count_only, |w, &v| w_u64(w, v)).map_err(Io)?;
            t += w_vec(w, &s.mins, w_opt_val).map_err(Io)?;
            t += w_vec(w, &s.maxs, w_opt_val).map_err(Io)?;
            t += w_vec(w, &s.all_values, |w, v| w_vec(w, v, |w, &f| w_f64(w, f))).map_err(Io)?;
            t += w_vec(w, &s.concat_values, |w, v| w_vec(w, v, |w, s| w_str(w, s))).map_err(Io)?;
            t += w_vec(w, &s.first_values, w_opt_val).map_err(Io)?;
            t += w_vec(w, &s.last_values, w_opt_val).map_err(Io)?;
            t += w_vec(w, &s.array_values, |w, v| w_vec(w, v, w_val)).map_err(Io)?;
            t += w_vec(w, &s.distinct_sets, w_opt_set_str).map_err(Io)?;
            t += w_sum_distinct_sets(w, &s.sum_distinct_values)?;
            t += w_vec_option_bytes(w, &s.approx_hlls, |h| h.as_bytes().to_vec()).map_err(Io)?;
            t += w_vec_option_bytes(w, &s.merged_hlls, |h| h.as_bytes().to_vec()).map_err(Io)?;
            t += w_vec_option_bytes(w, &s.approx_tdigests, |td| td.to_bytes()).map_err(Io)?;
            t += w_vec_option_bytes(w, &s.merged_tdigests, |td| td.to_bytes()).map_err(Io)?;
            t += w_vec_option_bytes(w, &s.approx_top_k, |tk| tk.to_bytes()).map_err(Io)?;
            t += w_vec_histogram_slots(w, &s.histogram_states).map_err(Io)?;
            t += w_vec_histogram_slots(w, &s.merged_histograms).map_err(Io)?;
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
            let gv_n = u32::from_le_bytes(nb) as usize;
            budget.charge_elements::<Value>(gv_n)?;
            let mut group_values = Vec::with_capacity(gv_n);
            for _ in 0..gv_n {
                group_values.push(r_val(r, budget).map_err(Io)?);
            }
            let r_f64s = |r: &mut R, b: &mut SpillDecodeBudget| r_vec(r, b, |r, _| r_f64(r));
            let r_u64s = |r: &mut R, b: &mut SpillDecodeBudget| r_vec(r, b, |r, _| r_u64(r));
            let mut state = SlottedAggState::with_spilled_sums(
                r_u64(r).map_err(Io)?,
                r_f64s(r, budget).map_err(Io)?,
                r_vec(r, budget, |r, _| Ok(i128::from_le_bytes(r_fixed(r)?))).map_err(Io)?,
                r_vec(r, budget, |r, _| Ok(r_u8(r)? != 0)).map_err(Io)?,
            )
            .map_err(|msg| Io(invalid(msg)))?;
            state.sum_agg_counts = r_u64s(r, budget).map_err(Io)?;
            state.sum_squares = r_f64s(r, budget).map_err(Io)?;
            state.count_only = r_u64s(r, budget).map_err(Io)?;
            state.mins = r_vec(r, budget, r_opt_val).map_err(Io)?;
            state.maxs = r_vec(r, budget, r_opt_val).map_err(Io)?;
            state.all_values = r_vec(r, budget, r_f64s).map_err(Io)?;
            state.concat_values = r_vec(r, budget, |r, b| r_vec(r, b, r_str)).map_err(Io)?;
            state.first_values = r_vec(r, budget, r_opt_val).map_err(Io)?;
            state.last_values = r_vec(r, budget, r_opt_val).map_err(Io)?;
            state.array_values = r_vec(r, budget, |r, b| r_vec(r, b, r_val)).map_err(Io)?;
            state.distinct_sets = r_vec(r, budget, r_opt_set_str).map_err(Io)?;
            state.sum_distinct_values = r_sum_distinct_sets(r, budget)?;
            state.approx_hlls =
                r_vec_option_bytes(r, budget, HyperLogLog::from_bytes).map_err(Io)?;
            state.merged_hlls =
                r_vec_option_bytes(r, budget, HyperLogLog::from_bytes).map_err(Io)?;
            state.approx_tdigests =
                r_vec_option_bytes(r, budget, |b| TDigest::from_bytes(&b)).map_err(Io)?;
            state.merged_tdigests =
                r_vec_option_bytes(r, budget, |b| TDigest::from_bytes(&b)).map_err(Io)?;
            state.approx_top_k =
                r_vec_option_bytes(r, budget, |b| SpaceSavingTopK::from_bytes(&b)).map_err(Io)?;
            state.histogram_states = r_vec_histogram_slots(r, budget).map_err(Io)?;
            state.merged_histograms = r_vec_histogram_slots(r, budget).map_err(Io)?;
            Ok(Some(AggregateGroup {
                group_values,
                state,
            }))
        }
    }
    impl Mergeable for AggregateGroup {
        fn merge(&mut self, other: Self) {
            self.state
                .merge_with_host(&super::NativeAggregateHost, other.state);
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum SingleGroupKey {
    Null,
    Bool(bool),
    Int(i64),
    BigInt(i64),
    UInt(u64),
    Uuid([u8; 16]),
    Text(Arc<str>),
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
    fallback: EntityFieldKind,
}

impl FastEntityAccessor {
    fn get_value<'a>(&'a self, entity: &'a UnifiedEntity) -> Option<std::borrow::Cow<'a, Value>> {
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
        let extra = (numeric_slots > INLINE_NUMERIC_SLOTS).then(|| {
            let n = numeric_slots - INLINE_NUMERIC_SLOTS;
            Box::new((vec![0.0; n], vec![0i128; n], vec![false; n], vec![0u64; n]))
        });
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
    fn slot_mut(&mut self, slot: usize) -> Option<(&mut f64, &mut i128, &mut bool, &mut u64)> {
        if slot < INLINE_NUMERIC_SLOTS {
            Some((
                &mut self.sums[slot],
                &mut self.sum_ints[slot],
                &mut self.has_float[slot],
                &mut self.counts[slot],
            ))
        } else {
            let idx = slot - INLINE_NUMERIC_SLOTS;
            let (s, si, hf, c) = &mut **self.extra.as_mut()?;
            if idx < s.len() {
                Some((&mut s[idx], &mut si[idx], &mut hf[idx], &mut c[idx]))
            } else {
                None
            }
        }
    }
    #[inline]
    fn slot_ref(&self, slot: usize) -> Option<(f64, i128, bool, u64)> {
        if slot < INLINE_NUMERIC_SLOTS {
            Some((
                self.sums[slot],
                self.sum_ints[slot],
                self.has_float[slot],
                self.counts[slot],
            ))
        } else {
            let idx = slot - INLINE_NUMERIC_SLOTS;
            let e = self.extra.as_ref()?;
            (idx < e.0.len()).then(|| (e.0[idx], e.1[idx], e.2[idx], e.3[idx]))
        }
    }
    #[inline]
    fn add_slot_value(&mut self, slot: usize, value: &Value) {
        if let Some((s, si, hf, c)) = self.slot_mut(slot) {
            if add_exact_sum_value(s, si, hf, value).is_some() {
                *c += 1;
            }
        }
    }
    #[inline]
    fn add_slot_int(&mut self, slot: usize, val: i128) {
        if let Some((s, si, hf, c)) = self.slot_mut(slot) {
            add_exact_sum_int(s, si, hf, val);
            *c += 1;
        }
    }
    #[inline]
    fn add_slot_float(&mut self, slot: usize, val: f64) {
        if let Some((s, si, hf, c)) = self.slot_mut(slot) {
            add_exact_sum_float(s, *si, hf, val);
            *c += 1;
        }
    }
    #[inline]
    fn slot_exact_sum(&self, slot: usize) -> Value {
        match self.slot_ref(slot) {
            Some((s, si, hf, c)) if c > 0 => exact_sum_to_value(s, si, hf),
            _ => Value::Null,
        }
    }
    #[inline]
    fn slot_avg_value(&self, slot: usize) -> Value {
        match self.slot_ref(slot) {
            Some((s, si, hf, c)) if c > 0 => {
                Value::Float((if hf { s } else { si as f64 }) / c as f64)
            }
            _ => Value::Null,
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
    groups: FastHashMap<SingleGroupKey, FastNumericGroupState>,
    unsupported_value: bool,
    scanned: u32,
}

struct RadixAggEntry {
    key: SingleGroupKey,
    vals: [f64; INLINE_NUMERIC_SLOTS],
    int_vals: [i128; INLINE_NUMERIC_SLOTS],
    valid_mask: u8,
    float_mask: u8,
}

struct RadixScatterAccumulator {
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

pub(super) fn resolve_htap_morsel_plan(db: &RedDB, row_count: usize) -> MorselExecutionPlan {
    if let Some(rt) = db.runtime.get().and_then(|weak| weak.upgrade()) {
        return rt
            .auto_tuning_plan()
            .morsel_execution_plan(row_count, rt.hardware_governor().mode());
    }
    let workers = crate::storage::query::batch::default_htap_workers();
    let plan = MorselExecutionPlan::new(
        workers,
        crate::utils::hardware_envelope::HTAP_DEFAULT_MORSEL_ROWS,
        crate::utils::hardware_envelope::HTAP_MIN_PARALLEL_ROWS,
    );
    if plan.should_parallelize(row_count) {
        plan
    } else {
        MorselExecutionPlan::single_threaded()
    }
}

#[cfg(test)]
thread_local! {
    static FAST_SINGLE_COL_NUMERIC_AGG_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static FAST_UNGROUPED_NUMERIC_AGG_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn fast_single_col_numeric_agg_hits() -> u64 {
    FAST_SINGLE_COL_NUMERIC_AGG_HITS.with(std::cell::Cell::get)
}

#[cfg(test)]
fn fast_ungrouped_numeric_agg_hits() -> u64 {
    FAST_UNGROUPED_NUMERIC_AGG_HITS.with(std::cell::Cell::get)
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

fn build_output_schema<'a>(
    names: impl Iterator<Item = &'a str>,
    cap: usize,
) -> (Arc<Vec<Arc<str>>>, Vec<usize>) {
    let mut schema_names: Vec<Arc<str>> = Vec::with_capacity(cap);
    let mut output_slots: Vec<usize> = Vec::with_capacity(cap);
    for name in names {
        if let Some(pos) = schema_names
            .iter()
            .position(|existing| existing.as_ref() == name)
        {
            output_slots.push(pos);
        } else {
            output_slots.push(schema_names.len());
            schema_names.push(Arc::from(name));
        }
    }
    (Arc::new(schema_names), output_slots)
}

#[allow(clippy::too_many_arguments)]
fn finish_fast_groups<S>(
    mut groups: Vec<(SingleGroupKey, S)>,
    outputs: &[FastAggOutput],
    output_schema: &Arc<Vec<Arc<str>>>,
    order_by: &FastGroupOrderBy,
    offset: Option<u64>,
    limit: Option<u64>,
    build: impl Fn(SingleGroupKey, S) -> Vec<Value>,
) -> UnifiedResult {
    let records = match order_by {
        FastGroupOrderBy::Projected(clauses) => {
            let mut rows: Vec<Vec<Value>> = groups.into_iter().map(|(k, s)| build(k, s)).collect();
            sort_and_trim_fast_projected_rows(&mut rows, clauses, offset, limit);
            rows.into_iter()
                .map(|v| UnifiedRecord::with_schema(Arc::clone(output_schema), v))
                .collect()
        }
        FastGroupOrderBy::None | FastGroupOrderBy::GroupKey { .. } => {
            if let FastGroupOrderBy::GroupKey {
                ascending,
                nulls_first,
            } = order_by
            {
                groups.sort_by(|(l, _), (r, _)| {
                    compare_single_group_key(l, r, *ascending, *nulls_first)
                });
            }
            trim_vec_offset_limit(&mut groups, offset, limit);
            groups
                .into_iter()
                .map(|(k, s)| UnifiedRecord::with_schema(Arc::clone(output_schema), build(k, s)))
                .collect()
        }
    };
    UnifiedResult {
        columns: outputs
            .iter()
            .map(|o| o.output_name().to_string())
            .collect(),
        records,
        ..Default::default()
    }
}

fn radix_scatter_partitions(
    manager: &SegmentManager,
    workers: usize,
    snapshot: Option<&SnapshotContext>,
    group_accessor: &FastEntityAccessor,
    outputs: &[FastAggOutput],
    hasher: SeededFastBuildHasher,
    cancel: &QueryCancellationHandle,
) -> RedDBResult<Option<Vec<Vec<Vec<RadixAggEntry>>>>> {
    use std::sync::atomic::{AtomicBool, Ordering};
    #[cfg(test)]
    TEST_RADIX_GROUP_BY_HITS.with(|c| c.set(c.get() + 1));
    let cancelled_flag = AtomicBool::new(false);
    let cancelled_ref = &cancelled_flag;
    let scattered = manager.scan_fold_with_workers(
        snapshot,
        workers,
        RadixScatterAccumulator::new,
        |local, entity| {
            if local.unsupported_value {
                return;
            }
            if cancel.is_active() {
                local.scanned = local.scanned.wrapping_add(1);
                if (local.scanned & 255) == 0
                    && (cancelled_ref.load(Ordering::Acquire) || cancel.check().is_err())
                {
                    cancelled_ref.store(true, Ordering::Release);
                    local.unsupported_value = true;
                    return;
                }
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
            let mut int_vals = [0i128; INLINE_NUMERIC_SLOTS];
            let (mut valid_mask, mut float_mask) = (0u8, 0u8);
            for output in outputs {
                if let FastAggOutput::Sum { slot, accessor, .. }
                | FastAggOutput::Avg { slot, accessor, .. } = output
                {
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
    if cancelled_flag.load(Ordering::Acquire) {
        cancel.check()?;
    }
    Ok((!scattered.unsupported_value).then_some(scattered.partitions))
}

#[allow(clippy::too_many_arguments)]
fn radix_reduce_partitions<T: Send>(
    partitions: Vec<Vec<Vec<RadixAggEntry>>>,
    workers: usize,
    hasher: SeededFastBuildHasher,
    numeric_slots: usize,
    map_cap: usize,
    cancel: &QueryCancellationHandle,
    emit: impl Fn(&mut Vec<T>, SingleGroupKey, FastNumericGroupState) + Sync,
) -> RedDBResult<Vec<Vec<T>>> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let cancelled_flag = AtomicBool::new(false);
    let next_part = AtomicUsize::new(0);
    let (emit_ref, partitions_ref, next_part_ref, cancelled_ref) =
        (&emit, &partitions, &next_part, &cancelled_flag);
    let batches = super::run_scan_workers(workers, |_| {
        let mut map = FastHashMap::with_capacity_and_hasher(map_cap, hasher);
        let mut out = Vec::new();
        loop {
            if cancel.is_active()
                && (cancelled_ref.load(Ordering::Acquire) || cancel.check().is_err())
            {
                cancelled_ref.store(true, Ordering::Release);
                return out;
            }
            let part_idx = next_part_ref.fetch_add(1, Ordering::Relaxed);
            if part_idx >= partitions_ref.len() {
                break;
            }
            let part_chunks = &partitions_ref[part_idx];
            if part_chunks.iter().all(Vec::is_empty) {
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
                emit_ref(&mut out, key, state);
            }
        }
        out
    });
    if cancelled_flag.load(Ordering::Acquire) {
        cancel.check()?;
    }
    Ok(batches)
}

fn accumulate_fast_numeric_entity(
    local: &mut FastNumericGroupAccumulator,
    entity: &UnifiedEntity,
    group_accessor: &FastEntityAccessor,
    outputs: &[FastAggOutput],
    numeric_slots: usize,
) -> bool {
    let Some(key) = group_accessor
        .get_value(entity)
        .and_then(|v| SingleGroupKey::from_value(v.as_ref()))
    else {
        local.unsupported_value = true;
        return false;
    };
    let group = local
        .groups
        .entry(key)
        .or_insert_with(|| FastNumericGroupState::new(numeric_slots));
    group.rows += 1;
    for output in outputs {
        if let FastAggOutput::Sum { slot, accessor, .. }
        | FastAggOutput::Avg { slot, accessor, .. } = output
        {
            if let Some(value) = accessor.get_value(entity) {
                group.add_slot_value(*slot, value.as_ref());
            }
        }
    }
    true
}

fn try_execute_fast_ungrouped_numeric_aggs(
    db: &RedDB,
    query: &TableQuery,
    manager: &SegmentManager,
    snapshot: Option<&SnapshotContext>,
    projections: &[Projection],
    agg_plan: &CompiledAggPlan,
) -> RedDBResult<Option<SlottedAggState>> {
    let result = try_execute_fast_ungrouped_numeric_aggs_inner(
        db,
        query,
        manager,
        snapshot,
        projections,
        agg_plan,
    )?;
    #[cfg(test)]
    if result.is_some() {
        FAST_UNGROUPED_NUMERIC_AGG_HITS.with(|hits| hits.set(hits.get() + 1));
    }
    Ok(result)
}

fn try_execute_fast_ungrouped_numeric_aggs_inner(
    db: &RedDB,
    query: &TableQuery,
    manager: &SegmentManager,
    snapshot: Option<&SnapshotContext>,
    projections: &[Projection],
    agg_plan: &CompiledAggPlan,
) -> RedDBResult<Option<SlottedAggState>> {
    let numeric_slots = agg_plan
        .proj_slots
        .iter()
        .filter_map(|slot| match *slot {
            ProjSlot::SumCount(idx) => Some(idx + 1),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    if query.as_of.is_some()
        || snapshot
            .is_some_and(|ctx| ctx.is_as_of || ctx.hlc_read.is_some() || ctx.branch.is_some())
        || query.limit_param.is_some()
        || query.offset_param.is_some()
        || query.distinct
        || !query.distinct_on.is_empty()
        || !query.grouping_sets.is_empty()
        || query.sessionize.is_some()
        || projections.is_empty()
        || projections.len() != agg_plan.proj_slots.len()
        || numeric_slots == 0
        || numeric_slots > INLINE_NUMERIC_SLOTS
    {
        return Ok(None);
    }
    let table_name = query.table.as_str();
    if db
        .runtime
        .get()
        .and_then(|weak| weak.upgrade())
        .is_some_and(|rt| rt.is_rls_enabled(table_name))
    {
        return Ok(None);
    }
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let schema_cols = manager.column_schema();
    if schema_cols.as_deref().is_some_and(|cols| {
        cols.iter()
            .any(|col| col == reddb_engine::storage::visibility::MODERATION_STATUS_FIELD)
    }) {
        return Ok(None);
    }
    let Some(conditions) = fast_integer_conditions(
        db,
        query,
        table_name,
        table_alias,
        schema_cols.as_deref().map(Vec::as_slice),
    ) else {
        return Ok(None);
    };
    let mut slot_accessors: Vec<Option<FastEntityAccessor>> =
        (0..numeric_slots).map(|_| None).collect();
    for (projection, slot) in projections.iter().zip(&agg_plan.proj_slots) {
        let Projection::Function(name, args) = projection else {
            return Ok(None);
        };
        let func_name = base_function_name(name);
        match *slot {
            ProjSlot::CountStar if func_name == "COUNT" && projection_is_count_star(args) => {}
            ProjSlot::SumCount(idx)
                if idx < numeric_slots && matches!(func_name, "SUM" | "AVG") =>
            {
                let Some((field, _)) = projection_simple_field_arg(args) else {
                    return Ok(None);
                };
                let Some(accessor) = build_fast_entity_accessor(
                    &field,
                    table_name,
                    table_alias,
                    schema_cols.as_deref().map(Vec::as_slice),
                ) else {
                    return Ok(None);
                };
                slot_accessors[idx] = Some(accessor);
            }
            ProjSlot::Shared
                if (func_name == "COUNT" && projection_is_count_star(args))
                    || (matches!(func_name, "SUM" | "AVG")
                        && projection_simple_field_arg(args).is_some()) => {}
            _ => return Ok(None),
        }
    }
    let mut accessors = Vec::with_capacity(numeric_slots);
    for accessor in slot_accessors {
        let Some(accessor) = accessor else {
            return Ok(None);
        };
        accessors.push(accessor);
    }
    query_budget::charge(0)?;
    let cancel = QueryCancellationHandle::capture();
    cancel.check()?;
    let finish_state = |state: FastNumericGroupState| -> RedDBResult<Option<SlottedAggState>> {
        query_budget::charge(0)?;
        let mut slotted = SlottedAggState::new(agg_plan);
        slotted.count = state.rows;
        for slot in 0..numeric_slots {
            if let Some((s, si, hf, c)) = state.slot_ref(slot) {
                if hf {
                    slotted.set_sum_float(slot, s, c);
                } else {
                    slotted.set_sum_int(slot, si, c);
                }
            }
        }
        Ok(Some(slotted))
    };
    if manager.has_backing() {
        if !accessors.iter().all(|a| {
            matches!(
                a.fallback,
                EntityFieldKind::RowField(_) | EntityFieldKind::RowFieldFast { .. }
            )
        }) {
            return Ok(None);
        }
        let mut agg_col_names = [""; MAX_PROJECTED_AGG_SLOTS];
        let mut agg_col_indices = [None; MAX_PROJECTED_AGG_SLOTS];
        for (slot, accessor) in accessors.iter().enumerate() {
            agg_col_names[slot] = accessor.name.as_str();
            agg_col_indices[slot] = accessor.schema_idx.map(usize::from);
        }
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
            ranges.push(ProjectedRange {
                slot,
                low: condition.low,
                high: condition.high,
            });
        }
        let spec = GroupAggProjectionSpec {
            group_col_name: agg_col_names[0],
            group_col_idx: agg_col_indices[0],
            agg_col_names,
            agg_col_indices,
            agg_slot_count: projected_slots,
            compared_slots,
            exact_slots: (1u8 << numeric_slots) - 1,
        };
        let direct_cols: Option<(&Arc<Vec<String>>, Vec<(usize, usize)>)> = if conditions.is_empty()
        {
            schema_cols.as_ref().and_then(|schema| {
                let mut cols = Vec::with_capacity(numeric_slots);
                for (slot, accessor) in accessors.iter().enumerate() {
                    cols.push((slot, usize::from(accessor.schema_idx?)));
                }
                Some((schema, cols))
            })
        } else {
            None
        };
        let mut state = FastNumericGroupState::new(numeric_slots);
        let mut bail = false;
        let mut abort_err: Option<RedDBError> = None;
        let mut scanned = 0u32;
        let scan_res =
            manager.try_scan_projected_for_group_agg(snapshot, usize::MAX, &spec, |item| {
                if cancel.is_active() && (scanned & 255) == 0 {
                    if let Err(err) = cancel.check() {
                        abort_err = Some(err);
                        return false;
                    }
                }
                scanned = scanned.wrapping_add(1);
                match item {
                    ProjectedGroupScanItem::Projected(row) => {
                        if !ranges
                            .iter()
                            .all(|range| range.admits_projected(row.agg_values[range.slot]))
                        {
                            return true;
                        }
                        state.rows += 1;
                        for slot in 0..numeric_slots {
                            if let Some(num) = row.agg_values[slot] {
                                if (row.float_slots & (1u8 << slot)) != 0 {
                                    state.add_slot_float(slot, num);
                                } else {
                                    state.add_slot_int(slot, num as i128);
                                }
                            }
                        }
                        true
                    }
                    ProjectedGroupScanItem::Entity(entity) => {
                        let Some(row) = entity.data.as_row() else {
                            bail = true;
                            return false;
                        };
                        if let Some((schema_arc, cols)) = &direct_cols {
                            if row.named.is_none()
                                && row.columns.len() == schema_arc.len()
                                && row
                                    .schema
                                    .as_ref()
                                    .is_some_and(|s| Arc::ptr_eq(s, schema_arc))
                            {
                                for &(slot, col_idx) in cols {
                                    match &row.columns[col_idx] {
                                        Value::Integer(n) | Value::BigInt(n) => {
                                            state.add_slot_int(slot, i128::from(*n));
                                        }
                                        Value::UnsignedInteger(u) => {
                                            state.add_slot_int(slot, i128::from(*u));
                                        }
                                        Value::Float(f) => {
                                            state.add_slot_float(slot, *f);
                                        }
                                        Value::Decimal(raw) => {
                                            state.add_slot_float(
                                                slot,
                                                reddb_types::types::decimal_to_f64(*raw),
                                            );
                                        }
                                        Value::Boolean(b) => {
                                            state.add_slot_int(slot, i128::from(*b));
                                        }
                                        Value::Null => {}
                                        Value::Secret(_) => {
                                            bail = true;
                                            return false;
                                        }
                                        _ => {}
                                    }
                                }
                                state.rows += 1;
                                return true;
                            }
                        }
                        if row.named.is_none() && row.schema.is_none() {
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
                        state.rows += 1;
                        for (slot, accessor) in accessors.iter().enumerate() {
                            if let Some(value) = accessor.get_value(entity) {
                                if matches!(value.as_ref(), Value::Secret(_)) {
                                    bail = true;
                                    return false;
                                }
                                state.add_slot_value(slot, value.as_ref());
                            }
                        }
                        true
                    }
                }
            });
        if let Some(err) = abort_err {
            return Err(err);
        }
        scan_res.map_err(RedDBError::from)?;
        if bail {
            return Ok(None);
        }
        return finish_state(state);
    }
    let Some(row_schema_arc) = schema_cols.as_ref() else {
        return Ok(None);
    };
    let row_schema_len = row_schema_arc.len();
    let mut agg_cols = Vec::with_capacity(numeric_slots);
    for (slot, accessor) in accessors.iter().enumerate() {
        let Some(col_idx) = accessor.schema_idx else {
            return Ok(None);
        };
        agg_cols.push((slot, col_idx as usize));
    }
    if !conditions
        .iter()
        .all(|condition| condition.accessor.schema_idx.is_some())
    {
        return Ok(None);
    }
    struct LocalScalarAcc {
        state: FastNumericGroupState,
        bail: bool,
        scanned: u32,
    }
    let morsel_plan = resolve_htap_morsel_plan(db, manager.count());
    let lease = (morsel_plan.workers > 1)
        .then(|| super::try_scan_workers(db, morsel_plan.workers))
        .flatten();
    let workers = lease.as_ref().map_or(1, |w| w.workers);
    let cancelled_flag = std::sync::atomic::AtomicBool::new(false);
    let cancelled_ref = &cancelled_flag;
    let combined = manager.scan_fold_with_workers(
        snapshot,
        workers,
        || LocalScalarAcc {
            state: FastNumericGroupState::new(numeric_slots),
            bail: false,
            scanned: 0,
        },
        |local, entity| {
            if local.bail {
                return;
            }
            if cancel.is_active() {
                local.scanned = local.scanned.wrapping_add(1);
                if (local.scanned & 255) == 0
                    && (cancelled_ref.load(std::sync::atomic::Ordering::Acquire)
                        || cancel.check().is_err())
                {
                    cancelled_ref.store(true, std::sync::atomic::Ordering::Release);
                    local.bail = true;
                    return;
                }
            }
            let Some(row) = entity.data.as_row() else {
                local.bail = true;
                return;
            };
            if row.named.is_none()
                && row.columns.len() == row_schema_len
                && row
                    .schema
                    .as_ref()
                    .is_some_and(|s| Arc::ptr_eq(s, row_schema_arc))
            {
                for condition in &conditions {
                    match condition.admits(entity) {
                        Some(true) => {}
                        Some(false) => return,
                        None => {
                            local.bail = true;
                            return;
                        }
                    }
                }
                for &(slot, col_idx) in &agg_cols {
                    match &row.columns[col_idx] {
                        Value::Integer(n) | Value::BigInt(n) => {
                            local.state.add_slot_int(slot, i128::from(*n));
                        }
                        Value::UnsignedInteger(u) => {
                            local.state.add_slot_int(slot, i128::from(*u));
                        }
                        Value::Float(f) => {
                            local.state.add_slot_float(slot, *f);
                        }
                        Value::Decimal(raw) => {
                            local
                                .state
                                .add_slot_float(slot, reddb_types::types::decimal_to_f64(*raw));
                        }
                        Value::Boolean(b) => {
                            local.state.add_slot_int(slot, i128::from(*b));
                        }
                        Value::Null => {}
                        Value::Secret(_) => {
                            local.bail = true;
                            return;
                        }
                        _ => {}
                    }
                }
                local.state.rows += 1;
                return;
            }
            if row.named.is_none() && row.schema.is_none() {
                local.bail = true;
                return;
            }
            for condition in &conditions {
                match condition.admits(entity) {
                    Some(true) => {}
                    Some(false) => return,
                    None => {
                        local.bail = true;
                        return;
                    }
                }
            }
            for (slot, accessor) in accessors.iter().enumerate() {
                if let Some(value) = accessor.get_value(entity) {
                    if matches!(value.as_ref(), Value::Secret(_)) {
                        local.bail = true;
                        return;
                    }
                    local.state.add_slot_value(slot, value.as_ref());
                }
            }
            local.state.rows += 1;
        },
        |mut a, b| {
            a.bail |= b.bail;
            if !a.bail {
                a.state.merge(b.state);
            }
            a
        },
    );
    drop(lease);
    if cancelled_flag.load(std::sync::atomic::Ordering::Acquire) {
        cancel.check()?;
    }
    if combined.bail || manager.has_backing() {
        return Ok(None);
    }
    finish_state(combined.state)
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
        || query.has_expansion()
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
    let (output_schema, output_slots) = build_output_schema(
        outputs.iter().map(FastAggOutput::output_name),
        outputs.len() + 1,
    );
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
    let cancel = QueryCancellationHandle::capture();
    cancel.check()?;
    let max_groups = materialization_limit::max_materialized_rows(db)?;
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let hasher = SeededFastBuildHasher::new();
    let morsel_plan = resolve_htap_morsel_plan(db, manager.count());
    let single_seg_resident_direct = !has_backing
        && single_seg_direct_group_by_enabled()
        && manager.has_at_most_one_resident_segment();
    let finish_table = |table: FastSingleGroupTable| {
        table.into_result(
            &outputs,
            &output_slots,
            &output_schema,
            schema_len,
            &order_by,
            query.offset,
            query.limit,
        )
    };
    if has_backing {
        if numeric_slots > INLINE_NUMERIC_SLOTS
            || !matches!(
                group_accessor.fallback,
                EntityFieldKind::RowField(_) | EntityFieldKind::RowFieldFast { .. }
            )
        {
            return Ok(None);
        }
        let mut agg_col_names = [""; MAX_PROJECTED_AGG_SLOTS];
        let mut agg_col_indices = [None; MAX_PROJECTED_AGG_SLOTS];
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
                        EntityFieldKind::RowField(_) | EntityFieldKind::RowFieldFast { .. }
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
            ranges.push(ProjectedRange {
                slot,
                low: condition.low,
                high: condition.high,
            });
        }
        let spec = GroupAggProjectionSpec {
            group_col_name: group_accessor.name.as_str(),
            group_col_idx: group_accessor.schema_idx.map(usize::from),
            agg_col_names,
            agg_col_indices,
            agg_slot_count: projected_slots,
            compared_slots,
            exact_slots: 0,
        };
        let budget_active = function_budget::active();
        if budget_active {
            function_budget::charge(0)?;
        }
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
        if projected_slots <= crate::storage::elastic_projection::MAX_ELASTIC_AGG_SLOTS {
            if let Some(rt) = db.runtime.get().and_then(|weak| weak.upgrade()) {
                if !rt.is_rls_enabled(table_name) {
                    let proj_cache =
                        Arc::clone(&rt.inner.memory_accounting).elastic_sql_projections();
                    let req = ElasticProjectionRequest {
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
                        0,
                        numeric_slots,
                        slot_is_float,
                        max_groups,
                        hasher,
                    );
                    let mut text_slots = [u16::MAX; INDEXED_TEXT_GROUPS];
                    let mut elastic_bail = false;
                    let mut elastic_scanned = 0u32;
                    let lease = if budget_active {
                        None
                    } else {
                        super::try_scan_workers(db, morsel_plan.workers)
                    };
                    match proj_cache.try_execute_backed_agg(
                        &manager,
                        snapshot.as_ref(),
                        &req,
                        numeric_slots,
                        &ranges,
                        lease.as_ref().map_or(1, |w| w.workers),
                        !budget_active,
                        max_groups,
                        &cancel,
                        |row| {
                            if budget_active {
                                function_budget::charge(1)?;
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
                            if !elastic_table.update_elastic_group(&mut text_slots, row)? {
                                elastic_bail = true;
                                return Ok(false);
                            }
                            Ok(true)
                        },
                    )? {
                        ElasticProjectionScanOutcome::Handled(Some(folded)) => {
                            let groups: Vec<(SingleGroupKey, ElasticParallelIntGroupState)> =
                                folded
                                    .into_iter()
                                    .map(|(k, st)| {
                                        let sk = match k {
                                            ElasticFoldGroupKey::Null => SingleGroupKey::Null,
                                            ElasticFoldGroupKey::Bool(b) => SingleGroupKey::Bool(b),
                                            ElasticFoldGroupKey::Int(n) => SingleGroupKey::Int(n),
                                            ElasticFoldGroupKey::BigInt(n) => {
                                                SingleGroupKey::BigInt(n)
                                            }
                                            ElasticFoldGroupKey::UInt(u) => SingleGroupKey::UInt(u),
                                            ElasticFoldGroupKey::Text(s) => SingleGroupKey::Text(s),
                                        };
                                        (sk, st)
                                    })
                                    .collect();
                            return Ok(Some(finish_fast_groups(
                                groups,
                                &outputs,
                                &output_schema,
                                &order_by,
                                query.offset,
                                query.limit,
                                |key, state| {
                                    let mut group_val = Some(key.into_value());
                                    let mut values = vec![Value::Null; schema_len];
                                    for (output, &col_idx) in
                                        outputs.iter().zip(output_slots.iter())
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
                                                } else if let Ok(n) =
                                                    i64::try_from(state.sums[*slot])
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
                                },
                            )));
                        }
                        ElasticProjectionScanOutcome::Handled(None) => {
                            if budget_active {
                                function_budget::charge(0)?;
                            }
                            if !elastic_bail {
                                return Ok(Some(finish_table(elastic_table)));
                            }
                        }
                        ElasticProjectionScanOutcome::Fallback => {}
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
                    if let Err(err) = function_budget::charge(1) {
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
                    ProjectedGroupScanItem::Projected(row) => {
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
                    ProjectedGroupScanItem::Entity(entity) => {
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
                            MAX_PROJECTED_AGG_SLOTS] = Default::default();
                        for &(slot, accessor) in &agg_accessors {
                            agg_cows[slot] = accessor.get_value(entity);
                        }
                        let mut agg_refs = [None; MAX_PROJECTED_AGG_SLOTS];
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
            function_budget::charge(0)?;
        }
        if bail {
            return Ok(None);
        }
        return Ok(Some(finish_table(table)));
    }
    let mut lease = if single_seg_resident_direct {
        None
    } else {
        super::try_scan_workers(db, morsel_plan.workers)
    };
    let use_radix = lease.is_some()
        && numeric_slots <= INLINE_NUMERIC_SLOTS
        && manager.count() >= RADIX_AGG_MIN_ROWS;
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
                drop(lease.take());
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
                            .is_none_or(|s| Arc::ptr_eq(s, row_schema_arc))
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
                    let mut agg_refs = [None; MAX_PROJECTED_AGG_SLOTS];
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
                    return Ok(Some(finish_table(table)));
                }
            }
        }
    }
    if !conditions.is_empty() {
        return Ok(None);
    }
    if max_groups < manager.count() {
        return Ok(None);
    }
    let workers = lease.as_ref().map_or(1, |w| w.workers);
    if use_radix && matches!(order_by, FastGroupOrderBy::None) {
        let Some(partitions) = radix_scatter_partitions(
            &manager,
            workers,
            snapshot.as_ref(),
            &group_accessor,
            &outputs,
            hasher,
            &cancel,
        )?
        else {
            return Ok(None);
        };
        let workers = workers.min(RADIX_AGG_PARTITIONS);
        let part_batches = radix_reduce_partitions(
            partitions,
            workers,
            hasher,
            numeric_slots,
            512,
            &cancel,
            |out, key, state| {
                let values = FastSingleGroupTable::materialize_values(
                    key,
                    state,
                    &outputs,
                    &output_slots,
                    schema_len,
                );
                out.push(UnifiedRecord::with_schema(
                    Arc::clone(&output_schema),
                    values,
                ));
            },
        )?;
        let total_groups: usize = part_batches.iter().map(Vec::len).sum();
        materialization_limit::guard(db, "aggregation", total_groups)?;
        let mut records = Vec::with_capacity(total_groups);
        for mut batch in part_batches {
            records.append(&mut batch);
        }
        trim_vec_offset_limit(&mut records, query.offset, query.limit);
        return Ok(Some(UnifiedResult {
            columns: outputs
                .iter()
                .map(|o| o.output_name().to_string())
                .collect(),
            records,
            ..Default::default()
        }));
    }
    let groups: Vec<(SingleGroupKey, FastNumericGroupState)> = if use_radix {
        let Some(partitions) = radix_scatter_partitions(
            &manager,
            workers,
            snapshot.as_ref(),
            &group_accessor,
            &outputs,
            hasher,
            &cancel,
        )?
        else {
            return Ok(None);
        };
        let workers = workers.min(RADIX_AGG_PARTITIONS);
        let part_batches = radix_reduce_partitions(
            partitions,
            workers,
            hasher,
            numeric_slots,
            256,
            &cancel,
            |out, key, state| out.push((key, state)),
        )?;
        let mut results = Vec::new();
        for mut batch in part_batches {
            results.append(&mut batch);
        }
        results
    } else if workers <= 1 {
        let mut local = FastNumericGroupAccumulator {
            groups: FastHashMap::with_hasher(hasher),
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
            accumulate_fast_numeric_entity(
                &mut local,
                entity,
                &group_accessor,
                &outputs,
                numeric_slots,
            )
        });
        if let Some(err) = cancel_err {
            return Err(err);
        }
        if local.unsupported_value {
            return Ok(None);
        }
        local.groups.into_iter().collect()
    } else {
        use std::sync::atomic::{AtomicBool, Ordering};
        let cancelled_flag = AtomicBool::new(false);
        let cancelled_ref = &cancelled_flag;
        let acc = manager.scan_fold_with_workers(
            snapshot.as_ref(),
            workers,
            || FastNumericGroupAccumulator {
                groups: FastHashMap::with_hasher(hasher),
                unsupported_value: false,
                scanned: 0,
            },
            |local, entity| {
                if local.unsupported_value {
                    return;
                }
                if cancel.is_active() {
                    local.scanned = local.scanned.wrapping_add(1);
                    if (local.scanned & 255) == 0
                        && (cancelled_ref.load(Ordering::Acquire) || cancel.check().is_err())
                    {
                        cancelled_ref.store(true, Ordering::Release);
                        local.unsupported_value = true;
                        return;
                    }
                }
                let _ = accumulate_fast_numeric_entity(
                    local,
                    entity,
                    &group_accessor,
                    &outputs,
                    numeric_slots,
                );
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
        if cancelled_flag.load(Ordering::Acquire) {
            cancel.check()?;
        }
        if acc.unsupported_value {
            return Ok(None);
        }
        acc.groups.into_iter().collect()
    };
    materialization_limit::guard(db, "aggregation", groups.len())?;
    Ok(Some(finish_fast_groups(
        groups,
        &outputs,
        &output_schema,
        &order_by,
        query.offset,
        query.limit,
        |key, state| {
            FastSingleGroupTable::materialize_values(
                key,
                state,
                &outputs,
                &output_slots,
                schema_len,
            )
        },
    )))
}

fn covering_btree_query_allowed(
    db: &RedDB,
    rt: &crate::RedDBRuntime,
    snapshot: Option<&SnapshotContext>,
    query: &TableQuery,
    index_store: &IndexStore,
) -> bool {
    let table_name = query.table.as_str();
    let Some(manager) = db.store().get_collection(table_name) else {
        return false;
    };
    !(query.as_of.is_some()
        || db.collection_has_timed_visibility(table_name)
        || rt.is_rls_enabled(table_name)
        || masking::active_table_has_masking(table_name)
        || rt
            .collection_moderate_policy(table_name)
            .is_some_and(|p| p.sync_gate)
        || rt.vcs_is_versioned(table_name).unwrap_or(true)
        || !super::runtime_indexes_queryable(table_name, index_store)
        || index_store.indexed_mutation_active_for(table_name)
        || !index_store.await_insert_publications(table_name, snapshot.map(|ctx| &ctx.snapshot))
        || !crate::runtime::paged_btree_index::snapshot_matches_table_index(
            rt, snapshot, table_name, &manager,
        ))
}

#[allow(clippy::too_many_arguments)]
fn try_execute_covering_btree_ordered_agg(
    db: &RedDB,
    rt: &crate::RedDBRuntime,
    manager: &SegmentManager,
    snapshot: Option<&SnapshotContext>,
    query: &TableQuery,
    group_col: &str,
    outputs: &[FastAggOutput],
    output_slots: &[usize],
    output_schema: &Arc<Vec<Arc<str>>>,
    schema_len: usize,
    order_by: &FastGroupOrderBy,
    agg_cols: &[&str],
    max_groups: usize,
    budget_active: bool,
    cancel: &QueryCancellationHandle,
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
    let elastic_enabled = Arc::clone(&rt.inner.memory_accounting)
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
        function_budget::charge(0)?;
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
            UnifiedRecord::with_schema(Arc::clone(output_schema), values)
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
    SingleRange {
        col: String,
        low: Value,
        high: Value,
    },
    PrefixAndRange {
        prefix_col: String,
        prefix_val: Value,
        range_col: String,
        low: Value,
        high: Value,
    },
}

fn extract_subtree_filter_shape(
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> Option<SubtreeFilterShape> {
    use reddb_rql::ast::CompareOp;
    let match_table_col = |field: &FieldRef| -> Option<String> {
        match field {
            FieldRef::TableColumn { table, column }
                if table.is_empty() || table == table_name || table == table_alias =>
            {
                Some(column.clone())
            }
            _ => None,
        }
    };
    struct ColBound {
        col: String,
        low: Option<Value>,
        high: Option<Value>,
        exact_eq: Option<Value>,
    }
    fn merge_bound(a: Option<Value>, b: Option<Value>, keep_max: bool) -> Option<Option<Value>> {
        match (a, b) {
            (None, other) | (other, None) => Some(other),
            (Some(x), Some(y)) => {
                let kx = reddb_types::value_to_canonical_key(&x)?;
                let ky = reddb_types::value_to_canonical_key(&y)?;
                if kx.family() != ky.family() {
                    return None;
                }
                let take_x = if keep_max { kx >= ky } else { kx <= ky };
                Some(Some(if take_x { x } else { y }))
            }
        }
    }
    fn push_bound(
        cols: &mut Vec<ColBound>,
        col: String,
        add_lo: Option<Value>,
        add_hi: Option<Value>,
        eq_val: Option<Value>,
    ) -> Option<()> {
        if let Some(entry) = cols.iter_mut().find(|c| c.col == col) {
            entry.low = merge_bound(entry.low.take(), add_lo, true)?;
            entry.high = merge_bound(entry.high.take(), add_hi, false)?;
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
    fn collect_conjuncts(
        filter: &Filter,
        match_col: &impl Fn(&FieldRef) -> Option<String>,
        cols: &mut Vec<ColBound>,
    ) -> Option<()> {
        match filter {
            Filter::And(left, right) => {
                collect_conjuncts(left, match_col, cols)?;
                collect_conjuncts(right, match_col, cols)
            }
            Filter::Between { field, low, high } => {
                if matches!(low, Value::Null) || matches!(high, Value::Null) {
                    return None;
                }
                push_bound(
                    cols,
                    match_col(field)?,
                    Some(low.clone()),
                    Some(high.clone()),
                    None,
                )
            }
            Filter::Compare { field, op, value } => {
                if matches!(value, Value::Null) {
                    return None;
                }
                let (lo, hi, eq) = match op {
                    CompareOp::Ge => (Some(value.clone()), None, None),
                    CompareOp::Le => (None, Some(value.clone()), None),
                    CompareOp::Eq => (
                        Some(value.clone()),
                        Some(value.clone()),
                        Some(value.clone()),
                    ),
                    _ => return None,
                };
                push_bound(cols, match_col(field)?, lo, hi, eq)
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
            let (second, first) = (cols.pop()?, cols.pop()?);
            let pair = |p: &ColBound, r: &ColBound| {
                Some(SubtreeFilterShape::PrefixAndRange {
                    prefix_col: p.col.clone(),
                    prefix_val: p.exact_eq.clone()?,
                    range_col: r.col.clone(),
                    low: r.low.clone()?,
                    high: r.high.clone()?,
                })
            };
            pair(&first, &second).or_else(|| pair(&second, &first))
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

fn validate_subtree_range_bounds(
    contract: &crate::physical::CollectionContract,
    col: &str,
    low: &Value,
    high: &Value,
) -> Option<()> {
    let decl = contract.declared_columns.iter().find(|c| c.name == col)?;
    if !declared_col_matches_bound_family(&decl.data_type, low)
        || !declared_col_matches_bound_family(&decl.data_type, high)
    {
        return None;
    }
    let low_key = reddb_types::value_to_canonical_key(low)?;
    let high_key = reddb_types::value_to_canonical_key(high)?;
    (low_key.family() == high_key.family() && low_key <= high_key).then_some(())
}

struct ParsedSubtreeOutputs {
    outputs: Vec<(String, SubtreeAggOutputKind)>,
    agg_col: Option<String>,
    group_aliases: Vec<String>,
    need_sum: bool,
    need_extremes: bool,
}

fn parse_subtree_outputs(
    projections: &[Projection],
    contract: &crate::physical::CollectionContract,
    table_name: &str,
    table_alias: &str,
    group_col: Option<&str>,
) -> Option<ParsedSubtreeOutputs> {
    if projections.is_empty() {
        return None;
    }
    let mut outputs = Vec::with_capacity(projections.len());
    let mut agg_col: Option<String> = None;
    let mut group_aliases = Vec::new();
    let (mut saw_agg, mut need_sum, mut need_extremes) = (false, false, false);
    for projection in projections {
        if let Some(gcol) = group_col {
            if projection_matches_group_col(projection, gcol) {
                let out_name = projection_name(projection);
                group_aliases.push(out_name.clone());
                outputs.push((out_name, SubtreeAggOutputKind::GroupKey));
                continue;
            }
        }
        let Projection::Function(func, args) = projection else {
            return None;
        };
        if aggregate_filter_projection(args).is_some() {
            return None;
        }
        let func_name = base_function_name(func);
        let col_key = aggregate_argument_key(args)?;
        let output_name = aggregate_output_name(projection, func_name, &col_key);
        let kind = match func_name {
            "COUNT" if projection_is_count_star(args) => SubtreeAggOutputKind::CountStar,
            "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" => {
                let (field, col_name) = projection_simple_field_arg(args)?;
                if let FieldRef::TableColumn { table, .. } = &field {
                    if !table.is_empty() && table != table_name && table != table_alias {
                        return None;
                    }
                }
                if !contract.declared_columns.iter().any(|c| c.name == col_name) {
                    return None;
                }
                if let Some(existing) = agg_col.as_deref() {
                    if existing != col_name {
                        return None;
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
                    _ => return None,
                }
            }
            _ => return None,
        };
        saw_agg = true;
        outputs.push((output_name, kind));
    }
    saw_agg.then_some(ParsedSubtreeOutputs {
        outputs,
        agg_col,
        group_aliases,
        need_sum,
        need_extremes,
    })
}

fn subtree_summary_allowed(
    db: &RedDB,
    query: &TableQuery,
    index_store: &IndexStore,
) -> Option<crate::RedDBRuntime> {
    use crate::runtime::paged_btree_index::subtree_summary::{
        record_subtree_fallback, SubtreeFallbackReason,
    };
    let table_name = query.table.as_str();
    if masking::active_table_has_masking(table_name)
        || db.collection_has_timed_visibility(table_name)
    {
        return None;
    }
    let rt = db.runtime.get()?.upgrade()?;
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let manager = db.store().get_collection(table_name)?;
    if !crate::runtime::paged_btree_index::snapshot_matches_table_index(
        &rt,
        snapshot.as_ref(),
        table_name,
        &manager,
    ) || index_store.indexed_mutation_active_for(table_name)
    {
        record_subtree_fallback(SubtreeFallbackReason::ActiveTransaction);
        return None;
    }
    covering_btree_query_allowed(db, &rt, snapshot.as_ref(), query, index_store).then_some(rt)
}

fn subtree_summary_values(
    outputs: &[(String, SubtreeAggOutputKind)],
    output_slots: &[usize],
    schema_len: usize,
    group_val: Option<&Value>,
    summary: &crate::runtime::paged_btree_index::subtree_summary::NumericSummaryCell,
) -> Vec<Value> {
    use crate::runtime::paged_btree_index::subtree_summary::NumericOrderedValue;
    let mut values = vec![Value::Null; schema_len];
    for ((_, kind), &slot) in outputs.iter().zip(output_slots.iter()) {
        values[slot] = match kind {
            SubtreeAggOutputKind::GroupKey => group_val.cloned().unwrap_or(Value::Null),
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
    values
}

fn subtree_common_query_eligible(query: &TableQuery, exists: Option<&ExistsEvaluator<'_>>) -> bool {
    use reddb_rql::ast::TableSource;
    crate::runtime::paged_btree_index::btree_subtree_summary_enabled()
        && exists.is_none()
        && matches!(query.source, None | Some(TableSource::Name(_)))
        && query.as_of.is_none()
        && !query.has_expansion()
        && query.sessionize.is_none()
        && !query.distinct
        && query.distinct_on.is_empty()
        && query.grouping_sets.is_empty()
        && query.limit_param.is_none()
        && query.offset_param.is_none()
        && effective_table_having_filter(query).is_none()
        && !function_budget::stored_function_active()
}

fn subtree_table_contract(
    db: &RedDB,
    table_name: &str,
) -> Option<crate::physical::CollectionContract> {
    let contract = db.collection_contract(table_name)?;
    (contract.declared_model == CollectionModel::TABLE
        && !contract.declared_columns.is_empty()
        && !contract
            .declared_columns
            .iter()
            .any(|col| col.data_type.eq_ignore_ascii_case("secret")))
    .then_some(contract)
}

fn try_execute_btree_subtree_range_agg(
    db: &RedDB,
    query: &TableQuery,
    index_store: &IndexStore,
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<Option<UnifiedResult>> {
    use crate::runtime::paged_btree_index::{
        as_slices, encode_compound_prefix_range_bounds, encode_prefix_between_bounds,
        subtree_summary::SubtreeSummaryConfig, SubtreeRangeAggRequest,
    };
    if !subtree_common_query_eligible(query, exists)
        || query.limit == Some(0)
        || query.offset.is_some_and(|o| o > 0)
        || !query.order_by.is_empty()
        || !effective_table_group_by_exprs(query).is_empty()
    {
        return Ok(None);
    }
    let Some(filter) = super::bound_table_filter(db, query) else {
        return Ok(None);
    };
    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let Some(contract) = subtree_table_contract(db, table_name) else {
        return Ok(None);
    };
    let Some(filter_shape) = extract_subtree_filter_shape(&filter, table_name, table_alias) else {
        return Ok(None);
    };
    let (prefix_col_opt, range_col, lower_owned, upper_owned) = match filter_shape {
        SubtreeFilterShape::SingleRange { col, low, high } => {
            if validate_subtree_range_bounds(&contract, &col, &low, &high).is_none() {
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
            let Some(pdecl) = contract
                .declared_columns
                .iter()
                .find(|c| c.name == prefix_col)
            else {
                return Ok(None);
            };
            if !declared_col_matches_bound_family(&pdecl.data_type, &prefix_val)
                || validate_subtree_range_bounds(&contract, &range_col, &low, &high).is_none()
            {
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
    let Some(parsed) =
        parse_subtree_outputs(&projections, &contract, table_name, table_alias, None)
    else {
        return Ok(None);
    };
    let Some(rt) = subtree_summary_allowed(db, query, index_store) else {
        return Ok(None);
    };
    let req = SubtreeRangeAggRequest {
        table: table_name,
        index_name: None,
        prefix_col: prefix_col_opt.as_deref(),
        range_col: Some(range_col.as_str()),
        agg_col: parsed.agg_col.as_deref().unwrap_or(range_col.as_str()),
        lower: as_slices(&lower_owned),
        upper: as_slices(&upper_owned),
        need_extremes: parsed.need_extremes,
        need_sum: parsed.need_sum,
        config: SubtreeSummaryConfig::default(),
    };
    let cancel = QueryCancellationHandle::capture();
    cancel.check()?;
    let Ok(res) = index_store.paged_btree_subtree_range_agg(&rt, &req, &cancel)? else {
        return Ok(None);
    };
    if !res.telemetry.used_summary {
        return Ok(None);
    }
    #[cfg(test)]
    crate::runtime::paged_btree_index::record_last_subtree_agg_telemetry(res.telemetry);
    let (output_schema, output_slots) = build_output_schema(
        parsed.outputs.iter().map(|(n, _)| n.as_str()),
        parsed.outputs.len(),
    );
    let values = subtree_summary_values(
        &parsed.outputs,
        &output_slots,
        output_schema.len(),
        None,
        &res.summary,
    );
    Ok(Some(UnifiedResult {
        columns: parsed.outputs.into_iter().map(|(name, _)| name).collect(),
        records: vec![UnifiedRecord::with_schema(output_schema, values)],
        ..Default::default()
    }))
}

fn try_execute_btree_subtree_grouped_agg(
    db: &RedDB,
    query: &TableQuery,
    index_store: &IndexStore,
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<Option<UnifiedResult>> {
    use crate::runtime::paged_btree_index::{
        encode_single_bound, subtree_summary::SubtreeSummaryConfig, SubtreeGroupedAggRequest,
    };
    if !subtree_common_query_eligible(query, exists) {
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
    let Some(contract) = subtree_table_contract(db, table_name) else {
        return Ok(None);
    };
    if !contract
        .declared_columns
        .iter()
        .any(|c| c.name == group_col)
    {
        return Ok(None);
    }
    let (range_col_opt, v_range_owned) = if let Some(filter) = super::bound_table_filter(db, query)
    {
        let Some(SubtreeFilterShape::SingleRange {
            col: r_col,
            low: low_val,
            high: high_val,
        }) = extract_subtree_filter_shape(&filter, table_name, table_alias)
        else {
            return Ok(None);
        };
        if r_col == group_col
            || validate_subtree_range_bounds(&contract, &r_col, &low_val, &high_val).is_none()
        {
            return Ok(None);
        }
        let (Some(lo), Some(hi)) = (
            encode_single_bound(&low_val),
            encode_single_bound(&high_val),
        ) else {
            return Ok(None);
        };
        (Some(r_col), Some((lo, hi)))
    } else {
        (None, None)
    };
    let projections = effective_table_projections(query);
    let Some(parsed) = parse_subtree_outputs(
        &projections,
        &contract,
        table_name,
        table_alias,
        Some(&group_col),
    ) else {
        return Ok(None);
    };
    let (ascending, nulls_first) = match query.order_by.as_slice() {
        [] => (true, true),
        [clause] => {
            let field = match &clause.expr {
                Some(Expr::Column { field, .. }) => Some(field),
                None => Some(&clause.field),
                Some(_) => None,
            };
            let matches_group = matches!(
                field,
                Some(FieldRef::TableColumn { table, column })
                    if (table.is_empty() || table == table_name || table == table_alias)
                        && (column == &group_col
                            || (table.is_empty() && parsed.group_aliases.iter().any(|a| a == column)))
            );
            if !matches_group {
                return Ok(None);
            }
            (clause.ascending, clause.nulls_first)
        }
        _ => return Ok(None),
    };
    let Some(rt) = subtree_summary_allowed(db, query, index_store) else {
        return Ok(None);
    };
    let req = SubtreeGroupedAggRequest {
        table: table_name,
        group_col: group_col.as_str(),
        range_col: range_col_opt.as_deref(),
        v_range: v_range_owned
            .as_ref()
            .map(|(lo, hi)| (lo.as_slice(), hi.as_slice())),
        agg_col: parsed
            .agg_col
            .as_deref()
            .or(range_col_opt.as_deref())
            .unwrap_or(group_col.as_str()),
        ascending,
        nulls_first,
        offset: query.offset.map(|o| o as usize).unwrap_or(0),
        limit: query.limit.map(|l| l as usize),
        max_groups: materialization_limit::max_materialized_rows(db)?,
        need_extremes: parsed.need_extremes,
        need_sum: parsed.need_sum,
        config: SubtreeSummaryConfig::default(),
    };
    let cancel = QueryCancellationHandle::capture();
    cancel.check()?;
    let Ok(res) = index_store.paged_btree_subtree_grouped_agg(&rt, &req, &cancel)? else {
        return Ok(None);
    };
    if !res.telemetry.used_summary {
        return Ok(None);
    }
    #[cfg(test)]
    crate::runtime::paged_btree_index::record_last_subtree_agg_telemetry(res.telemetry);
    let (output_schema, output_slots) = build_output_schema(
        parsed.outputs.iter().map(|(n, _)| n.as_str()),
        parsed.outputs.len(),
    );
    let schema_len = output_schema.len();
    let records = res
        .groups
        .into_iter()
        .map(|(group_val, summary)| {
            let values = subtree_summary_values(
                &parsed.outputs,
                &output_slots,
                schema_len,
                Some(&group_val),
                &summary,
            );
            UnifiedRecord::with_schema(Arc::clone(&output_schema), values)
        })
        .collect();
    Ok(Some(UnifiedResult {
        columns: parsed.outputs.into_iter().map(|(name, _)| name).collect(),
        records,
        ..Default::default()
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

struct FastIntegerCondition {
    accessor: FastEntityAccessor,
    low: i64,
    high: i64,
}

impl FastIntegerCondition {
    #[inline]
    fn admits(&self, entity: &UnifiedEntity) -> Option<bool> {
        let value = self.accessor.get_value(entity);
        ProjectedRange {
            slot: 0,
            low: self.low,
            high: self.high,
        }
        .admits_value(value.as_deref())
    }
}

fn fast_integer_conditions(
    db: &RedDB,
    query: &TableQuery,
    table_name: &str,
    table_alias: &str,
    schema_cols: Option<&[String]>,
) -> Option<Vec<FastIntegerCondition>> {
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

#[inline]
fn entity_may_contain_secret(entity: &UnifiedEntity) -> bool {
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
    manager: &Arc<SegmentManager>,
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
        || !proof.source.ptr_eq(&Arc::downgrade(manager))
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
    let (mut sum, mut clock_resolved, mut clock_fallback) = (0.0, 0u64, 0u64);
    let eval_block = |sealed: &crate::storage::timeseries::hypertable::SealedColumnBlock| -> Option<(u64, f64, u64, u64)> {
        if need_sum {
            let (c, p) = aggregate_column_block_range(&sealed.bytes, start, end, true).ok()?;
            Some((c as u64, p.unwrap_or_default(), 0, 0))
        } else {
            let (c, r, f) = registry.count_sealed_block_range(sealed, start, end).ok()?;
            Some((c as u64, 0.0, u64::from(r), u64::from(f)))
        }
    };
    let morsel_plan = resolve_htap_morsel_plan(db, proof.rows as usize);
    if let Some(lease) = super::try_scan_workers(db, morsel_plan.workers.min(proof.blocks.len())) {
        #[cfg(not(target_family = "wasm"))]
        {
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
            let upgraded: Option<Vec<_>> =
                proof.blocks.iter().map(std::sync::Weak::upgrade).collect();
            let Some(upgraded) = upgraded else {
                return Ok(None);
            };
            let cancel = QueryCancellationHandle::capture();
            cancel.check()?;
            let cursor = AtomicUsize::new(0);
            let (failed, cancelled) = (AtomicBool::new(false), AtomicBool::new(false));
            let partials = super::run_scan_workers(lease.workers, |_| {
                let (mut lc, mut ls, mut lr, mut lf) = (0u64, 0.0f64, 0u64, 0u64);
                loop {
                    if failed.load(Ordering::Acquire) || cancelled.load(Ordering::Acquire) {
                        break;
                    }
                    if cancel.is_active() && cancel.check().is_err() {
                        cancelled.store(true, Ordering::Release);
                        break;
                    }
                    let idx = cursor.fetch_add(1, Ordering::Relaxed);
                    if idx >= upgraded.len() {
                        break;
                    }
                    match eval_block(&upgraded[idx]) {
                        Some((c, s, r, f)) => {
                            lc += c;
                            ls += s;
                            lr += r;
                            lf += f;
                        }
                        None => {
                            failed.store(true, Ordering::Release);
                            break;
                        }
                    }
                }
                (lc, ls, lr, lf)
            });
            drop(lease);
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
            query_budget::charge(0)?;
            let Some((c, s, r, f)) = eval_block(&sealed) else {
                return Ok(None);
            };
            state.count += c;
            sum += s;
            clock_resolved += r;
            clock_fallback += f;
        }
    }
    record_ts_clock_count_batch(clock_resolved, clock_fallback);
    query_budget::charge(0)?;
    if need_sum {
        use reddb_file::physical_metadata::SealedValueTypes;
        let has_float = match proof.value_types {
            Some(SealedValueTypes::Integers) => false,
            Some(SealedValueTypes::Floats) => true,
            Some(SealedValueTypes::Mixed) if filter.is_none() => true,
            Some(SealedValueTypes::Mixed) if state.count > 0 && sum.fract() == 0.0 => {
                return Ok(None);
            }
            Some(SealedValueTypes::Mixed) => true,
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
    let mut bind_ts = |col: String| -> Option<()> {
        if let Some(ref existing) = ts_col {
            if *existing != col {
                return None;
            }
        } else {
            ts_col = Some(col);
        }
        Some(())
    };
    for term in terms {
        match term {
            Filter::Between { field, low, high } => {
                bind_ts(resolve_col(field)?)?;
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
                        series_eq = Some((col, SeriesFilterValue::from_value(value)?));
                    }
                    CompareOp::Ge | CompareOp::Gt => {
                        bind_ts(col)?;
                        let raw = parse_ts(value)?;
                        let lo = if matches!(op, CompareOp::Gt) {
                            raw.checked_add(1)?
                        } else {
                            raw
                        };
                        lower_ns = Some(lower_ns.map_or(lo, |cur| cur.max(lo)));
                    }
                    CompareOp::Lt | CompareOp::Le => {
                        bind_ts(col)?;
                        let raw = parse_ts(value)?;
                        let hi = if matches!(op, CompareOp::Le) {
                            raw.checked_add(1)?
                        } else {
                            raw
                        };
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
        EntityFieldKind::DocumentPath(_) | EntityFieldKind::Unknown
    ) {
        return None;
    }
    let schema_idx = match (&kind, field) {
        (EntityFieldKind::RowField(name), FieldRef::TableColumn { table, column })
            if column == name
                && (table.is_empty() || table == table_name || table == table_alias) =>
        {
            schema_cols
                .and_then(|cols| cols.iter().position(|candidate| candidate == name))
                .and_then(|idx| u16::try_from(idx).ok())
        }
        _ => None,
    };
    let name = match &kind {
        EntityFieldKind::RowField(name) | EntityFieldKind::RowFieldFast { name, .. } => {
            name.clone()
        }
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

const INDEXED_TEXT_GROUPS: usize = 256;
const _: () = assert!(INDEXED_TEXT_GROUPS <= u16::MAX as usize);

struct FastSingleGroupTable {
    indexed_text: Vec<(SingleGroupKey, FastNumericGroupState)>,
    text_groups: FastHashMap<Arc<str>, FastNumericGroupState>,
    int_groups: FastHashMap<i64, FastNumericGroupState>,
    other_groups: FastHashMap<SingleGroupKey, FastNumericGroupState>,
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
        hasher: SeededFastBuildHasher,
    ) -> Self {
        Self {
            indexed_text: Vec::new(),
            text_groups: FastHashMap::with_capacity_and_hasher(capacity_hint.min(256), hasher),
            int_groups: FastHashMap::with_hasher(hasher),
            other_groups: FastHashMap::with_hasher(hasher),
            numeric_slots,
            slot_is_float,
            max_groups,
        }
    }
    #[inline]
    fn len(&self) -> usize {
        self.indexed_text.len()
            + self.text_groups.len()
            + self.int_groups.len()
            + self.other_groups.len()
    }
    #[inline]
    fn accumulate_projected_f64(
        state: &mut FastNumericGroupState,
        agg_values: &[Option<f64>; MAX_PROJECTED_AGG_SLOTS],
        slot_is_float: &[bool; INLINE_NUMERIC_SLOTS],
        agg_slot_count: usize,
    ) -> bool {
        const EXACT_INT_F64_BAIL_THRESHOLD: f64 = 4_503_599_627_370_496.0;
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
        agg_values: &[Option<&Value>; MAX_PROJECTED_AGG_SLOTS],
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
                materialization_limit::check("aggregation", next_len, self.max_groups)?;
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
                materialization_limit::check("aggregation", self.len() + 1, self.max_groups)?;
                Ok(Some(self.text_groups.entry(Arc::from(s)).or_insert_with(
                    || FastNumericGroupState::new(self.numeric_slots),
                )))
            }
            BorrowedGroupValue::Int(n) => {
                if self.int_groups.contains_key(&n) {
                    return Ok(self.int_groups.get_mut(&n));
                }
                materialization_limit::check("aggregation", self.len() + 1, self.max_groups)?;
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
    fn update_elastic_group(
        &mut self,
        text_slots: &mut [u16; INDEXED_TEXT_GROUPS],
        row: crate::storage::elastic_projection::ElasticProjectedRow<'_>,
    ) -> Result<bool, RedDBError> {
        if let reddb_file::native_value::BorrowedGroupValue::Text(text) = row.group_value {
            if let Some(slot) = text_slots.get_mut(row.raw.group_raw as usize) {
                if *slot == u16::MAX {
                    materialization_limit::check("aggregation", self.len() + 1, self.max_groups)?;
                    *slot = self.indexed_text.len() as u16;
                    self.indexed_text.push((
                        SingleGroupKey::Text(Arc::from(text)),
                        FastNumericGroupState::new(self.numeric_slots),
                    ));
                }
                return Ok(Self::accumulate_projected_f64(
                    &mut self.indexed_text[usize::from(*slot)].1,
                    &row.agg_f64,
                    &self.slot_is_float,
                    self.numeric_slots,
                ));
            }
        }
        self.update_borrowed_group(row.group_value, &row.agg_f64, self.numeric_slots)
    }
    #[inline]
    fn update_borrowed_group(
        &mut self,
        group: reddb_file::native_value::BorrowedGroupValue<'_>,
        agg_values: &[Option<f64>; MAX_PROJECTED_AGG_SLOTS],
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
        agg_values: &[Option<&Value>; MAX_PROJECTED_AGG_SLOTS],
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
    fn drain_groups(self) -> Vec<(SingleGroupKey, FastNumericGroupState)> {
        let mut groups = self.indexed_text;
        groups.reserve(self.text_groups.len() + self.int_groups.len() + self.other_groups.len());
        groups.extend(
            self.text_groups
                .into_iter()
                .map(|(k, s)| (SingleGroupKey::Text(k), s)),
        );
        groups.extend(
            self.int_groups
                .into_iter()
                .map(|(k, s)| (SingleGroupKey::Int(k), s)),
        );
        groups.extend(self.other_groups);
        groups
    }
    fn into_result(
        self,
        outputs: &[FastAggOutput],
        output_slots: &[usize],
        output_schema: &Arc<Vec<Arc<str>>>,
        schema_len: usize,
        order_by: &FastGroupOrderBy,
        offset: Option<u64>,
        limit: Option<u64>,
    ) -> UnifiedResult {
        finish_fast_groups(
            self.drain_groups(),
            outputs,
            output_schema,
            order_by,
            offset,
            limit,
            |key, state| Self::materialize_values(key, state, outputs, output_slots, schema_len),
        )
    }
}

#[cfg(test)]
mod agg_test_helpers {
    use super::{AggregateGroup, AggregateGroupKey, SlottedAggState};
    use crate::storage::query::executors::agg_spill::SpilledHashAgg;
    use crate::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    use reddb_types::Value;
    pub(super) fn num_f64(v: &Value) -> f64 {
        match v {
            Value::Integer(n) | Value::BigInt(n) => *n as f64,
            Value::UnsignedInteger(n) => *n as f64,
            Value::Float(n) => *n,
            other => panic!("{other:?}"),
        }
    }
    pub(super) fn num_i64(v: &Value) -> i64 {
        match v {
            Value::Integer(n) | Value::BigInt(n) => *n,
            Value::UnsignedInteger(n) => *n as i64,
            Value::Float(n) => *n as i64,
            other => panic!("{other:?}"),
        }
    }
    pub(super) fn exec_all(rt: &RedDBRuntime, stmts: &[&str]) {
        for sql in stmts {
            rt.exec(sql);
        }
    }
    pub(super) fn batch_insert(
        rt: &RedDBRuntime,
        prefix: &str,
        total: usize,
        chunk: usize,
        mut row: impl FnMut(usize) -> String,
    ) {
        for base in (0..total).step_by(chunk) {
            let values = (base..(base + chunk).min(total))
                .map(&mut row)
                .collect::<Vec<_>>()
                .join(",");
            rt.exec(&format!("{prefix} {values}"));
        }
    }
    pub(super) fn extract_cols(rt: &RedDBRuntime, sql: &str, cols: &[&str]) -> Vec<Vec<Value>> {
        rt.rows(sql)
            .iter()
            .map(|r| {
                cols.iter()
                    .map(|c| r.get(c).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect()
    }
    pub(super) fn snapshot_rows(rt: &RedDBRuntime, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
        let res = rt.exec(sql);
        let cols = res
            .result
            .columns
            .iter()
            .map(|c| c.to_ascii_lowercase())
            .collect();
        let rows = res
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
    pub(super) fn bounded_opts(path: &std::path::Path) -> RedDBOptions {
        RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0)
    }
    pub(super) fn open_paged_dev(path: &std::path::Path) -> RedDBRuntime {
        let options = RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .unwrap();
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .unwrap()
    }
    pub(super) fn spill_merge(
        dir: &std::path::Path,
        limit: usize,
        est: usize,
        key: AggregateGroupKey,
        group_values: Vec<Value>,
        states: Vec<SlottedAggState>,
    ) -> (usize, SlottedAggState) {
        let mut agg = SpilledHashAgg::<AggregateGroupKey, AggregateGroup>::new(dir, limit, est);
        for state in states {
            agg.accumulate(
                key.clone(),
                AggregateGroup {
                    group_values: group_values.clone(),
                    state,
                },
            )
            .unwrap();
            agg.spill_partition().unwrap();
        }
        let batches = agg.spilled_batch_count();
        let mut drained = agg.drain().unwrap();
        (batches, drained.remove(&key).unwrap().state)
    }
}

#[cfg(test)]
mod elastic_text_group_tests {
    use super::*;
    use crate::storage::elastic_projection::{CompactProjRow, ElasticProjectedRow};
    use reddb_file::native_value::BorrowedGroupValue;

    fn row(
        id: i64,
        group_value: BorrowedGroupValue<'_>,
        amount: Option<f64>,
    ) -> ElasticProjectedRow<'_> {
        let mut agg_f64 = [None; MAX_PROJECTED_AGG_SLOTS];
        agg_f64[0] = amount;
        ElasticProjectedRow {
            entity_id: EntityId::new(1),
            group_value,
            agg_f64,
            raw: CompactProjRow {
                group_raw: id,
                ..Default::default()
            },
        }
    }

    #[test]
    fn elastic_text_groups_share_limits_and_keep_sparse_ids_distinct() {
        let mut table = FastSingleGroupTable::new(
            0,
            1,
            [false; INLINE_NUMERIC_SLOTS],
            3,
            SeededFastBuildHasher::new(),
        );
        let mut slots = [u16::MAX; INDEXED_TEXT_GROUPS];
        let last = INDEXED_TEXT_GROUPS as i64 - 1;
        let indexed = BorrowedGroupValue::Text("east");
        let hashed = BorrowedGroupValue::Text("west");
        for (id, key, value) in [
            (last, indexed, Some(9.0)),
            (last + 1, hashed, Some(4.0)),
            (last, BorrowedGroupValue::Null, None),
            (last, indexed, Some(-2.0)),
            (last, indexed, None),
            (last + 1, hashed, Some(3.0)),
        ] {
            assert!(table
                .update_elastic_group(&mut slots, row(id, key, value))
                .unwrap());
        }
        assert_eq!(table.indexed_text.len(), 1);
        let (_, state) = &table.indexed_text[0];
        assert_eq!((state.rows, state.counts[0], state.sum_ints[0]), (3, 2, 7));
        assert_eq!(table.text_groups["west"].rows, 2);
        for id in [0, last + 2] {
            let extra = row(id, BorrowedGroupValue::Text("north"), Some(1.0));
            assert!(table.update_elastic_group(&mut slots, extra).is_err());
        }
        assert_eq!(slots[0], u16::MAX);
        assert_eq!(table.drain_groups().len(), 3);
    }

    #[test]
    fn elastic_text_groups_preserve_integer_precision_fallback() {
        let mut table = FastSingleGroupTable::new(
            0,
            1,
            [false; INLINE_NUMERIC_SLOTS],
            1,
            SeededFastBuildHasher::new(),
        );
        let mut slots = [u16::MAX; INDEXED_TEXT_GROUPS];
        let key = BorrowedGroupValue::Text("east");
        for value in [1.5, 4_503_599_627_370_496.0] {
            assert!(!table
                .update_elastic_group(&mut slots, row(0, key, Some(value)))
                .unwrap());
        }
        assert_eq!(table.indexed_text[0].1.rows, 0);
    }
}

#[cfg(test)]
mod parallel_group_by_tests {
    use super::agg_test_helpers::{batch_insert, exec_all, extract_cols, num_f64, num_i64};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::collections::HashMap;
    fn seed_cities(rt: &RedDBRuntime, total: usize, cities: &[&str]) {
        rt.exec("CREATE TABLE users (id INT, name TEXT, city TEXT, age INT)");
        for i in 0..total {
            rt.exec(&format!(
                "INSERT INTO users (id, name, city, age) VALUES ({i}, 'u{i}', '{}', {})",
                cities[i % cities.len()],
                20 + (i % 40)
            ));
        }
    }
    fn count_by_city(rt: &RedDBRuntime) -> Vec<(String, u64)> {
        let mut out: Vec<(String, u64)> = rt
            .rows("SELECT city, COUNT(*) FROM users GROUP BY city")
            .iter()
            .filter_map(|rec| {
                let Value::Text(s) = rec.get("city")? else {
                    return None;
                };
                let c = rec
                    .get("COUNT")
                    .or_else(|| rec.get("COUNT(*)"))
                    .or_else(|| rec.get("count"))?;
                let count = match c {
                    Value::UnsignedInteger(n) => *n,
                    Value::Integer(n) => *n as u64,
                    _ => return None,
                };
                Some((s.to_string(), count))
            })
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }
    #[test]
    fn single_col_count_returns_correct_counts() {
        let rt = RedDBRuntime::mem();
        seed_cities(&rt, 300, &["NYC", "LA", "CHI"]);
        let counts = count_by_city(&rt);
        assert_eq!(counts.len(), 3);
        for (_, n) in &counts {
            assert_eq!(*n, 100);
        }
    }
    #[test]
    fn single_col_count_many_cities() {
        let rt = RedDBRuntime::mem();
        seed_cities(&rt, 1000, &["A", "B", "C", "D", "E"]);
        let counts = count_by_city(&rt);
        assert_eq!(counts.len(), 5);
        for (_, n) in &counts {
            assert_eq!(*n, 200);
        }
    }
    #[test]
    fn single_col_count_single_group() {
        let rt = RedDBRuntime::mem();
        seed_cities(&rt, 50, &["NYC"]);
        assert_eq!(count_by_city(&rt), vec![("NYC".to_string(), 50)]);
    }
    #[test]
    fn single_col_count_avg_sum_ordered_by_group_col() {
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "CREATE TABLE users (id INT, city TEXT, age INT, score INT)",
                "INSERT INTO users (id, city, age, score) VALUES (1,'NYC',20,10),(2,'LA',40,5),(3,'NYC',30,30),(4,'LA',20,15)",
            ],
        );
        let r = rt.exec(
            "SELECT city, COUNT(*) AS cnt, AVG(age) AS avg_age, SUM(score) AS sum_score FROM users GROUP BY city ORDER BY city",
        );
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
            assert_eq!(num_f64(rec.get("cnt").unwrap()), cnt);
            assert_eq!(num_f64(rec.get("avg_age").unwrap()), avg);
            assert_eq!(num_f64(rec.get("sum_score").unwrap()), sum);
        }
    }
    #[test]
    fn single_col_count_empty_table() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE users (id INT, city TEXT)");
        assert_eq!(
            rt.rows("SELECT city, COUNT(*) FROM users GROUP BY city")
                .len(),
            0
        );
    }
    #[test]
    fn fallback_when_where_clause_present() {
        let rt = RedDBRuntime::mem();
        seed_cities(&rt, 300, &["NYC", "LA", "CHI"]);
        let recs = rt.rows("SELECT city, COUNT(*) FROM users WHERE age > 40 GROUP BY city");
        let total: u64 = recs
            .iter()
            .filter_map(|rec| {
                rec.iter_fields()
                    .filter(|(k, _)| k.as_ref() != "city")
                    .find_map(|(_, v)| match v {
                        Value::UnsignedInteger(n) => Some(*n),
                        Value::Integer(n) => Some(*n as u64),
                        _ => None,
                    })
            })
            .sum();
        assert!(!recs.is_empty());
        assert!(total > 0);
    }
    #[test]
    fn morsel_radix_group_by_matches_legacy_and_honors_yielding_posture() {
        use crate::utils::hardware_governor::{HardwareGreedMode, HostPressureSample, PsiMetric};
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE events (id INT, region TEXT, score INT, weight FLOAT)");
        let regions = ["us", "eu", "ap", "sa", "af", "me", "oc", "ca"];
        let total_rows = 70_000usize;
        batch_insert(
            &rt,
            "INSERT INTO events (id, region, score, weight) VALUES",
            total_rows,
            1_000,
            |i| {
                let r = if i % 4 == 0 {
                    regions[0]
                } else {
                    regions[i % regions.len()]
                };
                format!(
                    "({i}, '{r}', {}, {})",
                    (i % 100) as i64,
                    ((i % 40) as f64) * 0.25
                )
            },
        );
        let extract = |tail: &str| -> Vec<(String, i64, f64, f64)> {
            let sql = format!(
                "SELECT region, COUNT(*) AS cnt, SUM(score) AS sum_score, AVG(weight) AS avg_weight FROM events GROUP BY region {tail}"
            );
            let mut out: Vec<_> = rt
                .rows(&sql)
                .iter()
                .map(|rec| {
                    let Value::Text(region) = rec.get("region").unwrap() else {
                        panic!();
                    };
                    (
                        region.to_string(),
                        num_i64(rec.get("cnt").unwrap()),
                        num_f64(rec.get("sum_score").unwrap()),
                        num_f64(rec.get("avg_weight").unwrap()),
                    )
                })
                .collect();
            out.sort_by(|a, b| a.0.cmp(&b.0));
            out
        };
        let legacy = extract("HAVING COUNT(*) > 0 ORDER BY region");
        assert_eq!(extract(""), legacy);
        assert_eq!(extract("ORDER BY region"), legacy);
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
        assert_eq!(
            super::resolve_htap_morsel_plan(&rt.db(), total_rows).workers,
            1
        );
        assert_eq!(extract(""), legacy);
    }
    #[test]
    fn b71a_limit_offset_and_order_by_fast_path_oracle_parity() {
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE orders (id INT, tenant_id INT, amount INT)",
                "INSERT INTO orders (id, tenant_id, amount) VALUES (1,NULL,50),(2,NULL,NULL),(3,NULL,-10),(4,0,NULL),(5,0,NULL),(6,-5,-30),(7,-5,-20)",
            ],
        );
        let mut id = 7i64;
        for t in 1..=25i64 {
            let base = if t <= 10 { (t % 5) * 100 } else { t * 17 };
            for j in 0..3i64 {
                id += 1;
                rt.exec(&format!(
                    "INSERT INTO orders (id, tenant_id, amount) VALUES ({id}, {t}, {})",
                    base + j * 10
                ));
            }
        }
        let c4: &[&str] = &["tenant_id", "cnt", "total", "mean"];
        let c3: &[&str] = &["tenant_id", "cnt", "total"];
        let cases: &[(&str, &str, &[&str])] = &[
            (
                "tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean",
                "ORDER BY tenant_id ASC LIMIT 10",
                c4,
            ),
            (
                "tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean",
                "ORDER BY tenant_id DESC LIMIT 10",
                c4,
            ),
            (
                "tenant_id AS tid, COUNT(*) AS cnt, SUM(amount) AS total",
                "ORDER BY tid ASC LIMIT 10 OFFSET 5",
                &["tid", "cnt", "total"],
            ),
            (
                "tenant_id, COUNT(*) AS cnt, SUM(amount) AS total",
                "ORDER BY tenant_id ASC LIMIT 0",
                c3,
            ),
            (
                "tenant_id, COUNT(*) AS cnt, SUM(amount) AS total",
                "ORDER BY tenant_id ASC LIMIT 1",
                c3,
            ),
            (
                "tenant_id, COUNT(*) AS cnt, SUM(amount) AS total",
                "ORDER BY tenant_id ASC LIMIT 10 OFFSET 99",
                c3,
            ),
            (
                "tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean",
                "ORDER BY total DESC, tenant_id ASC LIMIT 10 OFFSET 5",
                c4,
            ),
            (
                "tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean",
                "ORDER BY SUM(amount) DESC, tenant_id ASC LIMIT 10",
                c4,
            ),
            (
                "tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean",
                "ORDER BY AVG(amount) ASC, tenant_id DESC LIMIT 8 OFFSET 2",
                c4,
            ),
            (
                "tenant_id, COUNT(*) AS cnt, SUM(amount) AS total",
                "ORDER BY COUNT(*) DESC, tenant_id ASC LIMIT 5",
                c3,
            ),
        ];
        for &(sel, tail, cols) in cases {
            let fast_sql = format!("SELECT {sel} FROM orders GROUP BY tenant_id {tail}");
            let oracle_sql =
                format!("SELECT {sel} FROM orders GROUP BY tenant_id HAVING COUNT(*) > 0 {tail}");
            let b = super::fast_single_col_numeric_agg_hits();
            let fast_rows = extract_cols(&rt, &fast_sql, cols);
            assert_eq!(super::fast_single_col_numeric_agg_hits() - b, 1);
            let ob = super::fast_single_col_numeric_agg_hits();
            let oracle_rows = extract_cols(&rt, &oracle_sql, cols);
            assert_eq!(super::fast_single_col_numeric_agg_hits() - ob, 0);
            assert_eq!(fast_rows, oracle_rows);
        }
        for (sql, expected_len) in [
            (
                "SELECT tenant_id, COUNT(*) AS cnt FROM orders GROUP BY tenant_id LIMIT 7 OFFSET 3",
                7,
            ),
            (
                "SELECT tenant_id, COUNT(*) AS cnt FROM orders GROUP BY tenant_id LIMIT 0",
                0,
            ),
        ] {
            let b = super::fast_single_col_numeric_agg_hits();
            assert_eq!(rt.rows(sql).len(), expected_len);
            assert_eq!(super::fast_single_col_numeric_agg_hits() - b, 1);
        }
        let b = super::fast_single_col_numeric_agg_hits();
        let having_res = extract_cols(
            &rt,
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id HAVING SUM(amount) < 0 ORDER BY tenant_id ASC LIMIT 5",
            &["tenant_id", "total"],
        );
        assert_eq!(super::fast_single_col_numeric_agg_hits() - b, 0);
        assert_eq!(
            having_res,
            vec![vec![Value::Integer(-5), Value::Integer(-50)]]
        );
    }
    #[test]
    fn b71a_empty_all_null_overflow_and_materialization_budget_parity() {
        let rt_empty = RedDBRuntime::mem();
        rt_empty.exec("CREATE TABLE empty_t (tenant_id INT, amount INT)");
        let b = super::fast_single_col_numeric_agg_hits();
        let r = rt_empty.rows(
            "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total FROM empty_t GROUP BY tenant_id ORDER BY tenant_id LIMIT 10 OFFSET 2",
        );
        assert_eq!(super::fast_single_col_numeric_agg_hits() - b, 1);
        assert!(r.is_empty());
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE edge_t (id INT, tenant_id INT, amount BIGINT)");
        let h = i64::MAX / 2;
        rt.exec(&format!(
            "INSERT INTO edge_t (id, tenant_id, amount) VALUES (1,NULL,NULL),(2,NULL,NULL),(3,-100,-4000000000000),(4,-100,-5000000000000),(5,1,{h}),(6,1,{h}),(7,1,{h})"
        ));
        let fast_sql = "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean FROM edge_t GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10";
        let oracle_sql = fast_sql.replace(
            "GROUP BY tenant_id",
            "GROUP BY tenant_id HAVING COUNT(*) > 0",
        );
        let b = super::fast_single_col_numeric_agg_hits();
        let fast = rt.rows(fast_sql);
        assert_eq!(super::fast_single_col_numeric_agg_hits() - b, 1);
        let oracle = rt.rows(&oracle_sql);
        assert_eq!(fast.len(), oracle.len());
        for (f, o) in fast.iter().zip(&oracle) {
            for col in ["tenant_id", "cnt", "total", "mean"] {
                assert_eq!(f.get(col), o.get(col));
            }
        }
        let null_row = fast
            .iter()
            .find(|r| r.get("tenant_id") == Some(&Value::Null))
            .unwrap();
        assert_eq!(null_row.get("cnt"), Some(&Value::Integer(2)));
        assert_eq!(null_row.get("total"), Some(&Value::Null));
        assert_eq!(null_row.get("mean"), Some(&Value::Null));
        let overflow_row = fast
            .iter()
            .find(|r| r.get("tenant_id") == Some(&Value::Integer(1)))
            .unwrap();
        assert!(matches!(overflow_row.get("total"), Some(Value::Float(v)) if *v > i64::MAX as f64));
        let rt_budget = RedDBRuntime::mem();
        rt_budget.exec("CREATE TABLE budget_t (tenant_id INT, amount INT)");
        batch_insert(
            &rt_budget,
            "INSERT INTO budget_t (tenant_id, amount) VALUES",
            20,
            20,
            |t| format!("({t}, 10)"),
        );
        rt_budget.exec("SET CONFIG stream.executor.max_materialized_rows = 5");
        for lim in [0, 2] {
            let err = rt_budget.exec_err(&format!(
                "SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total FROM budget_t GROUP BY tenant_id ORDER BY tenant_id LIMIT {lim}"
            ));
            assert!(matches!(
                err,
                crate::api::RedDBError::MaterializationLimitExceeded { .. }
            ));
        }
    }
    fn assert_filtered_group_by(rt: &RedDBRuntime, condition: &str, fast: u64) {
        let select = "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean FROM sales WHERE";
        let cols = &["grp", "cnt", "total", "mean"];
        let b = super::fast_single_col_numeric_agg_hits();
        let got = extract_cols(
            rt,
            &format!("{select} {condition} GROUP BY grp ORDER BY grp"),
            cols,
        );
        assert_eq!(super::fast_single_col_numeric_agg_hits() - b, fast);
        let want = extract_cols(
            rt,
            &format!("{select} {condition} GROUP BY grp HAVING COUNT(*) > 0 ORDER BY grp"),
            cols,
        );
        assert_eq!(got, want);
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
        exec_all(
            rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE sales (id INT PRIMARY KEY, grp INT, amount INT, other INT, name TEXT)",
            ],
        );
        batch_insert(
            rt,
            "INSERT INTO sales (id, grp, amount, other, name) VALUES",
            rows as usize,
            1000,
            |i| {
                let id = i as i64;
                let or_null = |null: bool, v: i64| if null { "NULL".into() } else { v.to_string() };
                format!(
                    "({id}, {}, {}, {}, 'n{}')",
                    or_null(id % 251 == 0, id % 13),
                    or_null(id % 97 == 0, (id * 7) % 130 - 20),
                    or_null(id % 89 == 0, id % 11),
                    id % 5
                )
            },
        );
    }
    #[test]
    fn filtered_group_by_in_memory_matches_the_full_reader() {
        let rt = RedDBRuntime::mem();
        seed_filtered_group_by(&rt, 3_000);
        for condition in FILTERED_GROUP_BY_CONDITIONS {
            assert_filtered_group_by(&rt, condition, 1);
        }
    }
    #[test]
    fn filtered_group_by_on_saved_rows_matches_the_full_reader() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("filtered-group-by.rdb");
        {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
            seed_filtered_group_by(&rt, 17_000);
            rt.checkpoint().unwrap();
        }
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        let run_passes = || {
            for _ in 0..3 {
                for condition in FILTERED_GROUP_BY_CONDITIONS {
                    assert_filtered_group_by(&rt, condition, 1);
                }
            }
        };
        run_passes();
        assert!(
            rt.inner
                .memory_accounting
                .elastic_sql_projections()
                .stats()
                .hits
                > 0
        );
        exec_all(
            &rt,
            &[
                "UPDATE sales SET amount = amount + 40 WHERE id < 300",
                "UPDATE sales SET amount = NULL WHERE id BETWEEN 400 AND 420",
                "DELETE FROM sales WHERE id BETWEEN 500 AND 700",
                "INSERT INTO sales (id, grp, amount, other, name) VALUES (90001,3,30,1,'x'),(90002,99,31,6,'x'),(90003,NULL,NULL,NULL,'x')",
            ],
        );
        run_passes();
        rt.checkpoint().unwrap();
        run_passes();
    }
    #[test]
    fn filtered_group_by_shares_the_cache_of_the_plain_one() {
        let (_dir, rt) = RedDBRuntime::temp_persistent("shared-projection.rdb");
        seed_filtered_group_by(&rt, 5_000);
        rt.checkpoint().unwrap();
        let stats = || rt.inner.memory_accounting.elastic_sql_projections().stats();
        for _ in 0..3 {
            rt.exec("SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM sales GROUP BY grp");
        }
        let before = stats();
        assert_eq!(before.cached_entries, 1);
        rt.exec("SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM sales WHERE amount >= 30 GROUP BY grp");
        let after = stats();
        assert_eq!(after.cached_entries, 1);
        assert_eq!(after.hits, before.hits + 1);
    }
    #[test]
    fn other_conditions_keep_the_full_reader() {
        let rt = RedDBRuntime::mem();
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
            assert_filtered_group_by(&rt, condition, 0);
        }
    }
    #[test]
    fn connections_build_a_projection_once() {
        let (_dir, rt) = RedDBRuntime::temp_persistent("one-build.rdb");
        seed_filtered_group_by(&rt, 17_000);
        rt.checkpoint().unwrap();
        let sql = "SELECT grp, COUNT(*) AS cnt FROM sales WHERE amount >= 30 GROUP BY grp";
        let want = (0..17_000i64)
            .filter(|id| id % 97 != 0 && (id * 7) % 130 - 20 >= 30)
            .count() as i64;
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..10 {
                        let got: i64 = rt
                            .rows(sql)
                            .iter()
                            .map(|r| num_i64(r.get("cnt").unwrap()))
                            .sum();
                        assert_eq!(got, want);
                    }
                });
            }
        });
        let stats = rt.inner.memory_accounting.elastic_sql_projections().stats();
        assert_eq!((stats.cached_entries, stats.builds), (1, 1));
    }
    #[test]
    fn cached_numbers_keep_their_value_and_type() {
        let (_dir, rt) = RedDBRuntime::temp_persistent("typed-projection.rdb");
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE typed (id INT PRIMARY KEY, grp TEXT, price FLOAT, big BIGINT)",
            ],
        );
        batch_insert(
            &rt,
            "INSERT INTO typed (id, grp, price, big) VALUES",
            3_000,
            1000,
            |i| {
                let id = i as i64;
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
            },
        );
        rt.checkpoint().unwrap();
        let ask = |tail: &str| {
            let mut rows: Vec<String> = rt
                .rows(&format!(
                    "SELECT grp, MIN(price) AS low, MAX(price) AS top, MIN(big) AS small, MAX(big) AS large FROM typed GROUP BY grp {tail}"
                ))
                .iter()
                .map(|r| format!("{:?}", ["grp", "low", "top", "small", "large"].map(|c| r.get(c))))
                .collect();
            rows.sort();
            rows
        };
        let want = ask("HAVING COUNT(*) > 0");
        assert_eq!(want.len(), 7);
        for _ in 0..4 {
            assert_eq!(ask(""), want);
        }
        assert!(
            rt.inner
                .memory_accounting
                .elastic_sql_projections()
                .stats()
                .hits
                > 0
        );
    }
    #[test]
    fn a_projection_that_cannot_be_built_is_not_tried_on_every_query() {
        let (_dir, rt) = RedDBRuntime::temp_persistent("failing-projection.rdb");
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE prices (id INT PRIMARY KEY, grp INT, price DECIMAL)",
            ],
        );
        batch_insert(
            &rt,
            "INSERT INTO prices (id, grp, price) VALUES",
            2_000,
            1000,
            |id| format!("({id}, {}, {}.25)", id % 5, id % 90),
        );
        rt.checkpoint().unwrap();
        for _ in 0..40 {
            assert_eq!(
                rt.rows(
                    "SELECT grp, COUNT(*) AS cnt, SUM(price) AS total FROM prices GROUP BY grp"
                )
                .len(),
                5
            );
        }
        let stats = rt.inner.memory_accounting.elastic_sql_projections().stats();
        assert_eq!(stats.builds, 0);
        assert!((2..=7).contains(&stats.fallback_unsupported_value));
    }
    fn assert_totals_from_rows(rt: &RedDBRuntime, group_type: &str, value_type: &str, odd: usize) {
        let odd_group = "a rather long group name ".repeat(200);
        exec_all(
            rt,
            &[
                "DROP TABLE IF EXISTS mixed",
                &format!("CREATE TABLE mixed (id INT PRIMARY KEY, grp {group_type}, amount {value_type})"),
            ],
        );
        let mut want: HashMap<String, (i64, i128)> = HashMap::new();
        let text = group_type == "TEXT";
        batch_insert(
            rt,
            "INSERT INTO mixed (id, grp, amount) VALUES",
            2_500,
            500,
            |id| {
                let (group, amount) = match (id == odd, text) {
                    (true, true) => (odd_group.clone(), 5),
                    (true, false) => ("4".to_string(), 9_007_199_254_740_993i64),
                    (false, _) => ((id % 6).to_string(), (id % 90) as i64),
                };
                let total = want.entry(group.clone()).or_default();
                total.0 += 1;
                total.1 += i128::from(amount);
                let g = if text { format!("'{group}'") } else { group };
                format!("({id}, {g}, {amount})")
            },
        );
        rt.checkpoint().unwrap();
        let conditions = if value_type.starts_with("UNSIGNED") {
            vec![""]
        } else {
            vec!["", "WHERE amount >= 0"]
        };
        for condition in conditions {
            for _ in 0..4 {
                let got: HashMap<String, (i64, i128)> = rt
                    .rows(&format!(
                        "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM mixed {condition} GROUP BY grp"
                    ))
                    .iter()
                    .map(|record| {
                        let num = |col: &str| match record.get(col) {
                            Some(Value::Integer(n) | Value::BigInt(n)) => i128::from(*n),
                            Some(Value::UnsignedInteger(n)) => i128::from(*n),
                            other => panic!("{col}: {other:?}"),
                        };
                        let group = match record.get("grp") {
                            Some(Value::Text(t)) => t.to_string(),
                            _ => num("grp").to_string(),
                        };
                        (group, (num("cnt") as i64, num("total")))
                    })
                    .collect();
                assert!(got == want);
            }
        }
    }
    #[test]
    fn one_unusual_row_in_a_block_keeps_totals_exact() {
        let (_dir, rt) = RedDBRuntime::temp_persistent("one-unusual-row.rdb");
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        for odd in [0, 700, 1_023, 1_024, 2_499] {
            assert_totals_from_rows(&rt, "INT", "BIGINT", odd);
            assert_totals_from_rows(&rt, "INT", "UNSIGNED INTEGER", odd);
            assert_totals_from_rows(&rt, "TEXT", "BIGINT", odd);
        }
        assert!(
            rt.inner
                .memory_accounting
                .elastic_sql_projections()
                .stats()
                .hits
                > 0
        );
    }
    #[test]
    fn cached_totals_stay_constant_beside_writers() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        let (_dir, rt) = RedDBRuntime::temp_persistent("beside-writers.rdb");
        seed_filtered_group_by(&rt, 12_000);
        rt.checkpoint().unwrap();
        let ask = || count_and_sum(&rt, LARGE_AMOUNTS);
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
                        rt.exec(&format!(
                            "UPDATE sales SET grp = {} WHERE id = {id}",
                            step % 13
                        ));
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
                                panic!("{got:?} {want:?}");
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
            let results: Vec<_> = readers.into_iter().map(|r| r.join()).collect();
            stop.store(true, Ordering::Relaxed);
            for r in results {
                r.unwrap();
            }
        });
        assert_eq!(ask(), want);
        let stats = rt.inner.memory_accounting.elastic_sql_projections().stats();
        println!(
            "{} reads beside {} updates: {stats:?}",
            reads.load(Ordering::Relaxed),
            writes.load(Ordering::Relaxed)
        );
        assert!(stats.repairs > 0);
        assert!(stats.hits > stats.fallbacks);
    }
    const ALL_AMOUNTS: &str = "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM sales WHERE amount >= -1000000 GROUP BY grp";
    const LARGE_AMOUNTS: &str = "SELECT grp, COUNT(*) AS cnt, SUM(amount) AS total FROM sales WHERE amount >= 30 GROUP BY grp";
    fn run_sql(rt: &RedDBRuntime, sql: &str) -> u64 {
        rt.exec(sql).affected_rows
    }
    fn count_and_sum(rt: &RedDBRuntime, sql: &str) -> (i64, i64) {
        rt.rows(sql).iter().fold((0, 0), |(c, s), r| {
            (
                c + num_i64(r.get("cnt").unwrap()),
                s + num_i64(r.get("total").unwrap()),
            )
        })
    }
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
    #[test]
    fn a_new_schema_replaces_the_cached_projections() {
        let (_dir, rt) = RedDBRuntime::temp_persistent("new-schema.rdb");
        seed_filtered_group_by(&rt, 5_000);
        rt.checkpoint().unwrap();
        let mut answers = Vec::new();
        for turn in 0..3 {
            run_sql(&rt, &format!("CREATE TABLE other_{turn} (id INT)"));
            for _ in 0..3 {
                answers.push(count_and_sum(&rt, LARGE_AMOUNTS));
            }
            assert_eq!(
                rt.inner
                    .memory_accounting
                    .elastic_sql_projections()
                    .stats()
                    .cached_entries,
                1
            );
        }
        answers.dedup();
        assert_eq!(answers.len(), 1);
    }
    #[test]
    fn a_change_during_a_repair_shows_in_the_next_query() {
        let (_dir, rt) = RedDBRuntime::temp_persistent("change-during-repair.rdb");
        seed_filtered_group_by(&rt, 12_000);
        run_sql(&rt, "UPDATE sales SET amount = 1000 WHERE id IN (1, 2, 14)");
        rt.checkpoint().unwrap();
        let cache = || rt.inner.memory_accounting.elastic_sql_projections();
        for _ in 0..3 {
            count_and_sum(&rt, ALL_AMOUNTS);
        }
        let (rows, mut sum) = count_and_sum(&rt, ALL_AMOUNTS);
        assert!(cache().stats().hits > 0);
        let changes: [(&'static [&'static str], i64); 6] = [
            (&["UPDATE sales SET amount = 2000 WHERE id = 1"], 1_000),
            (&["UPDATE sales SET amount = 5000 WHERE id = 1", "VACUUM sales"], 3_000),
            (&["BEGIN", "UPDATE sales SET amount = 9000 WHERE id = 1", "ROLLBACK"], 0),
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
            (&["UPDATE sales SET amount = NULL WHERE id = 14"], -1_000),
        ];
        for (turn, (statements, difference)) in changes.into_iter().enumerate() {
            run_sql(&rt, "UPDATE sales SET amount = amount + 1 WHERE id = 27");
            sum += 1;
            let changed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (other, done) = (rt.clone(), std::sync::Arc::clone(&changed));
            cache().test_hooks.set_change_after_cut(move || {
                let (finished, is_finished) = std::sync::mpsc::channel();
                let writer = on_connection(73_400, move || {
                    exec_all(&other, statements);
                    let _ = finished.send(());
                });
                if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                    is_finished.recv_timeout(std::time::Duration::from_secs(60))
                {
                    panic!("{statements:?}");
                }
                writer.join().unwrap();
                done.store(true, std::sync::atomic::Ordering::SeqCst);
            });
            let during = count_and_sum(&rt, ALL_AMOUNTS);
            assert!(changed.load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(during, (rows, sum));
            sum += difference;
            let left = i64::from(turn == 5);
            for _ in 0..2 {
                assert_eq!(count_and_sum(&rt, ALL_AMOUNTS), (rows - left, sum));
            }
        }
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
    #[test]
    fn the_cache_shows_whole_transactions_beside_writers() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::time::{Duration, Instant};
        let (_dir, rt) = RedDBRuntime::temp_persistent("cache-beside-writers.rdb");
        seed_filtered_group_by(&rt, 2_000);
        exec_all(
            &rt,
            &[
                "UPDATE sales SET grp = 1, amount = 100 WHERE id < 100",
                "UPDATE sales SET grp = 1, amount = 0 WHERE id BETWEEN 100 AND 199",
            ],
        );
        rt.checkpoint().unwrap();
        batch_insert(
            &rt,
            "INSERT INTO sales (id, grp, amount, other, name) VALUES",
            1_000,
            500,
            |i| {
                let id = 12_000 + i;
                format!("({id}, {}, 50, 1, 'n1')", id % 13)
            },
        );
        rt.db()
            .store()
            .get_collection("sales")
            .unwrap()
            .force_seal()
            .unwrap();
        for sql in [ALL_AMOUNTS, LARGE_AMOUNTS] {
            for _ in 0..3 {
                count_and_sum(&rt, sql);
            }
        }
        let all = count_and_sum(&rt, ALL_AMOUNTS);
        let large = count_and_sum(&rt, LARGE_AMOUNTS);
        let before = rt.inner.memory_accounting.elastic_sql_projections().stats();
        assert!(before.hits > 0);
        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let conflicts = std::sync::Arc::new(AtomicU64::new(0));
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
                                assert!(error.to_string().contains("conflict"));
                                conflicts.fetch_add(1, Ordering::Relaxed);
                                let _ = rt.execute_query("ROLLBACK");
                            }
                        }
                    }
                    stored
                })
            };
        let writers = [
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
            transactions(
                73_503,
                |turn| {
                    let old = 12_000 + turn;
                    vec![
                        format!("DELETE FROM sales WHERE id = {old}"),
                        format!("INSERT INTO sales (id, grp, amount, other, name) VALUES ({}, 1, 50, 1, 'n1')", old + 1_000),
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
                        .unwrap()
                        .force_seal()
                        .unwrap();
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
                    let mut check = || {
                        assert_eq!(count_and_sum(&rt, ALL_AMOUNTS), all);
                        assert_eq!(count_and_sum(&rt, LARGE_AMOUNTS), large);
                        reads += 2;
                    };
                    while Instant::now() < ends {
                        if reader > 0 {
                            check();
                            continue;
                        }
                        run_sql(&rt, "BEGIN");
                        check();
                        std::thread::sleep(Duration::from_millis(60));
                        check();
                        run_sql(&rt, "COMMIT");
                    }
                    reads
                })
            })
            .collect();
        let reads: Vec<_> = readers.into_iter().map(|r| r.join()).collect();
        stop.store(true, Ordering::Release);
        let stored: Vec<_> = writers.into_iter().map(|w| w.join()).collect();
        maintenance.join().unwrap();
        let after = rt.inner.memory_accounting.elastic_sql_projections().stats();
        println!(
            "reads {reads:?}, transactions {stored:?}, conflicts {}, {after:?}",
            conflicts.load(Ordering::Relaxed)
        );
        for reader in reads {
            assert!(reader.unwrap() > 0);
        }
        for writer in stored {
            assert!(writer.unwrap() > 0);
        }
        assert!(after.hits > before.hits);
        assert!(after.checked_snapshot_scans > before.checked_snapshot_scans);
        assert_eq!(count_and_sum(&rt, ALL_AMOUNTS), all);
        assert_eq!(count_and_sum(&rt, LARGE_AMOUNTS), large);
    }
    #[test]
    fn b71a_backed_checkpoint_reopen_and_elastic_projection_limit_offset_parity() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("b71a-backed.rdb");
        {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).unwrap();
            rt.exec("CREATE TABLE sales (id INT PRIMARY KEY, tenant_id INT, amount INT)");
            batch_insert(
                &rt,
                "INSERT INTO sales (id, tenant_id, amount) VALUES",
                17_000,
                1000,
                |i| {
                    let id = (i + 1) as i64;
                    let t = if id % 250 == 0 {
                        "NULL".into()
                    } else {
                        (i % 40).to_string()
                    };
                    format!("({id}, {t}, {})", ((id % 70) - 20) * 3)
                },
            );
            rt.checkpoint().unwrap();
        }
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path)).unwrap();
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        assert!(rt
            .db()
            .store()
            .get_collection("sales")
            .unwrap()
            .has_backing());
        let cols = &["tenant_id", "cnt", "total", "mean"];
        for tail in [
            "ORDER BY tenant_id ASC LIMIT 10",
            "ORDER BY tenant_id DESC LIMIT 10 OFFSET 5",
            "ORDER BY SUM(amount) DESC, tenant_id ASC LIMIT 10 OFFSET 3",
            "ORDER BY tenant_id ASC LIMIT 0",
            "ORDER BY tenant_id ASC LIMIT 10 OFFSET 100",
        ] {
            let fast_sql = format!("SELECT tenant_id, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS mean FROM sales GROUP BY tenant_id {tail}");
            let oracle_sql = fast_sql.replace(
                "GROUP BY tenant_id",
                "GROUP BY tenant_id HAVING COUNT(*) > 0",
            );
            for _ in 0..2 {
                let b = super::fast_single_col_numeric_agg_hits();
                let fast = extract_cols(&rt, &fast_sql, cols);
                assert_eq!(super::fast_single_col_numeric_agg_hits() - b, 1);
                assert_eq!(fast, extract_cols(&rt, &oracle_sql, cols));
            }
        }
        assert!(
            rt.inner
                .memory_accounting
                .elastic_sql_projections()
                .stats()
                .hits
                > 0
        );
    }
}

#[cfg(test)]
mod aggregate_numeric_route_parity_tests {
    use super::agg_test_helpers::num_f64;
    use crate::storage::unified::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
    use crate::RedDBRuntime;
    use reddb_types::Value;
    use std::collections::HashMap;
    const PLANNER_SUM_QUERY: &str = "SELECT bucket, SUM(value) FROM samples GROUP BY bucket";
    const PLANNER_AVG_QUERY: &str = "SELECT bucket, AVG(value) FROM samples GROUP BY bucket";
    const LEGACY_SUM_QUERY: &str =
        "SELECT bucket, SUM(value) FROM samples GROUP BY bucket HAVING COUNT(*) > 0";
    const LEGACY_AVG_QUERY: &str =
        "SELECT bucket, AVG(value) FROM samples GROUP BY bucket HAVING COUNT(*) > 0";
    #[test]
    fn count_hydrates_interned_timeseries_tags() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TIMESERIES latency");
        let points = (0..12)
            .map(|i| {
                format!(
                    r#"('request_ms',{i},{{"shop":"south"}},{})"#,
                    1_796_601_600_000_000_000u64 + i * 600_000_000_000
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        rt.exec(&format!(
            "INSERT INTO latency (metric,value,tags,timestamp) VALUES {points}"
        ));
        for (shop, expected) in [("south", 12), ("north", 0)] {
            let source = format!("FROM latency WHERE tags.shop = '{shop}'");
            assert_eq!(rt.rows(&format!("SELECT value {source}")).len(), expected);
            assert_eq!(
                rt.rows(&format!("SELECT COUNT(*) AS n {source}"))[0].get("n"),
                Some(&Value::Integer(expected as i64))
            );
        }
    }
    fn runtime_with_table(value_type: &str) -> RedDBRuntime {
        let rt = RedDBRuntime::mem();
        rt.exec(&format!(
            "CREATE TABLE samples (bucket TEXT, value {value_type})"
        ));
        rt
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
                named: Some(Box::new(named)),
                ..Default::default()
            }),
        );
        runtime.db().store().insert("samples", entity).unwrap();
    }
    fn aggregate_rows(runtime: &RedDBRuntime, query: &str) -> Vec<(String, f64)> {
        let result = runtime.exec(query);
        let col = result
            .result
            .columns
            .iter()
            .find(|c| c.as_str() != "bucket")
            .unwrap()
            .clone();
        let mut rows: Vec<_> = result
            .result
            .records
            .iter()
            .map(|r| {
                let Value::Text(bucket) = r.get("bucket").unwrap() else {
                    panic!()
                };
                (bucket.to_string(), num_f64(r.get(&col).unwrap()))
            })
            .collect();
        rows.sort_by(|l, r| l.0.cmp(&r.0));
        rows
    }
    #[test]
    fn shared_group_bindings_preserve_aliases_and_output_columns() {
        let runtime = runtime_with_table("INTEGER");
        for (bucket, value) in [("red", -10), ("red", 10), ("blue", 20)] {
            insert(&runtime, bucket, Value::Integer(value));
        }
        let grouped = runtime.exec("SELECT bucket AS tenant, SUM(value) AS amount FROM samples GROUP BY TENANT HAVING COUNT(*) > 0 ORDER BY tenant ASC");
        assert_eq!(grouped.result.columns, ["tenant", "amount"]);
        assert_eq!(grouped.result.records.len(), 2);
        for (rec, (tenant, amount)) in grouped
            .result
            .records
            .iter()
            .zip([("blue", 20.0), ("red", 0.0)])
        {
            assert_eq!(rec.get("tenant"), Some(&Value::text(tenant)));
            assert_eq!(rec.get("bucket"), Some(&Value::text(tenant)));
            assert_eq!(num_f64(rec.get("amount").unwrap()), amount);
        }
        let grouped = runtime.exec("SELECT SUM(value) AS amount, bucket AS tenant, ABS(value) AS magnitude FROM samples GROUP BY tenant, magnitude HAVING COUNT(*) > 0 ORDER BY tenant ASC");
        assert_eq!(grouped.result.columns, ["tenant", "magnitude", "amount"]);
        assert_eq!(grouped.result.records.len(), 2);
        for (rec, (tenant, mag, amount)) in grouped
            .result
            .records
            .iter()
            .zip([("blue", 20.0, 20.0), ("red", 10.0, 0.0)])
        {
            assert_eq!(rec.get("tenant"), Some(&Value::text(tenant)));
            assert_eq!(num_f64(rec.get("magnitude").unwrap()), mag);
            assert_eq!(num_f64(rec.get("amount").unwrap()), amount);
        }
        let error = runtime.exec_err("SELECT bucket AS tenant, SUM(value) FROM samples AS s GROUP BY s.tenant HAVING COUNT(*) > 0");
        assert!(error.to_string().contains("must appear in GROUP BY"));
    }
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
            let result = runtime
                .exec(&format!("SELECT MIN(bucket) AS bucket, COUNT(*) AS n FROM samples GROUP BY bucket {having}"))
                .result;
            assert_eq!(result.columns, ["bucket", "n"]);
            let mut rows: Vec<_> = result
                .records
                .iter()
                .map(|row| {
                    (
                        row.get("bucket").unwrap().plain_text(),
                        num_f64(row.get("n").unwrap()),
                    )
                })
                .collect();
            rows.sort_by(|l, r| l.0.cmp(&r.0));
            let expected: Vec<_> = expected
                .into_iter()
                .map(|(b, n)| (b.to_string(), f64::from(n)))
                .collect();
            assert_eq!(rows, expected);
        }
    }
    #[test]
    fn shared_shape_validation_retains_native_h3_admission() {
        let runtime = runtime_with_table("BIGINT");
        for sql in [
            "SELECT H3_PARENT(bucket, 16) AS cell, COUNT(*) FROM samples GROUP BY cell",
            "SELECT COUNT(*) FROM samples GROUP BY H3_PARENT(bucket, 16)",
        ] {
            assert!(runtime
                .exec_err(sql)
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
        for (sql, col) in [
            ("SELECT bucket, COUNT(*) AS n FROM samples GROUP BY bucket HAVING PERCENTILE(value, 0.25) = 10 ORDER BY PERCENTILE(value, 0.75) DESC, bucket ASC LIMIT 1 OFFSET 1", "n"),
            (r#"SELECT bucket, COUNT(*) AS "sum(value)" FROM samples GROUP BY bucket HAVING SUM(value) >= 15 ORDER BY SUM(value) DESC, bucket ASC LIMIT 1 OFFSET 1"#, "sum(value)"),
        ] {
            let res = runtime.exec(sql).result;
            assert_eq!(res.columns, vec!["bucket", col]);
            assert_eq!(res.records.len(), 1);
            assert_eq!(res.records[0].get("bucket"), Some(&Value::text("red")));
            assert_eq!(num_f64(res.records[0].get(col).unwrap()), 4.0);
        }
    }
    #[test]
    fn shared_result_phase_preserves_empty_aggregates_and_wide_pages() {
        let runtime = runtime_with_table("BIGINT");
        for (bucket, value) in [("red", 10), ("red", 20), ("blue", 5), ("blue", 10)] {
            insert(&runtime, bucket, Value::BigInt(value));
        }
        for limit in [1u64 << 32, (1u64 << 32) + 1, i64::MAX as u64] {
            let res = runtime
                .exec(&format!("SELECT bucket, SUM(value) AS amount FROM samples GROUP BY bucket HAVING MAX(value) > 0 ORDER BY SUM(value) DESC LIMIT {limit}"))
                .result;
            assert_eq!(res.columns, vec!["bucket", "amount"]);
            assert_eq!(res.records.len(), 2);
            assert_eq!(res.records[0].get("bucket"), Some(&Value::text("red")));
        }
        assert!(runtime
            .rows("SELECT bucket, SUM(value) AS amount FROM samples GROUP BY bucket HAVING MAX(value) > 0 ORDER BY SUM(value) DESC LIMIT 1 OFFSET 4294967296")
            .is_empty());
        let empty = runtime.rows("SELECT COUNT(*) AS n, SUM(value) AS amount, MEDIAN(value) AS middle FROM samples WHERE value > 1000");
        assert_eq!(empty.len(), 1);
        assert_eq!(num_f64(empty[0].get("n").unwrap()), 0.0);
        assert_eq!(empty[0].get("amount"), Some(&Value::Null));
        assert_eq!(empty[0].get("middle"), Some(&Value::Null));
        assert!(runtime
            .rows("SELECT bucket, COUNT(*) AS n FROM samples WHERE value > 1000 GROUP BY bucket HAVING MAX(value) > 0")
            .is_empty());
    }
    #[test]
    fn shared_planning_reuses_aliases_and_hidden_aggregates() {
        let runtime = runtime_with_table("BIGINT");
        for (bucket, value) in [("red", 10), ("red", 20), ("blue", 5), ("blue", 10)] {
            insert(&runtime, bucket, Value::BigInt(value));
        }
        let visible = runtime
            .exec("SELECT bucket, SUM(value) AS amount FROM samples GROUP BY bucket HAVING SUM(value) >= 10 ORDER BY SUM(value) DESC, bucket ASC")
            .result;
        assert_eq!(visible.columns, vec!["bucket", "amount"]);
        assert_eq!(visible.records.len(), 2);
        for (rec, (bucket, amount)) in visible.records.iter().zip([("red", 30.0), ("blue", 15.0)]) {
            assert_eq!(rec.get("bucket"), Some(&Value::text(bucket)));
            assert_eq!(num_f64(rec.get("amount").unwrap()), amount);
        }
        let hidden = runtime
            .exec("SELECT bucket, COUNT(*) AS n FROM samples GROUP BY bucket HAVING SUM(value) >= 10 ORDER BY SUM(value) DESC, bucket ASC LIMIT 1 OFFSET 1")
            .result;
        assert_eq!(hidden.columns, vec!["bucket", "n"]);
        assert_eq!(hidden.records.len(), 1);
        assert_eq!(hidden.records[0].get("bucket"), Some(&Value::text("blue")));
        assert_eq!(num_f64(hidden.records[0].get("n").unwrap()), 2.0);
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
            let recs = runtime.rows(&format!("SELECT bucket, {select} FROM samples GROUP BY bucket HAVING COUNT(*) > 0"));
            assert_eq!(recs.len(), 1);
            for (name, expected) in [("total", 30.0), ("mean", 15.0), ("variance", 25.0), ("deviation", 5.0)] {
                assert_eq!(num_f64(recs[0].get(name).unwrap()), expected);
            }
        }
    }
    #[test]
    fn sum_and_avg_bigint_agree_on_planner_and_legacy_routes() {
        let runtime = runtime_with_table("BIGINT");
        insert(&runtime, "all", Value::BigInt(10));
        insert(&runtime, "all", Value::BigInt(20));
        let (exp_sum, exp_avg) = (
            vec![("all".to_string(), 30.0)],
            vec![("all".to_string(), 15.0)],
        );
        assert_eq!(aggregate_rows(&runtime, PLANNER_SUM_QUERY), exp_sum);
        assert_eq!(aggregate_rows(&runtime, LEGACY_SUM_QUERY), exp_sum);
        assert_eq!(aggregate_rows(&runtime, PLANNER_AVG_QUERY), exp_avg);
        assert_eq!(aggregate_rows(&runtime, LEGACY_AVG_QUERY), exp_avg);
    }
    #[test]
    fn sum_boolean_counts_true_values_on_planner_and_legacy_routes() {
        let runtime = runtime_with_table("BOOLEAN");
        for b in [true, false, true] {
            insert(&runtime, "all", Value::Boolean(b));
        }
        assert_eq!(aggregate_rows(&runtime, PLANNER_SUM_QUERY)[0].1, 2.0);
        assert_eq!(aggregate_rows(&runtime, LEGACY_SUM_QUERY)[0].1, 2.0);
    }
    #[test]
    fn nonfinite_float_propagates_on_planner_and_legacy_routes() {
        let runtime = runtime_with_table("FLOAT");
        for (b, v) in [
            ("infinity", 1.0),
            ("infinity", f64::INFINITY),
            ("nan", 1.0),
            ("nan", f64::NAN),
        ] {
            insert(&runtime, b, Value::Float(v));
        }
        for query in [PLANNER_SUM_QUERY, LEGACY_SUM_QUERY] {
            let rows = aggregate_rows(&runtime, query);
            assert_eq!(rows[0], ("infinity".to_string(), f64::INFINITY));
            assert_eq!(rows[1].0, "nan");
            assert!(rows[1].1.is_nan());
        }
    }
}

#[cfg(test)]
mod materialization_limit_tests {
    use crate::api::RedDBError;
    use crate::RedDBRuntime;
    fn seed_distinct(rt: &RedDBRuntime, distinct: usize) {
        rt.exec("CREATE TABLE big_table (id INT, name TEXT, city TEXT)");
        for i in 0..distinct {
            rt.exec(&format!(
                "INSERT INTO big_table (id, name, city) VALUES ({i}, 'n{i}', 'c{i}')"
            ));
        }
    }
    fn set_limit(rt: &RedDBRuntime, limit: u64) {
        rt.exec(&format!(
            "SET CONFIG stream.executor.max_materialized_rows = {limit}"
        ));
    }
    fn assert_limit_err(sql: &str, expected_exec: &str) {
        let rt = RedDBRuntime::mem();
        seed_distinct(&rt, 25);
        set_limit(&rt, 10);
        match rt.exec_err(sql) {
            RedDBError::MaterializationLimitExceeded {
                executor,
                limit,
                current,
            } => {
                assert_eq!((executor, limit), (expected_exec, 10));
                assert!(current > 10);
            }
            other => panic!("{other:?}"),
        }
    }
    #[test]
    fn aggregation_over_limit_terminates_with_named_error() {
        assert_limit_err(
            "SELECT COUNT(*), city FROM big_table GROUP BY city",
            "aggregation",
        );
    }
    #[test]
    fn sort_over_limit_terminates_with_named_error() {
        assert_limit_err("SELECT * FROM big_table ORDER BY name", "sort");
    }
    #[test]
    fn aggregation_within_limit_returns_full_result() {
        let rt = RedDBRuntime::mem();
        seed_distinct(&rt, 25);
        set_limit(&rt, 1000);
        assert_eq!(
            rt.rows("SELECT COUNT(*), city FROM big_table GROUP BY city")
                .len(),
            25
        );
    }
    #[test]
    fn sort_within_limit_returns_full_result() {
        let rt = RedDBRuntime::mem();
        seed_distinct(&rt, 25);
        set_limit(&rt, 1000);
        assert_eq!(rt.rows("SELECT * FROM big_table ORDER BY name").len(), 25);
    }
    #[test]
    fn default_ceiling_leaves_small_queries_untouched() {
        let rt = RedDBRuntime::mem();
        seed_distinct(&rt, 25);
        assert_eq!(
            rt.rows("SELECT COUNT(*), city FROM big_table GROUP BY city")
                .len(),
            25
        );
        assert_eq!(rt.rows("SELECT * FROM big_table ORDER BY name").len(), 25);
    }
    #[test]
    fn window_over_limit_terminates_with_named_error() {
        assert_limit_err(
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM big_table",
            "window",
        );
    }
    #[test]
    fn window_within_limit_returns_full_result() {
        let rt = RedDBRuntime::mem();
        seed_distinct(&rt, 25);
        set_limit(&rt, 1000);
        assert_eq!(
            rt.rows("SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM big_table")
                .len(),
            25
        );
    }
    #[test]
    fn config_hot_reload_affects_new_queries_only() {
        let rt = RedDBRuntime::mem();
        seed_distinct(&rt, 25);
        set_limit(&rt, 5);
        assert!(matches!(
            rt.execute_query("SELECT COUNT(*), city FROM big_table GROUP BY city"),
            Err(RedDBError::MaterializationLimitExceeded { .. })
        ));
        set_limit(&rt, 1000);
        assert_eq!(
            rt.rows("SELECT COUNT(*), city FROM big_table GROUP BY city")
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
        assert!(AggregateGroupKey::decode(&mut &[][..]).unwrap().is_none());
        assert!(AggregateGroup::decode(&mut &[][..]).unwrap().is_none());
        for length in 1..4 {
            assert!(AggregateGroupKey::decode(&mut &vec![0_u8; length][..]).is_err());
            assert!(AggregateGroup::decode(&mut &vec![0_u8; length][..]).is_err());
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
        let plan = CompiledAggPlan::compile(&projections).unwrap();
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
        let mut encoded = Vec::new();
        group(&source[..2]).encode(&mut encoded).unwrap();
        let mut input = encoded.as_slice();
        let mut decoded = AggregateGroup::decode(&mut input).unwrap().unwrap();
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
        let plan = CompiledAggPlan::compile(&[Projection::Function(
            "SUM_DISTINCT".into(),
            vec![Projection::column("n")],
        )])
        .unwrap();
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
        group.encode(&mut encoded).unwrap();
        let small_budget = 8 * std::mem::size_of::<reddb_types::CanonicalKey>();
        assert!(encoded.len() < small_budget);
        assert!(AggregateGroup::decode_with_budget(
            &mut encoded.as_slice(),
            &mut SpillDecodeBudget::new(small_budget)
        )
        .is_err());
        let decoded = AggregateGroup::decode_with_budget(
            &mut encoded.as_slice(),
            &mut SpillDecodeBudget::new(4096),
        )
        .unwrap()
        .unwrap();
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
        let dir = tempfile::tempdir().unwrap();
        let plan = CompiledAggPlan::compile(&[]).unwrap();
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
        let mut result = agg.drain().map_err(|e| e.to_string())?;
        assert_eq!(result.len(), 1);
        Ok(result.remove(&Vec::new()).unwrap().group_values)
    }
    #[test]
    fn spill_decode_respects_expanded_state_allocation_limit() {
        let values = vec![Value::Array(vec![Value::text("x".repeat(32 * 1024))])];
        let result = drain_values(values.clone(), 4096);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("limit"));
        assert_eq!(drain_values(values.clone(), 128 * 1024).unwrap(), values);
    }
    #[test]
    fn spill_decode_shares_the_allocation_allowance_across_state_values() {
        let value = Value::Array(vec![Value::Blob(vec![b'x'; 2400])]);
        assert_eq!(
            drain_values(vec![value.clone()], 4096).unwrap(),
            vec![value.clone()]
        );
        let values = vec![value.clone(), value.clone(), value];
        assert!(drain_values(values.clone(), 4096).is_err());
        assert_eq!(drain_values(values.clone(), 128 * 1024).unwrap(), values);
    }
    #[test]
    fn spill_decode_shares_the_allowance_between_key_and_state() {
        let key = vec![GroupKeyPart::Rendered("k".repeat(1500))];
        let values = vec![Value::Array(vec![Value::Blob(vec![b'x'; 2400])])];
        let plan = CompiledAggPlan::compile(&[]).unwrap();
        let group = AggregateGroup {
            group_values: values.clone(),
            state: SlottedAggState::new(&plan),
        };
        let mut key_bytes = Vec::new();
        key.encode(&mut key_bytes).unwrap();
        AggregateGroupKey::decode_with_budget(
            &mut key_bytes.as_slice(),
            &mut SpillDecodeBudget::new(4096),
        )
        .unwrap();
        assert_eq!(drain_values(values.clone(), 4096).unwrap(), values);
        for limit in [4096, 128 * 1024] {
            let dir = tempfile::tempdir().unwrap();
            let mut agg = SpilledHashAgg::new(dir.path(), limit, 1);
            agg.accumulate(key.clone(), group.clone()).unwrap();
            agg.spill_partition().unwrap();
            assert!(agg.total_spilled_bytes < limit as u64);
            match agg.drain() {
                Err(e) if limit == 4096 => assert!(e.to_string().contains("limit")),
                Ok(mut groups) if limit > 4096 => {
                    assert_eq!(groups.remove(&key).unwrap().group_values, values)
                }
                _ => panic!(),
            }
        }
    }
    #[test]
    fn hostile_vector_lengths_fail_admission_before_allocation_or_body_reads() {
        let prefix = 100_000_u32.to_le_bytes();
        let mut budget = SpillDecodeBudget::new(4096);
        let e1 = AggregateGroupKey::decode_with_budget(&mut &prefix[..], &mut budget)
            .map(|_| ())
            .unwrap_err();
        assert!(e1.to_string().contains("allocation limit"));
        let e2 = AggregateGroup::decode_with_budget(&mut &prefix[..], &mut budget)
            .map(|_| ())
            .unwrap_err();
        assert!(e2.to_string().contains("allocation limit"));
        let mut state = Vec::from(0_u32.to_le_bytes());
        state.extend_from_slice(&0_u64.to_le_bytes());
        state.extend_from_slice(&prefix);
        let e3 = AggregateGroup::decode_with_budget(&mut state.as_slice(), &mut budget)
            .map(|_| ())
            .unwrap_err();
        assert!(e3.to_string().contains("allocation limit"));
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
            .unwrap_err()
            .to_string()
            .contains("trailing bytes"));
        let mut unknown = Vec::from(1_u32.to_le_bytes());
        unknown.push(254);
        assert!(AggregateGroup::decode(&mut unknown.as_slice())
            .map(|_| ())
            .unwrap_err()
            .to_string()
            .contains("unknown spill value tag"));
    }
    #[test]
    fn spill_decode_shares_the_allowance_across_every_group_in_a_batch() {
        let projection =
            Projection::Function("ARRAY_AGG".into(), vec![Projection::Column("value".into())]);
        let plan = CompiledAggPlan::compile(std::slice::from_ref(&projection)).unwrap();
        let value = Value::Array(vec![Value::Blob(vec![b'x'; 2400])]);
        for limit in [4096, 128 * 1024] {
            let dir = tempfile::tempdir().unwrap();
            let mut agg = SpilledHashAgg::new(dir.path(), limit, 1);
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
                group.encode(&mut encoded).unwrap();
                AggregateGroup::decode_with_budget(
                    &mut encoded.as_slice(),
                    &mut SpillDecodeBudget::new(4096),
                )
                .map(|_| ())
                .unwrap();
                agg.accumulate(build_aggregate_group_key(&group.group_values), group)
                    .unwrap();
            }
            agg.spill_partition().unwrap();
            assert_eq!(agg.spilled_batch_count(), 1);
            assert!(agg.total_spilled_bytes < 1024);
            match agg.drain() {
                Err(e) if limit == 4096 => assert!(e.to_string().contains("limit")),
                Ok(groups) if limit > 4096 => {
                    assert_eq!(groups.len(), 3);
                    for index in 0..3 {
                        let key = build_aggregate_group_key(&[Value::Integer(index)]);
                        let group = &groups[&key];
                        let (_, result) = reddb_engine::query::runtime::aggregation::aggregate_projection_result_with_host(
                            &NativeAggregateHost, &projection, &group.state, &plan,
                        ).unwrap();
                        assert_eq!(result, Value::Array(vec![value.clone()]));
                        assert_eq!(group.group_values, vec![Value::Integer(index)]);
                    }
                }
                _ => panic!(),
            }
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        }
    }
}

#[cfg(test)]
mod streaming_group_memory_tests {
    use super::agg_test_helpers::exec_all;
    use crate::storage::no_malloc_hot_paths::measure_allocations;
    use crate::storage::{EntityData, EntityId, UnifiedEntity};
    use crate::RedDBRuntime;
    use reddb_types::Value;
    fn grouped_runtime() -> RedDBRuntime {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE grouped_rows (cohort INTEGER, amount INTEGER)");
        let fields = vec!["cohort".to_string(), "amount".to_string()];
        rt.db()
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
            .unwrap();
        rt
    }
    #[test]
    fn grouped_sql_shares_output_schema_and_preserves_nullable_slots() {
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE events (g INTEGER, v INTEGER)",
                "INSERT INTO events (g, v) VALUES (NULL, NULL), (7, 3), (7, NULL)",
            ],
        );
        let output = rt
            .exec("SELECT g, COUNT(*), COUNT(v), SUM(v) FROM events GROUP BY g")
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
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "CREATE TABLE events (g INTEGER, amount INTEGER, stamp INTEGER)",
                "INSERT INTO events (g, amount, stamp) VALUES (4, 7, NULL), (4, 12, 1)",
            ],
        );
        let recs = rt.rows("SELECT g, SUM(amount), COUNT(*), COUNT(stamp) FROM events GROUP BY g");
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].get("SUM(amount)"), Some(&Value::Integer(19)));
        assert_eq!(recs[0].get("COUNT(*)"), Some(&Value::Integer(2)));
        assert_eq!(recs[0].get("COUNT(stamp)"), Some(&Value::Integer(1)));
    }
    #[test]
    fn aggregate_output_keeps_last_value_for_colliding_column_names() {
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                r#"CREATE TABLE events ("COUNT(*)" INTEGER)"#,
                r#"INSERT INTO events ("COUNT(*)") VALUES (7), (7)"#,
            ],
        );
        let result = rt
            .exec(r#"SELECT "COUNT(*)", COUNT(*) FROM events GROUP BY "COUNT(*)""#)
            .result;
        assert_eq!(result.columns, ["COUNT(*)", "COUNT(*)"]);
        assert_eq!(result.records.len(), 1);
        assert_eq!(result.records[0].get("COUNT(*)"), Some(&Value::Integer(2)));
    }
    #[test]
    fn group_by_one_group_does_not_buffer_every_input_row() {
        let rt = grouped_runtime();
        exec_all(
            &rt,
            &[
                "SET CONFIG stream.executor.max_materialized_rows = 1",
                "SET CONFIG runtime.result_cache.enabled = false",
            ],
        );
        let (result, allocation) = measure_allocations(|| {
            rt.execute_query(
                "SELECT cohort, COUNT(*), SUM(amount) FROM grouped_rows GROUP BY cohort",
            )
        });
        let recs = result.unwrap().result.records;
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].get("COUNT(*)"), Some(&Value::Integer(8192)));
        assert_eq!(recs[0].get("SUM(amount)"), Some(&Value::Integer(16384)));
        assert!(allocation.largest_allocation_bytes <= 64 * 1024);
    }
    #[test]
    fn group_by_rejects_next_group_before_scanning_remaining_rows() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE grouped_many (cohort INTEGER)");
        for id in 0..25 {
            rt.exec(&format!("INSERT INTO grouped_many (cohort) VALUES ({id})"));
        }
        rt.exec("SET CONFIG stream.executor.max_materialized_rows = 10");
        match rt.exec_err("SELECT cohort, COUNT(*) FROM grouped_many GROUP BY cohort") {
            crate::RedDBError::MaterializationLimitExceeded {
                executor,
                limit,
                current,
            } => {
                assert_eq!((executor, limit, current), ("aggregation", 10, 11));
            }
            other => panic!("{other:?}"),
        }
    }
    #[test]
    fn an_absent_integer_still_charges_the_filtered_count_scan() {
        let rt = grouped_runtime();
        let budget = crate::runtime::function_budget::Scope::enter(256, 10_000).unwrap();
        let sql = "SELECT COUNT(*) AS n FROM grouped_rows WHERE cohort=99999";
        assert!(rt.exec_err(sql).to_string().contains("work_max"));
        drop(budget);
        assert_eq!(rt.rows(sql)[0].get("n"), Some(&Value::Integer(0)));
    }
    #[test]
    fn interrupted_group_scan_does_not_return_or_cache_partial_aggregates() {
        let rt = grouped_runtime();
        let sql = "SELECT cohort, COUNT(*) FROM grouped_rows GROUP BY cohort";
        {
            let _budget = crate::runtime::function_budget::Scope::enter(256, 10_000).unwrap();
            assert!(rt.exec_err(sql).to_string().contains("work_max"));
        }
        let recs = rt.rows(sql);
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].get("COUNT(*)"), Some(&Value::Integer(8192)));
    }
}

#[cfg(test)]
mod dense_document_count_tests {
    use super::super::document_scan::{
        borrowed_doc_scan_override_lock, ScopedBorrowedDocScanOverride,
    };
    use super::agg_test_helpers::{batch_insert, bounded_opts};
    use crate::runtime::execution_context::{current_connection_id, set_current_connection_id};
    use crate::storage::doc_bitmap_cache::{
        doc_bitmap_override_lock, ScopedDocBitmapCacheOverride,
    };
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::sync::atomic::Ordering;
    const SQL: &str = "SELECT COUNT(*) AS n FROM docs WHERE score >= 10";
    fn with_dense_overrides(f: impl FnOnce()) {
        let _borrowed = borrowed_doc_scan_override_lock();
        let _bitmap = doc_bitmap_override_lock();
        let _on = ScopedBorrowedDocScanOverride::force(true);
        let _cache = ScopedDocBitmapCacheOverride::force(true);
        f();
    }
    fn fixture(rows: usize, mixed: bool) -> (tempfile::TempDir, RedDBOptions) {
        let dir = tempfile::tempdir().unwrap();
        let opts = bounded_opts(&dir.path().join("counts.rdb"));
        let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
        rt.exec("CREATE DOCUMENT docs");
        batch_insert(&rt, "INSERT INTO docs DOCUMENT VALUES", rows, 250, |i| {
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
                r#"({"doc_id":9})"#.to_owned()
            } else {
                format!(r#"({{"doc_id":{i},"score":{score}}})"#)
            }
        });
        rt.checkpoint().unwrap();
        (dir, opts)
    }
    fn open(opts: &RedDBOptions) -> RedDBRuntime {
        let mut rt = RedDBRuntime::with_options(opts.clone()).unwrap();
        rt.stop_background_tasks_for_test();
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        rt
    }
    fn count(rt: &RedDBRuntime, sql: &str) -> i64 {
        let rows = rt.rows(sql);
        let Some(Value::Integer(n)) = rows[0].get("n") else {
            panic!()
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
        with_dense_overrides(|| {
            let (_dir, opts) = fixture(24_500, false);
            for _ in 0..2 {
                let rt = open(&opts);
                warm(&rt, 24_251);
                let (result, metrics) =
                    reddb_engine::storage::scan_metrics::capture(|| count(&rt, SQL));
                assert_eq!((result, hits(&rt)), (24_251, 1));
                let scan = metrics.count_scan.unwrap();
                assert_eq!((scan.matched, scan.decoded, scan.resident), (24_251, 0, 0));
                for bound in [0, 1, 255, 256, 257] {
                    let expected = (0..24_500)
                        .filter(|&i| (if i == 0 { 256 } else { i % 1000 }) >= bound)
                        .count();
                    assert_eq!(
                        count(
                            &rt,
                            &format!("SELECT COUNT(*) AS n FROM docs WHERE score >= {bound}")
                        ),
                        expected as i64
                    );
                }
                assert_eq!(hits(&rt), 5);
            }
        });
    }
    #[test]
    fn b147g_mixed_types_recheck_against_stock_scan() {
        with_dense_overrides(|| {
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
        });
    }
    #[test]
    fn b147g_snapshot_overlay_and_checkpoint_do_not_reuse_stale_counts() {
        with_dense_overrides(|| {
            let (_dir, opts) = fixture(128, false);
            let rt = open(&opts);
            warm(&rt, 119);
            assert_eq!((count(&rt, SQL), hits(&rt)), (119, 1));
            rt.exec("BEGIN ISOLATION LEVEL SERIALIZABLE");
            assert_eq!(count(&rt, SQL), 119);
            rt.exec("ROLLBACK");
            assert_eq!(hits(&rt), 1);
            let previous = current_connection_id();
            set_current_connection_id(20);
            rt.exec("BEGIN ISOLATION LEVEL REPEATABLE READ");
            assert_eq!(count(&rt, SQL), 119);
            set_current_connection_id(10);
            rt.exec("UPDATE docs SET score = 2 WHERE doc_id = 100");
            rt.exec("DELETE FROM docs WHERE doc_id = 101");
            rt.exec(r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":200,"score":300})"#);
            assert_eq!(count(&rt, SQL), 118);
            set_current_connection_id(20);
            assert_eq!(count(&rt, SQL), 119);
            rt.exec("COMMIT");
            set_current_connection_id(previous);
            assert_eq!((count(&rt, SQL), hits(&rt)), (118, 1));
            rt.checkpoint().unwrap();
            drop(rt);
            let rt = open(&opts);
            for _ in 0..3 {
                assert_eq!(count(&rt, SQL), 118);
            }
        });
    }
    #[test]
    fn b147g_count_respects_work_limits_cancellation_and_ttl() {
        use crate::runtime::{function_budget, query_budget::RequestCancellation};
        with_dense_overrides(|| {
            let (_dir, opts) = fixture(128, false);
            let rt = open(&opts);
            warm(&rt, 119);
            {
                let _scope = function_budget::Scope::enter(16, 10_000).unwrap();
                assert!(rt.exec_err(SQL).to_string().contains("work_max"));
            }
            {
                let cancel = RequestCancellation::new();
                let _scope = cancel.install();
                cancel.cancel();
                assert!(rt.execute_query(SQL).is_err());
            }
            assert_eq!((hits(&rt), count(&rt, SQL), hits(&rt)), (0, 119, 1));
            rt.exec(
                r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":200,"score":300}) WITH TTL 24 h"#,
            );
            rt.checkpoint().unwrap();
            drop(rt);
            let rt = open(&opts);
            assert!(rt.db().collection_has_timed_visibility("docs"));
            for _ in 0..3 {
                assert_eq!(count(&rt, SQL), 120);
            }
            assert_eq!(hits(&rt), 0);
        });
    }
    #[test]
    fn b147g_warm_count_respects_rls_and_masking() {
        use crate::auth::{AuthConfig, AuthStore, Role};
        use crate::runtime::execution_context::{
            clear_current_auth_identity, set_current_auth_identity,
        };
        with_dense_overrides(|| {
            let (_dir, opts) = fixture(128, false);
            let rt = open(&opts);
            warm(&rt, 119);
            rt.exec("ALTER COLLECTION docs ENABLE ROW LEVEL SECURITY");
            rt.exec("CREATE POLICY partial_docs ON docs FOR SELECT USING (doc_id < 20)");
            let auth = std::sync::Arc::new(AuthStore::new(AuthConfig::default()));
            auth.bootstrap("admin", "admin-pw").unwrap();
            auth.set_enforcement_mode(
                crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac,
            );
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
                    data_type: "TEXT".into(),
                    masking: Some(reddb_types::catalog::ColumnMaskingFunction::Email),
                    ..Default::default()
                });
            masked
                .db()
                .save_collection_contract(contract.clone())
                .unwrap();
            masked.sync_table_masking_from_contract(&contract);
            assert_eq!((count(&masked, SQL), hits(&masked)), (119, 0));
        });
    }
}

#[cfg(test)]
mod indexed_aggregate_tests {
    use super::agg_test_helpers::{
        batch_insert, exec_all, num_f64, num_i64, snapshot_rows, spill_merge,
    };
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
        exec_all(
            runtime,
            &[
                "CREATE TABLE ledger (id TEXT PRIMARY KEY, environment TEXT, organization_id TEXT, occurred_at TEXT, item TEXT, amount INTEGER)",
                "CREATE INDEX ledger_period ON ledger (environment, organization_id, occurred_at)",
                "CREATE INDEX ledger_item ON ledger (item) USING HASH",
            ],
        );
        batch_insert(
            runtime,
            "INSERT INTO ledger (id, environment, organization_id, occurred_at, item, amount) VALUES",
            rows.len(),
            250,
            |i| {
                let r = &rows[i];
                format!("('{}','stg','{}','{}','{}',{})", r.id, r.organization, r.occurred_at, r.item, r.amount)
            },
        );
    }
    fn integer(record: &UnifiedRecord, alias: &str, expression: &str) -> Option<i64> {
        match record.get(alias).or_else(|| record.get(expression))? {
            Value::Null => None,
            other => Some(num_i64(other)),
        }
    }
    fn text(record: &UnifiedRecord, alias: &str, expression: &str) -> Option<String> {
        match record.get(alias).or_else(|| record.get(expression))? {
            Value::Text(t) => Some(t.to_string()),
            Value::Null => None,
            other => panic!("{alias}: {other:?}"),
        }
    }
    fn period(organization: &str, from: &str, to: &str) -> String {
        format!("environment = 'stg' AND organization_id = '{organization}' AND occurred_at >= '{from}' AND occurred_at < '{to}'")
    }
    fn check(runtime: &RedDBRuntime, rows: &[Row], organization: &str, from: &str, to: &str) {
        let within: Vec<_> = rows
            .iter()
            .filter(|r| {
                r.organization == organization
                    && r.occurred_at.as_str() >= from
                    && r.occurred_at.as_str() < to
            })
            .collect();
        let filter = period(organization, from, to);
        let recs = runtime.rows(&format!(
            "SELECT COUNT(*) AS n, SUM(amount) AS total, MIN(occurred_at) AS first_at, MAX(occurred_at) AS last_at FROM ledger WHERE {filter}"
        ));
        assert_eq!(recs.len(), 1);
        let rec = &recs[0];
        assert_eq!(
            integer(rec, "n", "COUNT(*)").unwrap_or(0),
            within.len() as i64
        );
        assert_eq!(
            integer(rec, "total", "SUM(amount)").unwrap_or(0),
            within.iter().map(|r| r.amount).sum::<i64>()
        );
        assert_eq!(
            text(rec, "first_at", "MIN(occurred_at)"),
            within.iter().map(|r| r.occurred_at.clone()).min()
        );
        assert_eq!(
            text(rec, "last_at", "MAX(occurred_at)"),
            within.iter().map(|r| r.occurred_at.clone()).max()
        );
        let mut expected = BTreeMap::<String, (i64, i64)>::new();
        for row in &within {
            let e = expected.entry(row.item.to_string()).or_default();
            e.0 += 1;
            e.1 += row.amount;
        }
        for grouping in ["item", "organization_id, item"] {
            let got: BTreeMap<_, _> = runtime
                .rows(&format!(
                    "SELECT {grouping}, COUNT(*) AS n, SUM(amount) AS total FROM ledger WHERE {filter} GROUP BY {grouping}"
                ))
                .iter()
                .map(|r| {
                    (
                        text(r, "item", "item").unwrap(),
                        (integer(r, "n", "COUNT(*)").unwrap(), integer(r, "total", "SUM(amount)").unwrap()),
                    )
                })
                .collect();
            assert_eq!(got, expected);
        }
    }
    fn indexed_aggregates() -> u64 {
        INDEXED_AGGREGATES.with(|a| a.get())
    }
    fn count(runtime: &RedDBRuntime, filter: &str) -> i64 {
        let recs = runtime.rows(&format!("SELECT COUNT(*) AS n FROM ledger WHERE {filter}"));
        integer(&recs[0], "n", "COUNT(*)").unwrap_or(0)
    }
    fn b35c_options(path: &std::path::Path) -> RedDBOptions {
        let mut opts = RedDBOptions::persistent(path)
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        opts.group_commit.window_us_override = Some(0);
        opts
    }
    #[test]
    fn a_proven_integer_match_does_not_apply_to_the_next_row() {
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "CREATE TABLE ledger (bucket INT)",
                "INSERT INTO ledger (bucket) VALUES (7),(NULL),(7),(9),(NULL)",
            ],
        );
        assert_eq!(
            (
                count(&rt, "bucket=7"),
                count(&rt, "bucket=9"),
                count(&rt, "bucket=8")
            ),
            (2, 1, 0)
        );
    }
    #[test]
    fn scalar_count_preserves_empty_results_aliases_and_other_aggregate_slots() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE ledger (bucket INT, amount INT)");
        let empty = rt.rows("SELECT COUNT(*) AS n FROM ledger WHERE bucket=7");
        assert_eq!(
            (empty.len(), empty[0].get("n")),
            (1, Some(&Value::Integer(0)))
        );
        rt.exec("INSERT INTO ledger (bucket, amount) VALUES (7,10),(7,NULL),(1,20)");
        let same = rt.rows("SELECT COUNT(*) AS n, COUNT(*) AS total FROM ledger WHERE bucket=7");
        for alias in ["n", "total"] {
            assert_eq!(same[0].get(alias), Some(&Value::Integer(2)));
        }
        let mixed =
            rt.rows("SELECT COUNT(*) AS n, COUNT(amount) AS present FROM ledger WHERE bucket=7");
        assert_eq!(
            (mixed[0].get("n"), mixed[0].get("present")),
            (Some(&Value::Integer(2)), Some(&Value::Integer(1)))
        );
        assert_eq!(
            rt.rows("SELECT COUNT(*) FILTER (WHERE amount=10) AS n FROM ledger")[0].get("n"),
            Some(&Value::Integer(1))
        );
        assert_eq!(
            rt.rows("SELECT COUNT(*) AS n FROM ledger WHERE bucket=7 HAVING SUM(amount)=10")[0]
                .get("n"),
            Some(&Value::Integer(2))
        );
        assert!(rt
            .rows("SELECT COUNT(*) AS n FROM ledger WHERE bucket=8 HAVING COUNT(*)>0")
            .is_empty());
        assert!(rt
            .rows("SELECT COUNT(*) AS n FROM ledger WHERE bucket=7 LIMIT 1 OFFSET 1")
            .is_empty());
    }
    #[test]
    fn filtered_count_ignores_expired_and_deleted_matching_rows() {
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "CREATE TABLE ledger (entry INT, bucket INT)",
                "INSERT INTO ledger (entry, bucket) VALUES (1,7),(2,7),(3,9)",
                "INSERT INTO ledger (entry, bucket, _expires_at) VALUES (4,7,1)",
                "DELETE FROM ledger WHERE entry=2",
            ],
        );
        for (bucket, expected) in [(7, 1), (9, 1), (8, 0)] {
            assert_eq!(count(&rt, &format!("bucket={bucket}")), expected);
        }
    }
    #[test]
    fn negative_filter_literals_retain_their_sign_on_one_connection() {
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "CREATE TABLE ledger (bucket INTEGER)",
                "INSERT INTO ledger (bucket) VALUES (-10),(0),(29),(30),(31)",
            ],
        );
        for (predicate, expected) in [
            ("bucket < -2", 1),
            ("bucket < -30", 0),
            ("bucket < -2", 1),
            ("bucket < - 30", 0),
            ("bucket < 30", 3),
            ("bucket < -0", 1),
        ] {
            assert_eq!(count(&rt, predicate), expected);
        }
    }
    fn disk_resident(directory: &tempfile::TempDir) -> RedDBRuntime {
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("ledger.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
    }
    #[test]
    fn covering_equality_counts_follow_changes_and_reopen() {
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
        };
        let dir = tempfile::tempdir().unwrap();
        let rt = disk_resident(&dir);
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE ledger (id INT PRIMARY KEY, state TEXT, bucket INT)",
                "CREATE INDEX ledger_state ON ledger (state)",
                "CREATE INDEX ledger_bucket ON ledger (bucket)",
                "INSERT INTO ledger (id,state,bucket) VALUES (1,'a',3),(2,'a',3),(3,'aa',4),(4,NULL,NULL),(5,'b',4)",
            ],
        );
        let check = |rt: &RedDBRuntime, filter: &str, expected: i64| {
            reset_test_covering_btree_agg_trace();
            assert_eq!(count(rt, filter), expected);
            assert_eq!(test_covering_btree_agg_trace(), (1, expected as u64, None));
        };
        rt.checkpoint().unwrap();
        for (f, e) in [
            ("state='a'", 2),
            ("state='aa'", 1),
            ("bucket=3", 2),
            ("bucket=8", 0),
        ] {
            check(&rt, f, e);
        }
        exec_all(
            &rt,
            &[
                "UPDATE ledger SET state='b', bucket=4 WHERE id=1",
                "UPDATE ledger SET state='a', bucket=3 WHERE id=3",
                "DELETE FROM ledger WHERE id=2",
                "INSERT INTO ledger (id,state,bucket) VALUES (6,'a',4)",
            ],
        );
        reset_test_covering_btree_agg_trace();
        assert_eq!(
            (
                count(&rt, "state='a'"),
                count(&rt, "state='aa'"),
                count(&rt, "bucket=3"),
                count(&rt, "bucket=4")
            ),
            (2, 0, 1, 3)
        );
        assert_eq!(test_covering_btree_agg_trace().0, 0);
        rt.checkpoint().unwrap();
        drop(rt);
        let rt = disk_resident(&dir);
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        for (f, e) in [("state='a'", 2), ("bucket=3", 1), ("bucket=4", 3)] {
            check(&rt, f, e);
        }
        reset_test_covering_btree_agg_trace();
        assert_eq!(
            (
                count(&rt, "state='a' AND bucket=3"),
                count(&rt, "state IS NULL")
            ),
            (1, 1)
        );
        exec_all(
            &rt,
            &[
                "BEGIN",
                "INSERT INTO ledger (id,state,bucket) VALUES (7,'a',3)",
            ],
        );
        assert_eq!(count(&rt, "state='a'"), 3);
        rt.exec("ROLLBACK");
        assert_eq!(test_covering_btree_agg_trace().0, 0);
        assert_eq!(count(&rt, "state='a'"), 2);
    }
    #[test]
    fn covering_equality_count_obeys_an_older_autocommit_snapshot_across_checkpoint() {
        use crate::runtime::impl_core::CurrentSnapshotGuard;
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
        };
        let dir = tempfile::tempdir().unwrap();
        let rt = disk_resident(&dir);
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE ledger (bucket INT)",
                "CREATE INDEX ledger_bucket ON ledger (bucket)",
                "INSERT INTO ledger (bucket) VALUES (3),(4)",
            ],
        );
        rt.checkpoint().unwrap();
        let (mut snapshot, _retained) = rt.native_read_snapshot().unwrap();
        snapshot.requires_index_fallback = false;
        let sql = "SELECT COUNT(*) AS n FROM ledger WHERE bucket=3";
        let reddb_rql::ast::QueryExpr::Table(query) = reddb_rql::parser::parse(sql).unwrap().query
        else {
            panic!();
        };
        let read_older = || {
            reset_test_covering_btree_agg_trace();
            let _guard = CurrentSnapshotGuard::install(snapshot.clone());
            let result =
                super::execute_aggregate_query(&rt.db(), &query, Some(rt.index_store_ref()), None)
                    .unwrap();
            assert_eq!(result.records[0].get("n"), Some(&Value::Integer(1)));
            assert_eq!(test_covering_btree_agg_trace().0, 0);
        };
        rt.exec("INSERT INTO ledger (bucket) VALUES (3)");
        read_older();
        rt.checkpoint().unwrap();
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
        let dir = tempfile::tempdir().unwrap();
        let rt = disk_resident(&dir);
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE ledger (bucket INT)",
                "CREATE INDEX ledger_bucket ON ledger (bucket)",
                "INSERT INTO ledger (bucket) VALUES (3),(3),(3)",
            ],
        );
        let store = rt.db().store();
        let id = store.get_collection("ledger").unwrap().query_all(|_| true)[0].id;
        rt.checkpoint().unwrap();
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "bucket=3"), 3);
        assert_eq!(test_covering_btree_agg_trace().0, 1);
        assert!(store.delete("ledger", id).unwrap());
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "bucket=3"), 2);
        assert_eq!(test_covering_btree_agg_trace().0, 0);
        rt.checkpoint().unwrap();
        assert_eq!(count(&rt, "bucket=3"), 2);
    }
    #[test]
    fn covering_equality_count_keeps_sparse_reads_cheap_until_a_broad_read() {
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
        };
        let dir = tempfile::tempdir().unwrap();
        let rt = disk_resident(&dir);
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE ledger (city INT, state TEXT)",
                "CREATE INDEX ledger_city ON ledger (city)",
                "CREATE INDEX ledger_state ON ledger (state)",
            ],
        );
        let values = (0..256)
            .map(|i| format!("({i},'open')"))
            .collect::<Vec<_>>()
            .join(",");
        rt.exec(&format!("INSERT INTO ledger (city,state) VALUES {values}"));
        rt.checkpoint().unwrap();
        reset_test_covering_btree_agg_trace();
        let before = indexed_aggregates();
        assert_eq!((count(&rt, "city=2"), count(&rt, "city=300")), (1, 0));
        assert_eq!(indexed_aggregates() - before, 2);
        assert_eq!(test_covering_btree_agg_trace().0, 0);
        assert_eq!(count(&rt, "state='open'"), 256);
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "city=3"), 1);
        assert_eq!(test_covering_btree_agg_trace(), (1, 1, None));
        rt.exec("INSERT INTO ledger (city,state) VALUES (3,'closed')");
        rt.checkpoint().unwrap();
        reset_test_covering_btree_agg_trace();
        let before = indexed_aggregates();
        assert_eq!(count(&rt, "city=3"), 2);
        assert_eq!(indexed_aggregates() - before, 1);
        assert_eq!(test_covering_btree_agg_trace().0, 0);
    }
    #[test]
    fn covering_equality_count_respects_custom_json_after_switching_to_strict() {
        let dir = tempfile::tempdir().unwrap();
        let rt = disk_resident(&dir);
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE ledger (title TEXT) FLEXIBLE",
                "CREATE INDEX ledger_title ON ledger (title)",
                r#"INSERT INTO ledger (title,body) VALUES ('outside',{"title":"inside"})"#,
            ],
        );
        rt.exec(&format!(
            "INSERT INTO ledger (title) VALUES {}",
            vec!["('other')"; 128].join(",")
        ));
        rt.checkpoint().unwrap();
        assert_eq!(
            (count(&rt, "title='outside'"), count(&rt, "title='inside'")),
            (1, 0)
        );
        rt.exec("ALTER TABLE ledger SET STRICT = true");
        rt.checkpoint().unwrap();
        drop(rt);
        let rt = disk_resident(&dir);
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        assert_eq!(
            (count(&rt, "title='outside'"), count(&rt, "title='inside'")),
            (1, 0)
        );
    }
    #[test]
    fn covering_equality_count_uses_the_checked_index_for_sparse_matches() {
        use crate::storage::unified::store::secondary_index::checkpoint_secondary_indices_without_entity;
        let dir = tempfile::tempdir().unwrap();
        let rt = disk_resident(&dir);
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE ledger (bucket INT)",
                "CREATE INDEX a_partial ON ledger (bucket)",
                "CREATE INDEX b_complete ON ledger (bucket)",
                "INSERT INTO ledger (bucket) VALUES (9)",
            ],
        );
        let store = rt.db().store();
        let missing = store.get_collection("ledger").unwrap().query_all(|_| true)[0]
            .id
            .raw();
        rt.exec(&format!(
            "INSERT INTO ledger (bucket) VALUES {}",
            vec!["(3)"; 128].join(",")
        ));
        rt.checkpoint().unwrap();
        store.rebuild_secondary_indices_on_next_checkpoint("ledger", &["a_partial"]);
        {
            let _skip = checkpoint_secondary_indices_without_entity("ledger", missing);
            rt.checkpoint().unwrap();
        }
        assert_eq!((count(&rt, "bucket=9"), count(&rt, "bucket=10")), (1, 0));
    }
    #[test]
    fn covering_equality_count_checks_table_columns_instead_of_json_fields() {
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
        };
        let dir = tempfile::tempdir().unwrap();
        let rt = disk_resident(&dir);
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE ledger (body JSON, title TEXT)",
                "CREATE INDEX ledger_title ON ledger (title)",
                r#"INSERT INTO ledger (body,title) VALUES ({"title":"inside"},'outside')"#,
            ],
        );
        rt.checkpoint().unwrap();
        reset_test_covering_btree_agg_trace();
        assert_eq!(
            (count(&rt, "title='inside'"), count(&rt, "title='outside'")),
            (0, 1)
        );
        assert_eq!(test_covering_btree_agg_trace().0, 0);
    }
    #[test]
    fn covering_equality_count_falls_back_for_incomplete_postings() {
        use crate::runtime::paged_btree_index::{
            reset_test_covering_btree_agg_trace, test_covering_btree_agg_trace,
            CoveringBtreeSkipReason,
        };
        use crate::storage::unified::store::secondary_index::checkpoint_secondary_indices_without_entity;
        let dir = tempfile::tempdir().unwrap();
        let rt = disk_resident(&dir);
        exec_all(
            &rt,
            &[
                "CREATE TABLE ledger (bucket INT)",
                "CREATE INDEX ledger_bucket ON ledger (bucket)",
                "INSERT INTO ledger (bucket) VALUES (3),(3),(3)",
            ],
        );
        let store = rt.db().store();
        let missing = store.get_collection("ledger").unwrap().query_all(|_| true)[0]
            .id
            .raw();
        rt.checkpoint().unwrap();
        store.rebuild_secondary_indices_on_next_checkpoint("ledger", &["ledger_bucket"]);
        {
            let _skip = checkpoint_secondary_indices_without_entity("ledger", missing);
            rt.checkpoint().unwrap();
        }
        reset_test_covering_btree_agg_trace();
        assert_eq!(count(&rt, "bucket=3"), 3);
        assert_eq!(
            test_covering_btree_agg_trace(),
            (0, 0, Some(CoveringBtreeSkipReason::IncompleteCoverage))
        );
    }
    #[test]
    fn the_organizations_of_a_period_are_listed_from_the_groups_of_an_index() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = disk_resident(&dir);
        exec_all(
            &runtime,
            &[
                "CREATE TABLE ledger (id TEXT PRIMARY KEY, environment TEXT, organization_id TEXT, occurred_at TEXT, amount INTEGER)",
                "CREATE INDEX ledger_period ON ledger (environment, organization_id, occurred_at)",
            ],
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
            let values = batch
                .iter()
                .map(|(id, env, org, at, amt)| format!("('{id}','{env}','{org}','{at}',{amt})"))
                .collect::<Vec<_>>()
                .join(",");
            runtime.exec(&format!(
                "INSERT INTO ledger (id, environment, organization_id, occurred_at, amount) VALUES {values}"
            ));
        };
        for batch in rows.chunks(250) {
            insert(batch);
        }
        runtime.checkpoint().unwrap();
        let late = (
            "late-1".into(),
            "stg".into(),
            "org-500".into(),
            "2026-11-20T00:00:00.000Z".into(),
            1,
        );
        insert(std::slice::from_ref(&late));
        rows.push(late);
        runtime.exec(
            "DELETE FROM ledger WHERE organization_id = 'org-010' AND occurred_at >= '2026-11-01'",
        );
        rows.retain(|r| !(r.2 == "org-010" && r.3.as_str() >= "2026-11-01"));
        runtime.exec("UPDATE ledger SET organization_id = 'org-600' WHERE id = 'org-020-n0'");
        for row in &mut rows {
            if row.0 == "org-020-n0" {
                row.2 = "org-600".into();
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
            runtime
                .rows(sql)
                .iter()
                .map(|r| text(r, "organization_id", "organization_id").unwrap())
                .collect::<Vec<_>>()
        };
        let period = "environment = 'stg' AND occurred_at >= '2026-11-01T00:00:00.000Z' AND occurred_at < '2026-12-01T00:00:00.000Z'";
        let mut cursor = String::new();
        let mut listed_all = Vec::new();
        loop {
            let sql = format!("SELECT organization_id FROM ledger WHERE {period} AND organization_id > '{cursor}' GROUP BY organization_id ORDER BY organization_id LIMIT 25");
            let before = indexed_aggregates();
            let page = listed(&sql);
            assert_eq!(page, expected(&cursor, None, 25, 0));
            assert_eq!(indexed_aggregates(), before + 1);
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
        assert_eq!(
            listed(&format!("SELECT organization_id FROM ledger WHERE {period} AND organization_id > '' GROUP BY organization_id ORDER BY organization_id LIMIT 10 OFFSET 30")),
            expected("", None, 10, 30)
        );
        assert_eq!(indexed_aggregates(), before + 1);
        let mut every = listed(&format!("SELECT organization_id FROM ledger WHERE {period} AND organization_id > 'org-100' GROUP BY organization_id"));
        every.sort();
        assert_eq!(every, expected("org-100", None, usize::MAX, 0));
        assert_eq!(indexed_aggregates(), before + 2);
        assert_eq!(
            listed(&format!("SELECT organization_id FROM ledger WHERE {period} AND amount = 2 AND organization_id > '' GROUP BY organization_id ORDER BY organization_id LIMIT 25")),
            expected("", Some(2), 25, 0)
        );
        let mut last_five = expected("", None, usize::MAX, 0);
        last_five.reverse();
        last_five.truncate(5);
        assert_eq!(
            listed(&format!("SELECT organization_id FROM ledger WHERE {period} AND organization_id > '' GROUP BY organization_id ORDER BY organization_id DESC LIMIT 5")),
            last_five
        );
    }
    #[test]
    fn an_aggregate_over_a_small_part_of_a_table_reads_the_rows_its_index_names() {
        let dir = tempfile::tempdir().unwrap();
        let rt = disk_resident(&dir);
        let rows = ledger();
        load(&rt, &rows);
        rt.checkpoint().unwrap();
        let b = indexed_aggregates();
        assert_eq!(
            (count(&rt, "id = 'b-17-042'"), count(&rt, "id = 'absent'")),
            (1, 0)
        );
        assert_eq!(indexed_aggregates(), b + 2);
        for (org, from, to) in [
            ("small", "2026-11-05", "2026-11-06"),
            ("big", "2026-11-17", "2026-11-18"),
            ("small", "2026-12-01", "2026-12-02"),
        ] {
            let b = indexed_aggregates();
            check(&rt, &rows, org, from, to);
            assert_eq!(indexed_aggregates(), b + 3);
        }
        let b = indexed_aggregates();
        check(&rt, &rows, "big", "2026-11-17", "2026-11-19");
        check(&rt, &rows, "big", "2026-11-01", "2026-12-01");
        assert_eq!(indexed_aggregates(), b);
        let b = indexed_aggregates();
        assert_eq!(
            (count(&rt, "item = 'rare'"), count(&rt, "item = 'unknown'")),
            (10, 0)
        );
        assert_eq!(indexed_aggregates(), b + 2);
        assert_eq!(count(&rt, "item = 'cpu'"), 1600);
    }
    #[test]
    fn an_indexed_aggregate_sees_what_a_walk_of_the_table_sees_as_rows_change() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = disk_resident(&dir);
        let mut rows = ledger();
        load(&runtime, &rows);
        runtime.checkpoint().unwrap();
        let day = |rt: &RedDBRuntime, rows: &[Row]| {
            check(rt, rows, "small", "2026-11-05", "2026-11-06");
            check(rt, rows, "small", "2026-11-06", "2026-11-07");
        };
        day(&runtime, &rows);
        let change = |rt: &RedDBRuntime, rows: &mut Vec<Row>, round: i64| {
            rt.exec(&format!("UPDATE ledger SET amount = amount + {round} WHERE organization_id = 'small' AND occurred_at >= '2026-11-05' AND occurred_at < '2026-11-06'"));
            for row in rows.iter_mut().filter(|r| {
                r.organization == "small"
                    && r.occurred_at.as_str() >= "2026-11-05"
                    && r.occurred_at.as_str() < "2026-11-06"
            }) {
                row.amount += round;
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
                rt.exec(&format!(
                    "UPDATE ledger SET occurred_at = '{at}' WHERE id = '{id}'"
                ));
                rows.iter_mut().find(|r| r.id == id).unwrap().occurred_at = at;
            }
            let deleted = format!("s-05-{:03}", 10 + round);
            rt.exec(&format!("DELETE FROM ledger WHERE id = '{deleted}'"));
            rows.retain(|r| r.id != deleted);
            let added = Row {
                id: format!("n-{round:03}"),
                organization: "small",
                occurred_at: format!("2026-11-05T12:{round:02}:30.000Z"),
                item: "cpu",
                amount: 5,
            };
            rt.exec(&format!("INSERT INTO ledger (id, environment, organization_id, occurred_at, item, amount) VALUES ('{}','stg','small','{}','cpu',5)", added.id, added.occurred_at));
            rows.push(added);
        };
        change(&runtime, &mut rows, 1);
        day(&runtime, &rows);
        runtime.checkpoint().unwrap();
        day(&runtime, &rows);
        change(&runtime, &mut rows, 2);
        day(&runtime, &rows);
        set_current_connection_id(11);
        exec_all(
            &runtime,
            &[
                "BEGIN",
                "UPDATE ledger SET amount = amount + 100 WHERE id = 's-05-005'",
                "INSERT INTO ledger (id, environment, organization_id, occurred_at, item, amount) VALUES ('pending','stg','small','2026-11-05T13:00:00.000Z','ram',9)",
            ],
        );
        set_current_connection_id(12);
        day(&runtime, &rows);
        set_current_connection_id(13);
        runtime.exec("BEGIN");
        day(&runtime, &rows);
        let seen = rows.clone();
        set_current_connection_id(11);
        runtime.exec("COMMIT");
        rows.iter_mut().find(|r| r.id == "s-05-005").unwrap().amount += 100;
        rows.push(Row {
            id: "pending".into(),
            organization: "small",
            occurred_at: "2026-11-05T13:00:00.000Z".into(),
            item: "ram",
            amount: 9,
        });
        set_current_connection_id(13);
        day(&runtime, &seen);
        runtime.exec("COMMIT");
        set_current_connection_id(12);
        day(&runtime, &rows);
        drop(runtime);
        day(&disk_resident(&dir), &rows);
    }
    #[test]
    fn an_indexed_aggregate_agrees_with_the_walk_for_rows_held_in_memory() {
        let rt = RedDBRuntime::mem();
        let rows = ledger();
        load(&rt, &rows);
        check(&rt, &rows, "small", "2026-11-05", "2026-11-06");
        check(&rt, &rows, "big", "2026-11-17", "2026-11-18");
        check(&rt, &rows, "big", "2026-11-01", "2026-12-01");
        assert_eq!(
            (
                count(&rt, "id = 'b-17-042'"),
                count(&rt, "item = 'rare'"),
                count(&rt, "item = 'unknown'")
            ),
            (1, 10, 0)
        );
    }
    #[test]
    fn tier_b_approx_aggregates_compute_distinct_quantiles_and_top_k() {
        let rt = RedDBRuntime::mem();
        rt.exec(
            "CREATE TABLE req_logs (service TEXT, user_id TEXT, country TEXT, latency_ms DOUBLE)",
        );
        for i in 1..=200u64 {
            let service = if i <= 100 { "api" } else { "web" };
            let country = match i % 10 {
                0..=5 => "BR",
                6..=8 => "US",
                _ => "DE",
            };
            rt.exec(&format!("INSERT INTO req_logs (service, user_id, country, latency_ms) VALUES ('{service}', 'u-{}', '{country}', {i}.0)", i % 80));
        }
        let recs = rt.rows("SELECT APPROX_COUNT_DISTINCT(user_id) AS uv, APPROX_PERCENTILE(latency_ms, 0.50) AS p50, APPROX_PERCENTILE(latency_ms, 0.99) AS p99, APPROX_TOP_K(country, 2) AS top_countries FROM req_logs");
        assert_eq!(recs.len(), 1);
        let row = &recs[0];
        assert!((75..=85).contains(&num_i64(row.get("uv").unwrap())));
        assert!((90.0..=110.0).contains(&num_f64(row.get("p50").unwrap())));
        assert!((190.0..=200.0).contains(&num_f64(row.get("p99").unwrap())));
        assert_eq!(
            row.get("top_countries"),
            Some(&Value::Array(vec![Value::text("BR"), Value::text("US")]))
        );
    }
    #[test]
    fn tier_b_mergeable_hll_and_tdigest_rollups_compose_without_rescanning_raw_rows() {
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "CREATE TABLE raw_events (day TEXT, hour INTEGER, user_id TEXT, latency_ms DOUBLE)",
                "CREATE TABLE hourly_rollup (day TEXT, hour INTEGER, users_hll BLOB, latency_td BLOB)",
            ],
        );
        for (hour, range, offset) in [(0, 0..200u64, 1), (1, 100..300u64, 101)] {
            for i in range {
                rt.exec(&format!("INSERT INTO raw_events (day, hour, user_id, latency_ms) VALUES ('2026-12-19', {hour}, 'u-{i}', {}.0)", i + offset));
            }
        }
        exec_all(
            &rt,
            &[
                "INSERT INTO hourly_rollup (day, hour, users_hll, latency_td) SELECT day, hour, HLL_STATE(user_id), TDIGEST_STATE(latency_ms) FROM raw_events GROUP BY day, hour",
                "DROP TABLE raw_events",
            ],
        );
        let per_hour = rt.rows("SELECT hour, HLL_COUNT(users_hll) AS uv, TDIGEST_QUANTILE(latency_td, 0.50) AS p50 FROM hourly_rollup ORDER BY hour ASC");
        assert_eq!(per_hour.len(), 2);
        assert!((185..=215).contains(&num_i64(per_hour[0].get("uv").unwrap())));
        let daily = rt.rows("SELECT day, HLL_COUNT(HLL_MERGE(users_hll)) AS daily_uv, TDIGEST_QUANTILE(TDIGEST_MERGE(latency_td), 0.50) AS daily_p50, TDIGEST_QUANTILE(TDIGEST_MERGE(latency_td), 0.99) AS daily_p99 FROM hourly_rollup GROUP BY day");
        assert_eq!(daily.len(), 1);
        assert!((280..=320).contains(&num_i64(daily[0].get("daily_uv").unwrap())));
        assert!((185.0..=215.0).contains(&num_f64(daily[0].get("daily_p50").unwrap())));
        assert!((385.0..=400.0).contains(&num_f64(daily[0].get("daily_p99").unwrap())));
    }
    #[test]
    fn spill_codec_roundtrips_and_merges_tier_b_sketch_states() {
        use super::{CompiledAggPlan, GroupKeyPart, SlottedAggState};
        use reddb_engine::query::runtime::sketches::{HyperLogLog, SpaceSavingTopK, TDigest};
        let dir = tempfile::tempdir().unwrap();
        let plan = CompiledAggPlan::compile(&[]).unwrap();
        let make = |range: std::ops::RangeInclusive<u64>, td_off: u64, tk_items: &[(&str, u64)]| {
            let (mut hll, mut mhll, mut td, mut mtd, mut tk) = (
                HyperLogLog::new(),
                HyperLogLog::new(),
                TDigest::new(),
                TDigest::new(),
                SpaceSavingTopK::new(),
            );
            for i in range {
                hll.add(format!("u-{i}").as_bytes());
                mhll.add(format!("m-{i}").as_bytes());
                td.add((i + td_off) as f64);
                mtd.add((i + td_off) as f64);
            }
            for &(k, c) in tk_items {
                tk.add(k.into(), c);
            }
            let mut s = SlottedAggState::new(&plan);
            s.approx_hlls = vec![Some(hll), None];
            s.merged_hlls = vec![Some(mhll)];
            s.approx_tdigests = vec![Some(td), None];
            s.merged_tdigests = vec![Some(mtd)];
            s.approx_top_k = vec![Some(tk), None];
            s
        };
        let (batches, merged) = spill_merge(
            dir.path(),
            512 * 1024,
            1,
            vec![GroupKeyPart::Rendered("region-us".into())],
            vec![Value::text("region-us")],
            vec![
                make(1..=200, 0, &[("BR", 40), ("US", 20)]),
                make(101..=300, 100, &[("US", 50), ("DE", 10)]),
            ],
        );
        assert_eq!(batches, 2);
        assert!(
            merged.approx_hlls[1].is_none()
                && merged.approx_tdigests[1].is_none()
                && merged.approx_top_k[1].is_none()
        );
        assert!((280..=320).contains(&merged.approx_hlls[0].as_ref().unwrap().count()));
        assert!((280..=320).contains(&merged.merged_hlls[0].as_ref().unwrap().count()));
        assert!((180.0..=220.0).contains(
            &merged.approx_tdigests[0]
                .as_ref()
                .unwrap()
                .quantile(0.50)
                .unwrap()
        ));
        assert!((365.0..=400.0).contains(
            &merged.merged_tdigests[0]
                .as_ref()
                .unwrap()
                .quantile(0.95)
                .unwrap()
        ));
        assert_eq!(
            merged.approx_top_k[0].as_ref().unwrap().top_k(2),
            vec![("US".to_string(), 70), ("BR".to_string(), 40)]
        );
    }
    #[test]
    fn sql_histogram_state_merge_quantile_mean_count_end_to_end_and_fail_closed() {
        use reddb_engine::query::runtime::histogram::ExplicitBucketHistogram;
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "CREATE TABLE raw_metrics (region TEXT, latency_ms DOUBLE)",
                "CREATE TABLE regional_histograms (region TEXT, hist BLOB)",
                "CREATE TABLE empty_metrics (region TEXT, latency_ms DOUBLE)",
            ],
        );
        for val in [4.0, 9.5, 12.0, 48.0, 120.0] {
            rt.exec(&format!(
                "INSERT INTO raw_metrics (region, latency_ms) VALUES ('us-east', {val})"
            ));
        }
        for i in 1..=37u64 {
            rt.exec(&format!(
                "INSERT INTO raw_metrics (region, latency_ms) VALUES ('eu-west', {})",
                (i as f64) * 15.0
            ));
        }
        for val in [
            1.0, 2.0, 10.0, 50.0, 50.5, 99.0, 100.0, 250.0, 499.0, 500.0, 750.0, 900.0, 1200.0,
        ] {
            rt.exec(&format!(
                "INSERT INTO raw_metrics (region, latency_ms) VALUES ('ap-south', {val})"
            ));
        }
        rt.exec("INSERT INTO raw_metrics (region, latency_ms) VALUES ('us-east', NULL)");
        let combined = rt.rows("SELECT HISTOGRAM_QUANTILE(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500), 0.50) AS p50, HISTOGRAM_QUANTILE(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500), 0.95) AS p95, HISTOGRAM_MEAN(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500)) AS mean_ms, HISTOGRAM_COUNT(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500)) AS cnt FROM raw_metrics");
        assert_eq!(combined.len(), 1);
        exec_all(
            &rt,
            &[
                "INSERT INTO regional_histograms (region, hist) SELECT region, HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500) FROM raw_metrics GROUP BY region",
                "DROP TABLE raw_metrics",
            ],
        );
        let merged = rt.rows("SELECT HISTOGRAM_QUANTILE(HISTOGRAM_MERGE(hist), 0.50) AS p50, HISTOGRAM_QUANTILE(HISTOGRAM_MERGE(hist), 0.95) AS p95, HISTOGRAM_MEAN(HISTOGRAM_MERGE(hist)) AS mean_ms, HISTOGRAM_COUNT(HISTOGRAM_MERGE(hist)) AS cnt FROM regional_histograms");
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].get("cnt"), Some(&Value::Integer(55)));
        for col in ["cnt", "mean_ms", "p50", "p95"] {
            assert_eq!(merged[0].get(col), combined[0].get(col));
        }
        let empty_agg = rt.rows("SELECT HISTOGRAM_STATE(latency_ms, 10, 50) AS state_blob, HISTOGRAM_MEAN(HISTOGRAM_STATE(latency_ms, 10, 50)) AS empty_mean, HISTOGRAM_QUANTILE(HISTOGRAM_STATE(latency_ms, 10, 50), 0.5) AS empty_p50 FROM empty_metrics");
        for col in ["state_blob", "empty_mean", "empty_p50"] {
            assert_eq!(empty_agg[0].get(col), Some(&Value::Null));
        }
        let empty_rhb = ExplicitBucketHistogram::new(vec![10.0, 50.0])
            .unwrap()
            .encode_binary();
        rt.exec("CREATE TABLE empty_rhb_tbl (h BLOB)");
        rt.exec_params(
            "INSERT INTO empty_rhb_tbl (h) VALUES ($1)",
            &[Value::Blob(empty_rhb)],
        );
        let es = rt.rows("SELECT HISTOGRAM_MEAN(h) AS m, HISTOGRAM_QUANTILE(h, 0.5) AS q, HISTOGRAM_COUNT(h) AS c FROM empty_rhb_tbl");
        assert_eq!(
            (es[0].get("m"), es[0].get("q"), es[0].get("c")),
            (
                Some(&Value::Null),
                Some(&Value::Null),
                Some(&Value::Integer(0))
            )
        );
        for bad in [
            "SELECT HISTOGRAM_STATE(latency_ms, 100, 50) FROM empty_metrics",
            "SELECT region, HISTOGRAM_STATE(latency_ms, 10, 10) FROM empty_metrics GROUP BY region",
            "SELECT HISTOGRAM_QUANTILE(hist, -0.1) FROM regional_histograms",
            "SELECT HISTOGRAM_QUANTILE(hist, 1.5) FROM regional_histograms",
        ] {
            assert!(rt.execute_query(bad).is_err());
        }
        let mut mismatched = ExplicitBucketHistogram::new(vec![10.0, 60.0, 100.0, 500.0]).unwrap();
        mismatched.observe(25.0).unwrap();
        rt.exec_params(
            "INSERT INTO regional_histograms (region, hist) VALUES ('bad-region', $1)",
            &[Value::Blob(mismatched.encode_binary())],
        );
        assert!(rt
            .exec_err("SELECT HISTOGRAM_MERGE(hist) FROM regional_histograms")
            .to_string()
            .contains("incompatible histogram bound"));
        rt.exec("CREATE TABLE corrupt_rhb (h BLOB)");
        rt.exec_params(
            "INSERT INTO corrupt_rhb (h) VALUES ($1)",
            &[Value::Blob(b"CORRUPT_RHB1".to_vec())],
        );
        for bad in [
            "SELECT HISTOGRAM_MERGE(h) FROM corrupt_rhb",
            "SELECT HISTOGRAM_QUANTILE(h, 0.5) FROM corrupt_rhb",
            "SELECT HISTOGRAM_MEAN(h) FROM corrupt_rhb",
            "SELECT HISTOGRAM_COUNT(h) FROM corrupt_rhb",
        ] {
            assert!(rt.execute_query(bad).is_err());
        }
    }
    #[test]
    fn spill_codec_roundtrips_and_merges_histogram_states() {
        use super::{CompiledAggPlan, GroupKeyPart, SlottedAggState};
        use reddb_engine::query::runtime::aggregation::HistogramSlotState;
        use reddb_engine::query::runtime::histogram::ExplicitBucketHistogram;
        let dir = tempfile::tempdir().unwrap();
        let plan = CompiledAggPlan::compile(&[]).unwrap();
        let make_hist = |vals: &[f64]| {
            let mut h = ExplicitBucketHistogram::new(vec![10.0, 50.0, 100.0]).unwrap();
            for &v in vals {
                h.observe(v).unwrap();
            }
            h
        };
        let (h1, h2) = (make_hist(&[5.0, 20.0]), make_hist(&[75.0, 150.0]));
        let mut s1 = SlottedAggState::new(&plan);
        s1.count = 2;
        s1.histogram_states = vec![
            HistogramSlotState::Populated(h1.clone()),
            HistogramSlotState::Configured(ExplicitBucketHistogram::new(vec![1.0, 5.0]).unwrap()),
        ];
        s1.merged_histograms = vec![
            HistogramSlotState::Populated(h1),
            HistogramSlotState::Failed("bad payload".into()),
        ];
        let mut s2 = SlottedAggState::new(&plan);
        s2.count = 2;
        s2.histogram_states = vec![
            HistogramSlotState::Populated(h2.clone()),
            HistogramSlotState::Configured(ExplicitBucketHistogram::new(vec![1.0, 5.0]).unwrap()),
        ];
        s2.merged_histograms = vec![HistogramSlotState::Populated(h2), HistogramSlotState::Empty];
        let (_, merged) = spill_merge(
            dir.path(),
            4096,
            64,
            vec![GroupKeyPart::Rendered("region-eu".into())],
            vec![Value::text("region-eu")],
            vec![s1, s2],
        );
        let HistogramSlotState::Populated(ref ms) = merged.histogram_states[0] else {
            panic!()
        };
        assert_eq!((ms.total_count(), ms.mean()), (4, Some(62.5)));
        assert!(matches!(
            merged.histogram_states[1],
            HistogramSlotState::Configured(_)
        ));
        let HistogramSlotState::Populated(ref mm) = merged.merged_histograms[0] else {
            panic!()
        };
        assert_eq!(mm.total_count(), 4);
        assert_eq!(
            merged.merged_histograms[1],
            HistogramSlotState::Failed("bad payload".into())
        );
    }
    #[test]
    fn b35c_backed_groupby_and_cold_mixed_oltp_parity_and_perf() {
        use std::time::Instant;
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(b35c_options(&dir.path().join("b35c.rdb"))).unwrap();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant TEXT, balance BIGINT, payload TEXT)",
                "CREATE INDEX idx_accounts_tenant ON accounts (tenant)",
            ],
        );
        let payload = "x".repeat(200);
        let tenants = 16i64;
        let insert_accounts = |range: std::ops::RangeInclusive<i64>| {
            for batch_start in range.step_by(100) {
                let mut ph = Vec::with_capacity(100);
                let mut params = Vec::with_capacity(400);
                for i in 0..100i64 {
                    let (id, b) = (batch_start + i, i * 4);
                    ph.push(format!("(${}, ${}, ${}, ${})", b + 1, b + 2, b + 3, b + 4));
                    params.extend([
                        Value::Integer(id),
                        Value::text(format!("tenant-{:02}", id % tenants)),
                        Value::BigInt(id * 10),
                        Value::text(payload.clone()),
                    ]);
                }
                rt.exec_params(
                    &format!(
                        "INSERT INTO accounts (id, tenant, balance, payload) VALUES {}",
                        ph.join(", ")
                    ),
                    &params,
                );
            }
        };
        insert_accounts(1..=16_000);
        let q_unord =
            "SELECT tenant, COUNT(*), SUM(balance), AVG(balance) FROM accounts GROUP BY tenant";
        let q_ord =
            "SELECT tenant, COUNT(*), SUM(balance) FROM accounts GROUP BY tenant ORDER BY tenant";
        let extract_groups = |sql: &str| -> Vec<(String, i64, f64)> {
            let mut out: Vec<_> = rt
                .rows(sql)
                .iter()
                .map(|r| {
                    let Some(Value::Text(t)) = r.get("tenant") else {
                        panic!()
                    };
                    (
                        t.to_string(),
                        num_i64(r.get("COUNT(*)").unwrap()),
                        num_f64(r.get("SUM(balance)").unwrap()),
                    )
                })
                .collect();
            out.sort_by(|a, b| a.0.cmp(&b.0));
            out
        };
        let baseline = extract_groups(q_unord);
        assert_eq!(baseline.len(), tenants as usize);
        let t0 = Instant::now();
        for _ in 0..5 {
            assert_eq!(rt.rows(q_unord).len(), tenants as usize);
        }
        let resident_ms = t0.elapsed().as_secs_f64() * 1000.0 / 5.0;
        let t0o = Instant::now();
        for _ in 0..5 {
            assert_eq!(rt.rows(q_ord).len(), tenants as usize);
        }
        let resident_ord_ms = t0o.elapsed().as_secs_f64() * 1000.0 / 5.0;
        rt.checkpoint().unwrap();
        assert!(rt
            .db()
            .store()
            .get_collection("accounts")
            .unwrap()
            .has_backing());
        assert_eq!(extract_groups(q_unord), baseline);
        let t1 = Instant::now();
        let (_, backed0_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            for _ in 0..5 {
                assert_eq!(rt.rows(q_unord).len(), tenants as usize);
            }
        });
        let backed0_ms = t1.elapsed().as_secs_f64() * 1000.0 / 5.0;
        let t1o = Instant::now();
        for _ in 0..5 {
            let recs = rt.rows(q_ord);
            assert_eq!(recs.len(), tenants as usize);
            let names: Vec<_> = recs
                .iter()
                .map(|r| r.get("tenant").unwrap().display_string())
                .collect();
            let mut sorted = names.clone();
            sorted.sort();
            assert_eq!(names, sorted);
        }
        let backed0_ord_ms = t1o.elapsed().as_secs_f64() * 1000.0 / 5.0;
        let update_sql = "UPDATE accounts SET balance = balance + $1 WHERE id = $2";
        rt.exec_params(update_sql, &[Value::Integer(100), Value::Integer(1)]);
        let mut expected_after_1 = baseline.clone();
        expected_after_1[1].2 += 100.0;
        assert_eq!(extract_groups(q_unord), expected_after_1);
        let tu = Instant::now();
        let (_, update_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            for id in 2..=401i64 {
                assert_eq!(
                    rt.exec_params(update_sql, &[Value::Integer(50), Value::Integer(id)])
                        .affected_rows,
                    1
                );
            }
        });
        let cold_update_400_ms = tu.elapsed().as_secs_f64() * 1000.0;
        for id in 1000..1016i64 {
            assert_eq!(
                rt.exec_params("DELETE FROM accounts WHERE id = $1", &[Value::Integer(id)])
                    .affected_rows,
                1
            );
        }
        insert_accounts(20_001..=20_200);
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
        assert_eq!(extract_groups(q_unord), expected_overlay);
        let t2 = Instant::now();
        for _ in 0..5 {
            assert_eq!(rt.rows(q_unord).len(), tenants as usize);
        }
        let backed_overlay_ms = t2.elapsed().as_secs_f64() * 1000.0 / 5.0;
        eprintln!(
            "[B-35c BENCH] rows=16000 resident={resident_ms:.2}ms resident_ord={resident_ord_ms:.2}ms backed0={backed0_ms:.2}ms (file_reads={} cache_hits={}) backed0_ord={backed0_ord_ms:.2}ms backed_overlay={backed_overlay_ms:.2}ms cold_400_updates={cold_update_400_ms:.2}ms cold_400_page_reads={}",
            backed0_metrics.file_page_reads, backed0_metrics.page_cache_hits, update_metrics.logical_page_reads
        );
        assert_eq!(backed0_metrics.file_page_reads, 0);
        assert!(update_metrics.logical_page_reads <= 3_200);
    }
    #[test]
    fn b35c_backed_groupby_edge_cases_mvcc_nulls_types_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let options = b35c_options(&dir.path().join("b35c_edges.rdb"));
        let long_group = "long-toast-group-".repeat(200);
        {
            let rt = RedDBRuntime::with_options(options.clone()).unwrap();
            exec_all(
                &rt,
                &[
                    "SET CONFIG runtime.result_cache.enabled = false",
                    "CREATE TABLE mixed_agg (id INTEGER PRIMARY KEY, grp TEXT, ig INTEGER, flag BOOLEAN, val DOUBLE)",
                ],
            );
            for (id, grp, ig, flag, val) in [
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
            ] {
                rt.exec_params(
                    "INSERT INTO mixed_agg (id, grp, ig, flag, val) VALUES ($1, $2, $3, $4, $5)",
                    &[
                        Value::Integer(id),
                        grp.map(Value::text).unwrap_or(Value::Null),
                        ig.map(Value::Integer).unwrap_or(Value::Null),
                        flag.map(Value::Boolean).unwrap_or(Value::Null),
                        val.map(Value::Float).unwrap_or(Value::Null),
                    ],
                );
            }
            let queries = [
                "SELECT grp, COUNT(*), SUM(val), AVG(val) FROM mixed_agg GROUP BY grp ORDER BY grp ASC NULLS LAST",
                "SELECT grp, COUNT(*), SUM(val) FROM mixed_agg GROUP BY grp ORDER BY grp DESC NULLS FIRST",
                "SELECT ig, COUNT(*), SUM(ig), SUM(val) FROM mixed_agg GROUP BY ig ORDER BY ig ASC NULLS LAST",
                "SELECT flag, COUNT(*), SUM(val) FROM mixed_agg GROUP BY flag ORDER BY flag ASC NULLS LAST",
            ];
            let resident_expected: Vec<_> =
                queries.iter().map(|q| snapshot_rows(&rt, q).1).collect();
            rt.checkpoint().unwrap();
            assert!(rt
                .db()
                .store()
                .get_collection("mixed_agg")
                .unwrap()
                .has_backing());
            for (q, exp) in queries.iter().zip(&resident_expected) {
                assert_eq!(&snapshot_rows(&rt, q).1, exp);
            }
            set_current_connection_id(91);
            exec_all(&rt, &["BEGIN", "INSERT INTO mixed_agg (id, grp, ig, flag, val) VALUES (99, 'alpha', 10, true, 500.0)", "UPDATE mixed_agg SET val = 999.0 WHERE id = 1"]);
            set_current_connection_id(92);
            assert_eq!(snapshot_rows(&rt, queries[0]).1, resident_expected[0]);
            set_current_connection_id(91);
            rt.exec("ROLLBACK");
            set_current_connection_id(92);
            assert_eq!(snapshot_rows(&rt, queries[0]).1, resident_expected[0]);
        }
        {
            let rt = RedDBRuntime::with_options(options).unwrap();
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            let recs = rt.rows("SELECT grp, COUNT(*), SUM(val) FROM mixed_agg GROUP BY grp ORDER BY grp ASC NULLS LAST");
            assert_eq!(recs.len(), 5);
            for (grp, cnt, sum) in [
                ("alpha", 2, Value::Float(1.5)),
                ("all_null_val", 1, Value::Null),
                (long_group.as_str(), 1, Value::Float(7.0)),
            ] {
                let r = recs
                    .iter()
                    .find(|r| r.get("grp") == Some(&Value::text(grp)))
                    .unwrap();
                assert_eq!(
                    (r.get("COUNT(*)"), r.get("SUM(val)")),
                    (Some(&Value::Integer(cnt)), Some(&sum))
                );
            }
        }
    }
    #[test]
    fn b35c_cold_fast_param_update_concurrent_mixed_oltp_and_reopen() {
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };
        std::thread::Builder::new()
            .name("b35c-cold-mixed".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                let dir = tempfile::tempdir().unwrap();
                let options = b35c_options(&dir.path().join("b35c_cold_mixed.rdb"));
                let (rows, writers, updates_per_writer, delta) = (800i64, 4usize, 120i64, 7i64);
                let expected_final_sum: i64 = (1..=rows).map(|id| id * 10).sum::<i64>() + (writers as i64) * updates_per_writer * delta;
                let sum_bal = |rt: &RedDBRuntime, sql: &str| -> i64 {
                    rt.rows(sql).iter().map(|r| num_i64(r.get("SUM(balance)").unwrap())).sum()
                };
                {
                    let rt = Arc::new(RedDBRuntime::with_options(options.clone()).unwrap());
                    exec_all(
                        &rt,
                        &[
                            "SET CONFIG runtime.result_cache.enabled = false",
                            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant TEXT, balance BIGINT, payload TEXT)",
                            "CREATE INDEX idx_accounts_tenant ON accounts (tenant)",
                        ],
                    );
                    batch_insert(&rt, "INSERT INTO accounts (id, tenant, balance, payload) VALUES", rows as usize, 100, |i| {
                        let id = (i + 1) as i64;
                        format!("({id},'t-{}',{},'pad-{id}')", id % 8, id * 10)
                    });
                    rt.checkpoint().unwrap();
                    assert!(rt.db().store().get_collection("accounts").unwrap().has_backing());
                    let done = Arc::new(AtomicBool::new(false));
                    let reader_handles: Vec<_> = (0..4usize)
                        .map(|r| {
                            let (rt_r, done_r) = (Arc::clone(&rt), Arc::clone(&done));
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn(move || {
                                    let mut iter = 0i64;
                                    while !done_r.load(Ordering::Acquire) {
                                        if (iter + r as i64) % 10 == 0 {
                                            let recs = rt_r.rows("SELECT tenant, COUNT(*), SUM(balance) FROM accounts GROUP BY tenant");
                                            assert_eq!(recs.len(), 8);
                                            assert_eq!(recs.iter().map(|rec| num_i64(rec.get("COUNT(*)").unwrap())).sum::<i64>(), rows);
                                        } else {
                                            let pk = ((iter * 37 + r as i64 * 13) % rows) + 1;
                                            assert_eq!(rt_r.exec_params("SELECT id, balance FROM accounts WHERE id = $1", &[Value::Integer(pk)]).result.records.len(), 1);
                                        }
                                        iter += 1;
                                    }
                                })
                                .unwrap()
                        })
                        .collect();
                    let writer_handles: Vec<_> = (0..writers)
                        .map(|w| {
                            let rt_w = Arc::clone(&rt);
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn(move || {
                                    for i in 0..updates_per_writer {
                                        let pk = if i < 80 { (w as i64) * 100 + i + 1 } else { ((i - 80) % 16) + 1 };
                                        assert_eq!(rt_w.exec_params("UPDATE accounts SET balance = balance + $1 WHERE id = $2", &[Value::Integer(delta), Value::Integer(pk)]).affected_rows, 1);
                                    }
                                })
                                .unwrap()
                        })
                        .collect();
                    for h in writer_handles { h.join().unwrap(); }
                    done.store(true, Ordering::Release);
                    for h in reader_handles { h.join().unwrap(); }
                    assert_eq!(sum_bal(&rt, "SELECT tenant, COUNT(*), SUM(balance) FROM accounts GROUP BY tenant"), expected_final_sum);
                    assert_eq!(rt.rows("SELECT id, balance FROM accounts WHERE tenant = 't-3'").len(), (rows / 8) as usize);
                    rt.checkpoint().unwrap();
                }
                {
                    let rt = RedDBRuntime::with_options(options).unwrap();
                    rt.exec("SET CONFIG runtime.result_cache.enabled = false");
                    let sql = "SELECT tenant, COUNT(*), SUM(balance) FROM accounts GROUP BY tenant ORDER BY tenant";
                    assert_eq!(rt.rows(sql).len(), 8);
                    assert_eq!(sum_bal(&rt, sql), expected_final_sum);
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }
}

#[cfg(test)]
mod b90a_exact_sum_tests {
    use super::agg_test_helpers::{exec_all, open_paged_dev};
    use super::*;
    use crate::runtime::query_exec::document_scan::{
        borrowed_doc_scan_override_lock, ScopedBorrowedDocScanOverride,
    };
    use crate::storage::query::executors::agg_spill::{Mergeable, SpillCodec};
    use crate::RedDBRuntime;
    use reddb_engine::query::runtime::aggregation::aggregate_projection_result_with_host;
    #[test]
    fn b90a_document_and_table_exact_sum_2_53_plus_1_and_float_preservation() {
        let _lock = borrowed_doc_scan_override_lock();
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("b90a.rdb");
        let (big_base, expected_pos, expected_neg) = (
            9_007_199_254_740_992i64,
            9_007_199_254_740_993i64,
            -9_007_199_254_740_993i64,
        );
        let verify_queries = |rt: &RedDBRuntime| {
            for borrowed in [true, false] {
                let _guard = ScopedBorrowedDocScanOverride::force(borrowed);
                let by_grp: std::collections::BTreeMap<String, Value> = rt
                    .rows("SELECT grp, SUM(amount) AS total FROM docs GROUP BY grp ORDER BY grp")
                    .iter()
                    .map(|r| {
                        let Some(Value::Text(s)) = r.get("grp") else {
                            panic!()
                        };
                        (
                            s.to_string(),
                            r.get("total").cloned().unwrap_or(Value::Null),
                        )
                    })
                    .collect();
                for (k, v) in [
                    ("big", Value::Integer(expected_pos)),
                    ("neg", Value::Integer(expected_neg)),
                    ("flt", Value::Float(4.0)),
                    ("mix", Value::Float(3.0)),
                    ("nulls", Value::Null),
                ] {
                    assert_eq!(by_grp.get(k), Some(&v));
                }
                assert_eq!(
                    rt.rows("SELECT SUM(amount) AS total FROM docs WHERE grp = 'big'")[0]
                        .get("total"),
                    Some(&Value::Integer(expected_pos))
                );
            }
            let tbl: std::collections::BTreeMap<String, (Value, Value)> = rt
                .rows("SELECT grp, SUM(amount) AS total, SUM(fval) AS ftotal FROM tbl GROUP BY grp ORDER BY grp")
                .iter()
                .map(|r| {
                    let Some(Value::Text(s)) = r.get("grp") else { panic!() };
                    (s.to_string(), (r.get("total").cloned().unwrap_or(Value::Null), r.get("ftotal").cloned().unwrap_or(Value::Null)))
                })
                .collect();
            assert_eq!(
                tbl.get("big"),
                Some(&(Value::Integer(expected_pos), Value::Float(4.0)))
            );
            assert_eq!(
                tbl.get("neg"),
                Some(&(Value::Integer(expected_neg), Value::Float(2.0)))
            );
            assert_eq!(tbl.get("nulls"), Some(&(Value::Null, Value::Null)));
            for (sql, col, want) in [
                (
                    "SELECT grp, SUM(amount) AS total FROM tbl GROUP BY grp ORDER BY grp LIMIT 10",
                    "total",
                    Value::Integer(expected_pos),
                ),
                (
                    "SELECT grp, SUM(fval) AS ftotal FROM tbl GROUP BY grp ORDER BY grp LIMIT 10",
                    "ftotal",
                    Value::Float(4.0),
                ),
            ] {
                let got = rt
                    .rows(sql)
                    .into_iter()
                    .find(|r| r.get("grp") == Some(&Value::text("big")))
                    .and_then(|r| r.get(col).cloned());
                assert_eq!(got, Some(want));
            }
        };
        {
            let rt = open_paged_dev(&db_path);
            exec_all(
                &rt,
                &[
                    "SET CONFIG runtime.result_cache.enabled = false",
                    "CREATE DOCUMENT docs",
                    &format!(r#"INSERT INTO docs DOCUMENT VALUES ({{"grp":"big","amount":{big_base}}}),({{"grp":"big","amount":1}}),({{"grp":"neg","amount":-{big_base}}}),({{"grp":"neg","amount":-1}}),({{"grp":"flt","amount":1.5}}),({{"grp":"flt","amount":2.5}}),({{"grp":"mix","amount":1}}),({{"grp":"mix","amount":1.5}}),({{"grp":"mix","amount":0.5}}),({{"grp":"nulls","amount":null}})"#),
                    "CREATE TABLE tbl (id INT PRIMARY KEY, grp TEXT, amount BIGINT, fval DOUBLE)",
                    "CREATE INDEX idx_tbl_grp_amt ON tbl (grp, amount) USING BTREE",
                    "CREATE INDEX idx_tbl_grp_fval ON tbl (grp, fval) USING BTREE",
                    &format!("INSERT INTO tbl (id, grp, amount, fval) VALUES (1,'big',{big_base},1.5),(2,'big',1,2.5),(3,'neg',-{big_base},0.5),(4,'neg',-1,1.5),(5,'nulls',NULL,NULL)"),
                ],
            );
            verify_queries(&rt);
            rt.checkpoint().unwrap();
            verify_queries(&rt);
        }
        {
            let rt = open_paged_dev(&db_path);
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            verify_queries(&rt);
        }
    }
    #[test]
    fn b90a_spill_codec_round_trip_preserves_exact_int_and_float_sum() {
        let projections = [
            Projection::Function("SUM".into(), vec![Projection::Column("amount".into())]),
            Projection::Function("SUM".into(), vec![Projection::Column("fval".into())]),
            Projection::Function("AVG".into(), vec![Projection::Column("amount".into())]),
        ];
        let plan = CompiledAggPlan::compile(&projections).unwrap();
        let make_group = |ints: &[i64], flts: &[f64]| {
            let mut state = SlottedAggState::new(&plan);
            for (&iv, &fv) in ints.iter().zip(flts) {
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
        let mut buf = Vec::new();
        make_group(&[9_007_199_254_740_992, 1], &[1.5, 2.5])
            .encode(&mut buf)
            .unwrap();
        make_group(&[2], &[0.0]).encode(&mut buf).unwrap();
        let mut cursor = std::io::Cursor::new(buf);
        let mut d1 = AggregateGroup::decode(&mut cursor).unwrap().unwrap();
        let d2 = AggregateGroup::decode(&mut cursor).unwrap().unwrap();
        assert!(AggregateGroup::decode(&mut cursor).unwrap().is_none());
        let eval = |s: &SlottedAggState, i: usize| {
            aggregate_projection_result_with_host(&NativeAggregateHost, &projections[i], s, &plan)
                .map(|(_, v)| v)
        };
        assert_eq!(
            eval(&d1.state, 0),
            Some(Value::Integer(9_007_199_254_740_993))
        );
        assert_eq!(eval(&d1.state, 1), Some(Value::Float(4.0)));
        d1.merge(d2);
        assert_eq!(
            eval(&d1.state, 0),
            Some(Value::Integer(9_007_199_254_740_995))
        );
        assert_eq!(eval(&d1.state, 1), Some(Value::Float(4.0)));
    }
}

#[cfg(test)]
mod b74b_subtree_range_agg_tests {
    use super::agg_test_helpers::{
        batch_insert, bounded_opts, exec_all, open_paged_dev, snapshot_rows,
    };
    use crate::runtime::paged_btree_index::{
        btree_subtree_summary_enabled, subtree_summary_agg_override_lock,
        take_last_subtree_agg_telemetry, ScopedSubtreeSummaryAggOverride,
    };
    use crate::RedDBRuntime;
    use reddb_types::Value;
    fn seed_sales(rt: &RedDBRuntime, table: &str, rows: usize) {
        exec_all(
            rt,
            &[
                &format!("CREATE TABLE {table} (id INT PRIMARY KEY, bucket INT, amount BIGINT)"),
                &format!("CREATE INDEX idx_{table}_bucket_amount ON {table} (bucket, amount) USING BTREE"),
                &format!("CREATE INDEX idx_{table}_id_amount ON {table} (id, amount) USING BTREE"),
            ],
        );
        batch_insert(
            rt,
            &format!("INSERT INTO {table} (id, bucket, amount) VALUES"),
            rows,
            500,
            |i| {
                let bucket = (i % 150) as i64;
                if i % 19 == 0 {
                    format!("({}, {bucket}, NULL)", i + 1)
                } else {
                    format!("({}, {bucket}, {})", i + 1, (i as i64) * 7 + 3)
                }
            },
        );
        rt.checkpoint().unwrap();
    }
    fn snapshot_row_values(rt: &RedDBRuntime, sql: &str) -> (Vec<String>, Vec<Value>) {
        let res = rt.exec(sql);
        assert_eq!(res.result.records.len(), 1);
        let cols = res.result.columns.clone();
        let vals = cols
            .iter()
            .map(|c| res.result.records[0].get(c).cloned().unwrap_or(Value::Null))
            .collect();
        (cols, vals)
    }
    fn rdb_file_fingerprint(db_path: &std::path::Path) -> (usize, [u8; 32]) {
        use sha2::{Digest, Sha256};
        let bytes = std::fs::read(db_path).unwrap();
        (bytes.len(), Sha256::digest(&bytes).into())
    }
    fn check_subtree_all_parity(
        rt: &RedDBRuntime,
        sql: &str,
        need_skips: bool,
    ) -> (Vec<String>, Vec<Vec<Value>>) {
        let expected = {
            let _off = ScopedSubtreeSummaryAggOverride::force(false);
            snapshot_rows(rt, sql)
        };
        let got = {
            let _on = ScopedSubtreeSummaryAggOverride::force(true);
            let _ = take_last_subtree_agg_telemetry();
            let rows = snapshot_rows(rt, sql);
            let telem = take_last_subtree_agg_telemetry().unwrap();
            assert!(telem.used_summary && (!need_skips || telem.leaves_skipped > 0));
            rows
        };
        assert_eq!(got, expected);
        got
    }
    fn check_subtree_row_parity(rt: &RedDBRuntime, sql: &str) -> Vec<Value> {
        let mut res = check_subtree_all_parity(rt, sql, false);
        assert_eq!(res.1.len(), 1);
        res.1.pop().unwrap()
    }
    #[test]
    fn b74b_opt_in_default_off_and_interior_leaf_skip_parity() {
        let _lock = subtree_summary_agg_override_lock();
        if std::env::var_os("REDDB_BTREE_SUBTREE_SUMMARY").is_none() {
            assert!(!btree_subtree_summary_enabled());
        }
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("b74b_parity.rdb");
        let queries = [
            "SELECT COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM sales WHERE bucket BETWEEN 15 AND 135",
            "SELECT COUNT(*) AS c_all, SUM(amount) AS total, MIN(amount) AS lo, MAX(amount) AS hi FROM sales WHERE bucket >= 15 AND bucket <= 135",
            "SELECT COUNT(*) FROM sales WHERE bucket BETWEEN 15 AND 135",
            "SELECT COUNT(*), SUM(amount) FROM sales WHERE bucket = 42",
        ];
        let mut baselines = Vec::with_capacity(queries.len());
        {
            let rt = open_paged_dev(&db_path);
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            seed_sales(&rt, "sales", 3_000);
            let _off = ScopedSubtreeSummaryAggOverride::force(false);
            for sql in queries {
                let _ = take_last_subtree_agg_telemetry();
                baselines.push(snapshot_row_values(&rt, sql));
                assert!(take_last_subtree_agg_telemetry().is_none());
            }
        }
        let disk_before = rdb_file_fingerprint(&db_path);
        {
            let rt = open_paged_dev(&db_path);
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            let _on = ScopedSubtreeSummaryAggOverride::force(true);
            for (idx, sql) in queries.iter().enumerate() {
                let _ = take_last_subtree_agg_telemetry();
                let got = snapshot_row_values(&rt, sql);
                if idx < 3 {
                    let telem = take_last_subtree_agg_telemetry().unwrap();
                    assert!(telem.used_summary && telem.leaves_skipped > 0);
                } else {
                    assert!(take_last_subtree_agg_telemetry().is_none());
                }
                assert_eq!(got, baselines[idx]);
            }
        }
        assert_eq!(disk_before, rdb_file_fingerprint(&db_path));
    }
    #[test]
    fn b74b_mutations_deferred_delete_exact_sum_and_cold_reopen() {
        let _lock = subtree_summary_agg_override_lock();
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("b74b_mut.rdb");
        let sql = "SELECT COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM mut_sales WHERE bucket BETWEEN 15 AND 135";
        {
            let rt = open_paged_dev(&db_path);
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            seed_sales(&rt, "mut_sales", 2_500);
            check_subtree_row_parity(&rt, sql);
            rt.exec(
                "INSERT INTO mut_sales (id, bucket, amount) VALUES (90001, 60, 9007199254740993)",
            );
            let after_big = check_subtree_row_parity(&rt, sql);
            assert!(matches!(after_big[2], Value::Integer(n) if n > 9_007_199_254_740_993));
            exec_all(
                &rt,
                &[
                    "UPDATE mut_sales SET amount = 123456 WHERE id = 200",
                    "UPDATE mut_sales SET bucket = 5 WHERE id = 201",
                ],
            );
            check_subtree_row_parity(&rt, sql);
            rt.exec("DELETE FROM mut_sales WHERE id IN (202, 203, 204, 90001)");
            check_subtree_row_parity(&rt, sql);
            exec_all(
                &rt,
                &[
                    "CREATE TABLE flt_sales (id INT PRIMARY KEY, bucket INT, amount DOUBLE)",
                    "CREATE INDEX idx_flt ON flt_sales (bucket, amount) USING BTREE",
                ],
            );
            batch_insert(
                &rt,
                "INSERT INTO flt_sales (id, bucket, amount) VALUES",
                2_000,
                500,
                |i| {
                    format!(
                        "({}, {}, {})",
                        i + 1,
                        (i / 20) as i64,
                        if i % 2 == 0 { "1.5" } else { "2.5" }
                    )
                },
            );
            rt.checkpoint().unwrap();
            {
                let _on = ScopedSubtreeSummaryAggOverride::force(true);
                let _ = take_last_subtree_agg_telemetry();
                let (_, vals) = snapshot_row_values(
                    &rt,
                    "SELECT SUM(amount) FROM flt_sales WHERE bucket BETWEEN 10 AND 89",
                );
                let telem = take_last_subtree_agg_telemetry().unwrap();
                assert!(telem.used_summary && telem.leaves_skipped > 0);
                assert_eq!(vals[0], Value::Float(3200.0));
            }
            rt.checkpoint().unwrap();
        }
        let disk_before = rdb_file_fingerprint(&db_path);
        {
            let rt = open_paged_dev(&db_path);
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            assert!(!rt.paged_btree_has_subtree_summary("mut_sales", "idx_mut_sales_bucket_amount"));
            check_subtree_row_parity(&rt, sql);
            assert!(rt.paged_btree_has_subtree_summary("mut_sales", "idx_mut_sales_bucket_amount"));
        }
        assert_eq!(disk_before, rdb_file_fingerprint(&db_path));
    }
    #[test]
    fn b74b_fail_closed_gates_active_tx_and_unsupported_predicates() {
        let _lock = subtree_summary_agg_override_lock();
        let dir = tempfile::tempdir().unwrap();
        let rt = open_paged_dev(&dir.path().join("b74b_gates.rdb"));
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        seed_sales(&rt, "gate_sales", 2_000);
        let base_sql =
            "SELECT COUNT(*), SUM(amount) FROM gate_sales WHERE bucket BETWEEN 15 AND 135";
        let _on = ScopedSubtreeSummaryAggOverride::force(true);
        let _ = take_last_subtree_agg_telemetry();
        let pre_tx = snapshot_row_values(&rt, base_sql);
        assert!(take_last_subtree_agg_telemetry().is_some_and(|t| t.used_summary));
        exec_all(
            &rt,
            &[
                "BEGIN",
                "INSERT INTO gate_sales (id, bucket, amount) VALUES (99001, 50, 1000000)",
            ],
        );
        let _ = take_last_subtree_agg_telemetry();
        let in_tx = snapshot_row_values(&rt, base_sql);
        assert!(take_last_subtree_agg_telemetry().is_none());
        assert_ne!(in_tx.1, pre_tx.1);
        rt.exec("ROLLBACK");
        let _ = take_last_subtree_agg_telemetry();
        assert_eq!(snapshot_row_values(&rt, base_sql), pre_tx);
        assert!(take_last_subtree_agg_telemetry().is_some_and(|t| t.used_summary));
        for sql in [
            "SELECT COUNT(*), SUM(amount) FROM gate_sales WHERE bucket > 15 AND bucket < 135",
            "SELECT COUNT(*), SUM(amount) FROM gate_sales WHERE bucket BETWEEN 135 AND 15",
            "SELECT COUNT(*), SUM(amount) FROM gate_sales WHERE bucket BETWEEN 15 AND 135 AND id > 10",
            "SELECT COUNT(*), SUM(amount) FROM gate_sales WHERE bucket BETWEEN 15 AND 135 LIMIT 0",
        ] {
            let _ = take_last_subtree_agg_telemetry();
            let got_on = snapshot_rows(&rt, sql);
            assert!(take_last_subtree_agg_telemetry().is_none());
            let got_off = {
                let _off = ScopedSubtreeSummaryAggOverride::force(false);
                snapshot_rows(&rt, sql)
            };
            assert_eq!(got_on.1, got_off.1);
        }
    }
    #[test]
    fn b100_table_scan_columnar_serial_and_parallel_sum_exact_and_nonzero() {
        let dir = tempfile::tempdir().unwrap();
        let opts = bounded_opts(&dir.path().join("b100_table_scan.rdb"));
        let (mut exp_serial, mut exp_id, mut exp_amt, mut exp_filt_amt, mut exp_filt_cnt) =
            (0i128, 0i128, 0i128, 0i128, 0i64);
        let check_serial = |rt: &RedDBRuntime, exp_s: i128| {
            let (res, st) = super::super::table_scan::observe(|| {
                rt.exec("SELECT COUNT(*) AS c, SUM(amount) AS s FROM b100_serial")
            });
            assert_eq!((st.plan, res.result.records.len()), ("columnar", 1));
            assert_eq!(
                (
                    res.result.records[0].get("c"),
                    res.result.records[0].get("s")
                ),
                (
                    Some(&Value::Integer(4_096)),
                    Some(&Value::Integer(exp_s as i64))
                )
            );
        };
        let check_par = |rt: &RedDBRuntime, eid: i128, eamt: i128| {
            let (res, st) = super::super::table_scan::observe(|| {
                rt.exec("SELECT COUNT(*) AS c, SUM(id) AS sid, SUM(amount) AS s FROM b100_parallel")
            });
            assert_eq!(st.plan, "columnar");
            let r = &res.result.records[0];
            assert_eq!(
                (r.get("c"), r.get("sid"), r.get("s")),
                (
                    Some(&Value::Integer(12_000)),
                    Some(&Value::Integer(eid as i64)),
                    Some(&Value::Integer(eamt as i64))
                )
            );
        };
        {
            let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
            exec_all(
                &rt,
                &[
                    "SET CONFIG runtime.result_cache.enabled = false",
                    "CREATE TABLE b100_serial (id INTEGER PRIMARY KEY, amount BIGINT)",
                ],
            );
            batch_insert(
                &rt,
                "INSERT INTO b100_serial (id, amount) VALUES",
                4_096,
                512,
                |idx| {
                    let i = (idx + 1) as i64;
                    let v = i * 1_000_000 + (i % 97);
                    exp_serial += i128::from(v);
                    format!("({i}, {v})")
                },
            );
            rt.checkpoint().unwrap();
            check_serial(&rt, exp_serial);
            rt.exec("CREATE TABLE b100_parallel (id INTEGER PRIMARY KEY, tenant_id INTEGER, amount BIGINT)");
            batch_insert(
                &rt,
                "INSERT INTO b100_parallel (id, tenant_id, amount) VALUES",
                12_000,
                500,
                |idx| {
                    let id = (idx + 1) as i64;
                    let tenant = (id % 10) + 1;
                    let amount = id * 100 + tenant;
                    exp_id += i128::from(id);
                    exp_amt += i128::from(amount);
                    if (3..=6).contains(&tenant) {
                        exp_filt_amt += i128::from(amount);
                        exp_filt_cnt += 1;
                    }
                    format!("({id}, {tenant}, {amount})")
                },
            );
            rt.checkpoint().unwrap();
            check_par(&rt, exp_id, exp_amt);
            let (res, st) = super::super::table_scan::observe(|| {
                rt.exec("SELECT COUNT(*) AS c, SUM(amount) AS s FROM b100_parallel WHERE tenant_id BETWEEN 3 AND 6")
            });
            assert_eq!(st.plan, "columnar");
            assert_eq!(
                (
                    res.result.records[0].get("c"),
                    res.result.records[0].get("s")
                ),
                (
                    Some(&Value::Integer(exp_filt_cnt)),
                    Some(&Value::Integer(exp_filt_amt as i64))
                )
            );
        }
        {
            let rt = RedDBRuntime::with_options(opts).unwrap();
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            check_serial(&rt, exp_serial);
            check_par(&rt, exp_id, exp_amt);
        }
    }
    #[test]
    fn b100_timeseries_columnar_range_state_sum_nonzero_and_float_parity() {
        let dir = tempfile::tempdir().unwrap();
        let opts = bounded_opts(&dir.path().join("b100_ts_col_range.rdb"));
        let rt = RedDBRuntime::with_options(opts).unwrap();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE HYPERTABLE b100_ts TIME_COLUMN ts CHUNK_INTERVAL '1s'",
            ],
        );
        const CHUNK_NS: u64 = 1_000_000_000;
        const PERIOD_NS: u64 = 1_000_000;
        const BASE_NS: u64 = 1_700_000_000 * CHUNK_NS;
        let points: Vec<_> = (0..2u64)
            .flat_map(|c| {
                (0..100u64).map(move |i| {
                    (
                        BASE_NS + c * CHUNK_NS + (10 + i) * PERIOD_NS,
                        ((i % 4) + 1) as f64 * 0.5,
                    )
                })
            })
            .collect();
        batch_insert(
            &rt,
            "INSERT INTO b100_ts (ts, value) VALUES",
            points.len(),
            50,
            |i| format!("({}, {})", points[i].0, points[i].1),
        );
        assert_eq!(rt.seal_hypertable_chunks("b100_ts").unwrap(), 2);
        assert!(rt.db().hypertables().sql_projection("b100_ts").is_some());
        let expected_sum: f64 = points.iter().map(|&(_, v)| v).sum();
        let recs = rt.rows(&format!(
            "SELECT COUNT(*) AS c, SUM(value) AS s FROM b100_ts WHERE ts >= {} AND ts <= {}",
            points[0].0,
            points.last().unwrap().0
        ));
        assert_eq!(
            (recs.len(), recs[0].get("c")),
            (1, Some(&Value::Integer(200)))
        );
        match recs[0].get("s") {
            Some(Value::Float(got)) => assert!((*got - expected_sum).abs() < 1e-9),
            other => panic!("{expected_sum} {other:?}"),
        }
        let empty = rt.rows(&format!(
            "SELECT COUNT(*) AS c, SUM(value) AS s FROM b100_ts WHERE ts >= {} AND ts <= {}",
            BASE_NS + 500 * PERIOD_NS,
            BASE_NS + 600 * PERIOD_NS
        ));
        assert_eq!(
            (empty[0].get("c"), empty[0].get("s")),
            (Some(&Value::Integer(0)), Some(&Value::Null))
        );
    }
    #[test]
    fn b100_adaptive_moving_window_sum_nonzero_integer_and_float_parity() {
        const BASE: u64 = 1_797_721_200_000_000_000;
        const MIN: u64 = 60_000_000_000;
        const STEP: u64 = 15_000_000_000;
        let rt = RedDBRuntime::mem();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "SET CONFIG runtime.timeseries.adaptive_regions.mode = 'opt_in'",
                "SET CONFIG runtime.timeseries.adaptive_regions.slots = 4",
                "SELECT TS_ADAPTIVE_RESET()",
                "CREATE TABLE b100_mut_int (series INT, ts BIGINT, val BIGINT)",
                "CREATE TIMESERIES b100_ts_flt",
            ],
        );
        let all_int: Vec<_> = (0..360u64)
            .map(|i| (BASE + i * 1_000_000_000, (i as i64) + 1))
            .collect();
        let all_flt: Vec<_> = (0..360u64)
            .map(|i| (BASE + i * 1_000_000_000, ((i % 10) + 1) as f64))
            .collect();
        batch_insert(
            &rt,
            "INSERT INTO b100_mut_int (series, ts, val) VALUES",
            360,
            360,
            |i| format!("(1, {}, {})", all_int[i].0, all_int[i].1),
        );
        batch_insert(
            &rt,
            "INSERT INTO b100_ts_flt (timestamp, metric, value) VALUES",
            360,
            360,
            |i| format!("({}, 's1', {})", all_flt[i].0, all_flt[i].1),
        );
        for step in 0..5u64 {
            let (lo, hi) = (BASE + step * STEP, BASE + step * STEP + 3 * MIN);
            let exp_in = all_int
                .iter()
                .filter(|&&(ts, _)| ts >= lo && ts < hi)
                .count() as i64;
            let exp_is: i64 = all_int
                .iter()
                .filter(|&&(ts, _)| ts >= lo && ts < hi)
                .map(|&(_, v)| v)
                .sum();
            let gi = &rt.rows(&format!("SELECT COUNT(val) AS n, SUM(val) AS total, AVG(val) AS avg_v FROM b100_mut_int WHERE series = 1 AND ts >= {lo} AND ts < {hi}"))[0];
            assert_eq!(
                (gi.get("n"), gi.get("total")),
                (Some(&Value::Integer(exp_in)), Some(&Value::Integer(exp_is)))
            );
            match gi.get("avg_v") {
                Some(Value::Float(got)) => {
                    assert!((*got - exp_is as f64 / exp_in as f64).abs() < 1e-9)
                }
                other => panic!("{other:?}"),
            }
            let exp_fn = all_flt
                .iter()
                .filter(|&&(ts, _)| ts >= lo && ts < hi)
                .count() as i64;
            let exp_fs: f64 = all_flt
                .iter()
                .filter(|&&(ts, _)| ts >= lo && ts < hi)
                .map(|&(_, v)| v)
                .sum();
            let gf = &rt.rows(&format!("SELECT COUNT(value) AS n, SUM(value) AS total FROM b100_ts_flt WHERE metric = 's1' AND timestamp >= {lo} AND timestamp < {hi}"))[0];
            assert_eq!(
                (gf.get("n"), gf.get("total")),
                (Some(&Value::Integer(exp_fn)), Some(&Value::Float(exp_fs)))
            );
        }
        let rows = rt.rows("SELECT TS_ADAPTIVE_STATS() AS j");
        let Some(Value::Text(s)) = rows[0].get("j") else {
            panic!()
        };
        let stats: serde_json::Value = serde_json::from_str(s).unwrap();
        assert_eq!(stats["admissions"].as_u64(), Some(2));
        assert!(stats["hits"].as_u64().unwrap_or(0) >= 6);
    }
    #[test]
    fn b74c_prefix_range_and_grouped_subtree_agg_parity_and_observability() {
        let _lock = subtree_summary_agg_override_lock();
        if std::env::var_os("REDDB_BTREE_SUBTREE_SUMMARY").is_none() {
            assert!(!btree_subtree_summary_enabled());
        }
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("b74c_grouped.rdb");
        {
            let rt = open_paged_dev(&db_path);
            exec_all(
                &rt,
                &[
                    "SET CONFIG runtime.result_cache.enabled = false",
                    "CREATE TABLE grp_sales (id INTEGER, gk INTEGER, v INTEGER)",
                    "CREATE INDEX idx_grp_kv ON grp_sales (gk, v) USING BTREE",
                ],
            );
            let mut id = 1i64;
            for (k_sql, count) in [
                ("10", 2_400),
                ("20", 15),
                ("30", 2_400),
                ("40", 2_200),
                ("NULL", 20),
            ] {
                batch_insert(
                    &rt,
                    "INSERT INTO grp_sales (id, gk, v) VALUES",
                    count,
                    200,
                    |j| {
                        let cur = id;
                        id += 1;
                        let v = if j % 23 == 0 {
                            "NULL".into()
                        } else {
                            ((j * 17) % 1000).to_string()
                        };
                        format!("({cur}, {k_sql}, {v})")
                    },
                );
            }
            rt.checkpoint().unwrap();
        }
        let disk_before = rdb_file_fingerprint(&db_path);
        let queries = [
            ("SELECT COUNT(*), COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v) FROM grp_sales WHERE gk = 10 AND v BETWEEN 50 AND 950", true),
            ("SELECT COUNT(*), SUM(v), MIN(v), MAX(v) FROM grp_sales WHERE v >= 50 AND v <= 950 AND gk = 30", true),
            ("SELECT COUNT(*), SUM(v), MIN(v), MAX(v) FROM grp_sales WHERE gk = 20 AND v BETWEEN 0 AND 1000", false),
            ("SELECT gk, COUNT(*), COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v) FROM grp_sales GROUP BY gk ORDER BY gk ASC", true),
            ("SELECT gk AS grp, COUNT(*), SUM(v), MIN(v), MAX(v) FROM grp_sales WHERE v BETWEEN 100 AND 900 GROUP BY gk ORDER BY grp ASC LIMIT 2 OFFSET 1", true),
            ("SELECT gk, COUNT(*), SUM(v), AVG(v) FROM grp_sales GROUP BY gk ORDER BY gk DESC LIMIT 3 OFFSET 1", true),
            ("SELECT gk, COUNT(*), SUM(v) FROM grp_sales GROUP BY gk ORDER BY gk ASC NULLS FIRST LIMIT 2", true),
        ];
        {
            let rt = open_paged_dev(&db_path);
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            let stats_before_off = rt.paged_btree_subtree_summary_stats();
            let baselines: Vec<_> = {
                let _off = ScopedSubtreeSummaryAggOverride::force(false);
                queries
                    .iter()
                    .map(|&(sql, _)| {
                        let _ = take_last_subtree_agg_telemetry();
                        let rows = snapshot_rows(&rt, sql);
                        assert!(take_last_subtree_agg_telemetry().is_none());
                        rows
                    })
                    .collect()
            };
            assert_eq!(rt.paged_btree_subtree_summary_stats(), stats_before_off);
            assert!(!rt.paged_btree_has_subtree_summary("grp_sales", "idx_grp_kv"));
            let stats_before_on = rt.paged_btree_subtree_summary_stats();
            {
                let _on = ScopedSubtreeSummaryAggOverride::force(true);
                for (idx, &(sql, expect_summary)) in queries.iter().enumerate() {
                    let _ = take_last_subtree_agg_telemetry();
                    assert_eq!(snapshot_rows(&rt, sql), baselines[idx]);
                    let telem = take_last_subtree_agg_telemetry();
                    if expect_summary {
                        let t = telem.unwrap();
                        assert!(t.used_summary && t.leaves_skipped > 0);
                    } else {
                        assert!(telem.is_none());
                    }
                }
            }
            let st = rt.paged_btree_subtree_summary_stats();
            assert!(st.hits - stats_before_on.hits >= 6);
            assert!(st.prefix_range_hits - stats_before_on.prefix_range_hits >= 2);
            assert!(st.grouped_hits - stats_before_on.grouped_hits >= 4);
            assert!(st.interior_leaves_skipped - stats_before_on.interior_leaves_skipped >= 15);
            assert!(st.fallback_small_group - stats_before_on.fallback_small_group >= 1);
            let reasons = st.fallbacks_by_reason();
            assert_eq!((reasons.len(), reasons[0].0), (8, "small_group"));
        }
        assert_eq!(disk_before, rdb_file_fingerprint(&db_path));
    }
    #[test]
    fn b74c_grouped_exact_i128_and_float_parity_live_mutations_and_safety_gates() {
        let _lock = subtree_summary_agg_override_lock();
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("b74c_exact_mut.rdb");
        let big_sql =
            "SELECT gk, COUNT(*), SUM(v), MIN(v), MAX(v) FROM big_int GROUP BY gk ORDER BY gk ASC";
        let flt_sql =
            "SELECT gk, COUNT(*), SUM(v), MIN(v), MAX(v) FROM flt_tbl GROUP BY gk ORDER BY gk ASC";
        {
            let rt = open_paged_dev(&db_path);
            exec_all(
                &rt,
                &[
                    "SET CONFIG runtime.result_cache.enabled = false",
                    "CREATE TABLE big_int (id INTEGER, gk INTEGER, v INTEGER)",
                    "CREATE INDEX idx_big_kv ON big_int (gk, v) USING BTREE",
                    "CREATE TABLE flt_tbl (id INTEGER, gk INTEGER, v FLOAT)",
                    "CREATE INDEX idx_flt_kv ON flt_tbl (gk, v) USING BTREE",
                    "INSERT INTO big_int (id, gk, v) VALUES (1, 1, 9007199254740993)",
                ],
            );
            let mut id = 2i64;
            for gk in [1, 2] {
                batch_insert(
                    &rt,
                    "INSERT INTO big_int (id, gk, v) VALUES",
                    2_200,
                    200,
                    |j| {
                        let cur = id;
                        id += 1;
                        format!("({cur}, {gk}, {})", j + 1)
                    },
                );
            }
            batch_insert(
                &rt,
                "INSERT INTO flt_tbl (id, gk, v) VALUES",
                2_200,
                200,
                |j| format!("({}, 1, {}.5)", j + 1, j / 2 + (j % 2)),
            );
            rt.checkpoint().unwrap();
            let seq_sum: i64 = 2_200 * 2_201 / 2;
            assert_eq!(
                check_subtree_all_parity(&rt, big_sql, true).1[0][2],
                Value::Integer(9_007_199_254_740_993 + seq_sum)
            );
            assert_eq!(
                check_subtree_all_parity(&rt, flt_sql, true).1[0][2],
                Value::Float(1_211_100.0)
            );
            exec_all(
                &rt,
                &[
                    "INSERT INTO big_int (id, gk, v) VALUES (99001, 1, 1)",
                    "DELETE FROM big_int WHERE id = 1",
                    "UPDATE big_int SET v = 9007199254740995 WHERE id = 2",
                    "DELETE FROM flt_tbl WHERE id = 1",
                    "INSERT INTO flt_tbl (id, gk, v) VALUES (99001, 1, 2.5)",
                ],
            );
            assert_eq!(
                check_subtree_all_parity(&rt, big_sql, true).1[0][2],
                Value::Integer(9_007_199_254_740_995 + seq_sum)
            );
            assert_eq!(
                check_subtree_all_parity(&rt, flt_sql, true).1[0][2],
                Value::Float(1_211_102.0)
            );
            let before_tx = rt.paged_btree_subtree_summary_stats();
            exec_all(
                &rt,
                &[
                    "BEGIN",
                    "INSERT INTO big_int (id, gk, v) VALUES (99999, 1, 500)",
                ],
            );
            {
                let _on = ScopedSubtreeSummaryAggOverride::force(true);
                let _ = take_last_subtree_agg_telemetry();
                let in_tx = snapshot_rows(&rt, big_sql);
                assert!(take_last_subtree_agg_telemetry().is_none());
                assert_eq!(
                    in_tx.1[0][2],
                    Value::Integer(9_007_199_254_740_995 + seq_sum + 500)
                );
            }
            assert!(
                rt.paged_btree_subtree_summary_stats()
                    .fallback_active_transaction
                    > before_tx.fallback_active_transaction
            );
            rt.exec("ROLLBACK");
            check_subtree_all_parity(&rt, big_sql, true);
            exec_all(
                &rt,
                &[
                    "CREATE TABLE ttl_grp (id INTEGER, gk INTEGER, v INTEGER) WITH TTL 3600 s",
                    "CREATE INDEX idx_ttl_kv ON ttl_grp (gk, v) USING BTREE",
                    "INSERT INTO ttl_grp (id, gk, v) VALUES (1, 1, 10), (2, 1, 20)",
                ],
            );
            rt.flush().unwrap();
            {
                let _on = ScopedSubtreeSummaryAggOverride::force(true);
                let _ = take_last_subtree_agg_telemetry();
                let res = snapshot_rows(
                    &rt,
                    "SELECT gk, COUNT(*), SUM(v) FROM ttl_grp GROUP BY gk ORDER BY gk ASC",
                );
                assert!(take_last_subtree_agg_telemetry().is_none());
                assert_eq!(res.1[0][2], Value::Integer(30));
            }
            rt.checkpoint().unwrap();
        }
        {
            let rt = open_paged_dev(&db_path);
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            for sql in [big_sql, flt_sql] {
                check_subtree_all_parity(&rt, sql, true);
            }
        }
    }
}

#[cfg(test)]
mod b111_single_seg_group_by_tests {
    use super::agg_test_helpers::{batch_insert, exec_all, open_paged_dev, snapshot_rows};
    use super::{
        parse_disable_single_seg_direct_group_by_flag, reset_single_seg_group_by_route_counters,
        single_seg_direct_group_by_enabled, single_seg_group_by_route_counters,
        ScopedSingleSegDirectGroupByOverride, SINGLE_SEG_DIRECT_GROUP_BY_DISABLE_ENV,
    };
    use crate::RedDBRuntime;
    use reddb_types::Value;
    fn mk_runtime() -> RedDBRuntime {
        let rt = RedDBRuntime::mem();
        rt.hardware_governor().stay_balanced_for_test();
        rt
    }
    fn run_override(
        rt: &RedDBRuntime,
        sql: &str,
        enabled: bool,
    ) -> ((Vec<String>, Vec<Vec<Value>>), (usize, usize)) {
        let _g = ScopedSingleSegDirectGroupByOverride::force(enabled);
        reset_single_seg_group_by_route_counters();
        (snapshot_rows(rt, sql), single_seg_group_by_route_counters())
    }
    #[test]
    fn b111_kill_switch_env_parser_defaults_enabled_and_honors_disable_values() {
        for off in [None, Some(""), Some("0"), Some("false"), Some("off")] {
            assert!(!parse_disable_single_seg_direct_group_by_flag(off));
        }
        for on in ["1", " 1 ", "true", "TRUE", "yes", "On"] {
            assert!(parse_disable_single_seg_direct_group_by_flag(Some(on)));
        }
        if std::env::var_os(SINGLE_SEG_DIRECT_GROUP_BY_DISABLE_ENV).is_none() {
            assert!(single_seg_direct_group_by_enabled());
        }
    }
    #[test]
    fn b111_single_segment_resident_20_1k_10k_groups_routes_direct_with_radix_parity() {
        let rt = mk_runtime();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE m111_res (id INT, g20 INT, g1k INT, g10k TEXT, amt INT, wt FLOAT)",
            ],
        );
        batch_insert(
            &rt,
            "INSERT INTO m111_res (id, g20, g1k, g10k, amt, wt) VALUES",
            70_000,
            1_000,
            |i| {
                format!(
                    "({i}, {}, {}, 'k{:05}', {}, {})",
                    i % 20,
                    i % 1_000,
                    i % 10_000,
                    ((i % 250) as i64) - 50,
                    ((i % 40) as f64) * 0.25
                )
            },
        );
        let manager = rt.db().store().get_collection("m111_res").unwrap();
        assert!(!manager.has_backing() && manager.has_at_most_one_resident_segment());
        let expect_radix = super::resolve_htap_morsel_plan(&rt.db(), manager.count()).workers > 1;
        let canonical = |mut rows: Vec<Vec<Value>>| {
            rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            rows
        };
        for (sql, expected_len, ordered) in [
            ("SELECT g20, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g20", 20, false),
            ("SELECT g20, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g20 ORDER BY g20 ASC", 20, true),
            ("SELECT g1k, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g1k", 1_000, false),
            ("SELECT g1k, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g1k ORDER BY s DESC, g1k ASC LIMIT 10 OFFSET 5", 10, true),
            ("SELECT g10k, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g10k", 10_000, false),
            ("SELECT g10k, COUNT(*) AS cnt, SUM(amt) AS s, AVG(wt) AS a FROM m111_res GROUP BY g10k ORDER BY g10k DESC LIMIT 12 OFFSET 3", 12, true),
        ] {
            let ((dc, dr), (dh, drh)) = run_override(&rt, sql, true);
            assert_eq!((dr.len(), dh, drh), (expected_len, 1, 0));
            let ((rc, rr), (oh, orh)) = run_override(&rt, sql, false);
            assert_eq!(oh, 0);
            if expect_radix {
                assert_eq!(orh, 1);
            }
            assert_eq!(dc, rc);
            if ordered {
                assert_eq!(dr, rr);
            } else {
                assert_eq!(canonical(dr), canonical(rr));
            }
        }
    }
    #[test]
    fn b111_single_segment_direct_edge_cases_nulls_i128_floats_order_and_mvcc() {
        let rt = mk_runtime();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE m111_edge (id INT, gk INT, amt BIGINT, score DOUBLE)",
            ],
        );
        batch_insert(
            &rt,
            "INSERT INTO m111_edge (id, gk, amt, score) VALUES",
            65_600,
            1_000,
            |i| format!("({i}, {}, {}, 1.0)", (i % 16) + 1, ((i % 20) as i64) - 5),
        );
        rt.exec("INSERT INTO m111_edge (id, gk, amt, score) VALUES (70001,NULL,50,2.0),(70002,NULL,NULL,2.0),(70003,NULL,-10,NULL),(70004,0,NULL,NULL),(70005,0,NULL,NULL),(70006,-5,-30,1.5),(70007,-5,-20,2.5),(70008,99,9007199254740993,2.0),(70009,99,2,2.0)");
        let manager = rt.db().store().get_collection("m111_edge").unwrap();
        assert!(!manager.has_backing() && manager.has_at_most_one_resident_segment());
        let queries = [
            "SELECT gk, COUNT(*) AS cnt, SUM(amt) AS s, SUM(score) AS fs FROM m111_edge GROUP BY gk ORDER BY gk ASC NULLS FIRST",
            "SELECT gk, COUNT(*) AS cnt, SUM(amt) AS s, SUM(score) AS fs FROM m111_edge GROUP BY gk ORDER BY gk DESC NULLS FIRST LIMIT 5",
            "SELECT gk, COUNT(*) AS cnt, SUM(amt) AS s, SUM(score) AS fs FROM m111_edge GROUP BY gk ORDER BY s DESC NULLS LAST, gk ASC LIMIT 6 OFFSET 1",
            "SELECT gk, COUNT(*) AS cnt, SUM(amt) AS s, SUM(score) AS fs FROM m111_edge GROUP BY gk ORDER BY s DESC NULLS FIRST, gk ASC LIMIT 4",
        ];
        for sql in queries {
            let (direct, counts) = run_override(&rt, sql, true);
            assert_eq!(counts, (1, 0));
            assert_eq!(direct, run_override(&rt, sql, false).0);
        }
        let full = run_override(&rt, queries[0], true).0;
        fn find_gk(rows: &[Vec<Value>], k: i64) -> &Vec<Value> {
            rows.iter().find(|r| r[0] == Value::Integer(k)).unwrap()
        }
        let r99 = find_gk(&full.1, 99);
        assert_eq!(
            (&r99[1], &r99[2], &r99[3]),
            (
                &Value::Integer(2),
                &Value::Integer(9_007_199_254_740_995),
                &Value::Float(4.0)
            )
        );
        let rneg = find_gk(&full.1, -5);
        assert_eq!(
            (&rneg[2], &rneg[3]),
            (&Value::Integer(-50), &Value::Float(4.0))
        );
        let rzero = find_gk(&full.1, 0);
        assert_eq!((&rzero[2], &rzero[3]), (&Value::Null, &Value::Null));
        exec_all(
            &rt,
            &[
                "BEGIN",
                "INSERT INTO m111_edge (id, gk, amt, score) VALUES (70010, 99, 10, 1.0)",
                "UPDATE m111_edge SET amt = -100 WHERE id = 70006",
                "DELETE FROM m111_edge WHERE id = 70007",
            ],
        );
        let (in_tx, counts) = run_override(&rt, queries[0], true);
        assert_eq!(counts, (1, 0));
        let t99 = find_gk(&in_tx.1, 99);
        assert_eq!(
            (&t99[1], &t99[2]),
            (&Value::Integer(3), &Value::Integer(9_007_199_254_741_005))
        );
        let tneg = find_gk(&in_tx.1, -5);
        assert_eq!(
            (&tneg[1], &tneg[2]),
            (&Value::Integer(1), &Value::Integer(-100))
        );
        assert_eq!(in_tx, run_override(&rt, queries[0], false).0);
        rt.exec("ROLLBACK");
        assert_eq!(run_override(&rt, queries[0], true).0, full);
    }
    #[test]
    fn b111_multi_segment_resident_keeps_parallel_radix_path() {
        let rt = mk_runtime();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE m111_multi (id INT, grp INT, amt INT)",
            ],
        );
        let insert_range = |start: usize, count: usize| {
            batch_insert(
                &rt,
                "INSERT INTO m111_multi (id, grp, amt) VALUES",
                count,
                1_000,
                |j| {
                    let i = start + j;
                    format!("({i}, {}, {})", i % 32, (i % 50) as i64)
                },
            );
        };
        insert_range(0, 35_000);
        let manager = rt.db().store().get_collection("m111_multi").unwrap();
        assert!(manager.has_at_most_one_resident_segment());
        manager.force_seal().unwrap();
        assert!(manager.has_at_most_one_resident_segment());
        insert_range(35_000, 35_000);
        assert!(!manager.has_at_most_one_resident_segment());
        let sql = "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS s FROM m111_multi GROUP BY grp ORDER BY grp ASC";
        let oracle = snapshot_rows(
            &rt,
            &sql.replace("GROUP BY grp", "GROUP BY grp HAVING COUNT(*) > 0"),
        );
        let expect_radix = super::resolve_htap_morsel_plan(&rt.db(), manager.count()).workers > 1;
        for seal in [false, true] {
            if seal {
                manager.force_seal().unwrap();
                assert!(!manager.has_at_most_one_resident_segment());
            }
            let (got, (dh, rh)) = run_override(&rt, sql, true);
            assert_eq!(dh, 0);
            if expect_radix {
                assert_eq!(rh, 1);
            }
            assert_eq!(got, oracle);
        }
    }
    #[test]
    fn b111_backed_table_keeps_paged_path_untouched_before_and_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("b111_backed.rdb");
        let sql = "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS s FROM m111_backed GROUP BY grp ORDER BY grp ASC";
        let expected = {
            let rt = open_paged_dev(&db_path);
            exec_all(
                &rt,
                &[
                    "SET CONFIG runtime.result_cache.enabled = false",
                    "CREATE TABLE m111_backed (id INT, grp INT, amt INT)",
                ],
            );
            batch_insert(
                &rt,
                "INSERT INTO m111_backed (id, grp, amt) VALUES",
                70_000,
                1_000,
                |i| format!("({i}, {}, {})", i % 25, (i % 100) as i64),
            );
            rt.checkpoint().unwrap();
            assert!(rt
                .db()
                .store()
                .get_collection("m111_backed")
                .unwrap()
                .has_backing());
            let oracle = snapshot_rows(
                &rt,
                &sql.replace("GROUP BY grp", "GROUP BY grp HAVING COUNT(*) > 0"),
            );
            for forced in [true, false] {
                let (got, counts) = run_override(&rt, sql, forced);
                assert_eq!(counts, (0, 0));
                assert_eq!(got, oracle);
            }
            oracle
        };
        {
            let rt = open_paged_dev(&db_path);
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            assert!(rt
                .db()
                .store()
                .get_collection("m111_backed")
                .unwrap()
                .has_backing());
            let (got, counts) = run_override(&rt, sql, true);
            assert_eq!(counts, (0, 0));
            assert_eq!(got, expected);
        }
    }
}

#[cfg(test)]
mod publication_lock_tests {
    use super::agg_test_helpers::{batch_insert, exec_all};
    use super::*;
    use crate::RedDBRuntime;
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
                crate::runtime::execution_context::set_current_connection_id(838);
                let (result, stats) = table_scan::observe(|| reader.execute_query(&sql));
                let _ = send.send((result.unwrap(), stats));
            });
        drop(reader.unwrap());
        answer
            .recv_timeout(std::time::Duration::from_secs(30))
            .unwrap()
    }
    #[test]
    fn b838_an_aggregate_does_not_wait_for_the_publication_lock() {
        const SQL: &str = "SELECT COUNT(*) AS c, SUM(v) AS s FROM t";
        const ROWS: &str = "SELECT COUNT(*) AS c FROM t";
        for bounded in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let opts = crate::RedDBOptions::persistent(dir.path().join("b838.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(bounded)
                .with_auto_checkpoint(0);
            let rt = RedDBRuntime::with_options(opts).unwrap();
            exec_all(
                &rt,
                &[
                    "SET CONFIG runtime.result_cache.enabled = false",
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, v BIGINT)",
                ],
            );
            batch_insert(&rt, "INSERT INTO t (id, v) VALUES", 5_000, 500, |i| {
                format!("({i}, 1)")
            });
            rt.checkpoint().unwrap();
            let check = |res: &crate::runtime::RuntimeQueryResult, sum: i64| {
                let row = &res.result.records[0];
                assert_eq!(
                    (row.get("c"), row.get("s")),
                    (Some(&Value::Integer(5_000)), Some(&Value::Integer(sum)))
                );
            };
            let check_rows = || {
                let (held, _) = read_beside_the_publication_lock(&rt, ROWS);
                assert_eq!(
                    held.result.records[0].get("c"),
                    Some(&Value::Integer(5_000))
                );
            };
            let check_reason = |stats: &table_scan::Stats, reason: &str| {
                assert!(!bounded || stats.reason == reason)
            };
            let read = || table_scan::observe(|| rt.exec(SQL));
            let (mut free, mut stats) = read();
            for _ in 0..100 {
                if stats.reason != "publication lock is busy" {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
                (free, stats) = read();
            }
            check(&free, 5_000);
            assert!(!bounded || stats.plan == "columnar");
            let (held, stats) = read_beside_the_publication_lock(&rt, SQL);
            check(&held, 5_000);
            check_reason(&stats, "publication lock is busy");
            check_rows();
            exec_all(&rt, &["BEGIN", "UPDATE t SET v = 2 WHERE id < 1000"]);
            let (held, stats) = read_beside_the_publication_lock(&rt, SQL);
            check(&held, 5_000);
            check_reason(&stats, "missing or stale generation");
            check_rows();
            rt.exec("COMMIT");
            let (held, _) = read_beside_the_publication_lock(&rt, SQL);
            check(&held, 6_000);
            check_rows();
        }
    }
    #[test]
    fn b838_a_hypertable_range_does_not_wait_for_the_publication_lock() {
        const SECOND: u64 = 1_000_000_000;
        const BASE: u64 = 1_700_000_000 * SECOND;
        let dir = tempfile::tempdir().unwrap();
        let opts = crate::RedDBOptions::persistent(dir.path().join("b838_ts.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let rt = RedDBRuntime::with_options(opts).unwrap();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE HYPERTABLE h TIME_COLUMN ts CHUNK_INTERVAL '1s'",
            ],
        );
        batch_insert(&rt, "INSERT INTO h (ts, value) VALUES", 200, 200, |i| {
            format!("({}, 0.5)", BASE + (i as u64) * SECOND / 100)
        });
        assert_eq!(rt.seal_hypertable_chunks("h").unwrap(), 2);
        rt.checkpoint().unwrap();
        assert!(rt
            .db()
            .hypertables()
            .sql_projection("h")
            .is_some_and(|p| p.backing_revision.is_some()));
        let (held, _) = read_beside_the_publication_lock(
            &rt,
            &format!("SELECT COUNT(*) AS c, SUM(value) AS s FROM h WHERE ts >= {BASE}"),
        );
        let row = &held.result.records[0];
        assert_eq!(
            (row.get("c"), row.get("s")),
            (Some(&Value::Integer(200)), Some(&Value::Float(100.0)))
        );
    }

    #[test]
    fn fast_ungrouped_numeric_agg_resident_and_backed_matches_sql_semantics() {
        let dir = tempfile::tempdir().unwrap();
        let opts = crate::RedDBOptions::persistent(dir.path().join("fast_scalar_agg.rdb"))
            .with_auto_checkpoint(0);
        let rt = RedDBRuntime::with_options(opts).unwrap();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE orders (id INT, customer INT, state TEXT, amount INT, bonus FLOAT)",
            ],
        );

        // Empty table returns (0, NULL, NULL) via fast path.
        let before = fast_ungrouped_numeric_agg_hits();
        let empty = rt.exec("SELECT COUNT(*) AS n, SUM(amount) AS s, AVG(amount) AS a FROM orders");
        assert!(fast_ungrouped_numeric_agg_hits() > before);
        assert_eq!(empty.result.records.len(), 1);
        assert_eq!(empty.result.records[0].get("n"), Some(&Value::Integer(0)));
        assert_eq!(empty.result.records[0].get("s"), Some(&Value::Null));
        assert_eq!(empty.result.records[0].get("a"), Some(&Value::Null));

        // OFFSET 1 / LIMIT 0 produce empty result set.
        assert!(rt
            .exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders OFFSET 1")
            .result
            .records
            .is_empty());
        assert!(rt
            .exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders LIMIT 0")
            .result
            .records
            .is_empty());

        // Populate multiple resident segments with NULLs, negatives, and floats.
        batch_insert(
            &rt,
            "INSERT INTO orders (id, customer, state, amount, bonus) VALUES",
            5_000,
            250,
            |i| {
                if i % 10 == 0 {
                    format!("({i}, {}, 'open', NULL, 0.5)", i % 50)
                } else {
                    let amt = if i % 7 == 0 { -(i as i64) } else { i as i64 };
                    format!("({i}, {}, 'open', {amt}, 1.5)", i % 50)
                }
            },
        );
        // Add two large values (> 2^53) to verify exact i128 sum precision.
        let big: i64 = (1i64 << 54) + 123;
        rt.exec(&format!(
            "INSERT INTO orders (id, customer, state, amount, bonus) VALUES \
             (10001, 1, 'big', {big}, 0.0), (10002, 2, 'big', {big}, 0.0)"
        ));

        let mut exp_sum: i128 = i128::from(big) * 2;
        let mut exp_non_null: i64 = 2;
        let mut exp_bonus: f64 = 0.0;
        let mut exp_filtered_n: i64 = 0;
        let mut exp_filtered_sum: i128 = 0;
        for i in 0..5_000usize {
            if i % 10 == 0 {
                exp_bonus += 0.5;
            } else {
                let amt = if i % 7 == 0 { -(i as i64) } else { i as i64 };
                exp_sum += i128::from(amt);
                exp_non_null += 1;
                exp_bonus += 1.5;
                if (100..=1_000).contains(&i) {
                    exp_filtered_sum += i128::from(amt);
                }
            }
            if (100..=1_000).contains(&i) {
                exp_filtered_n += 1;
            }
        }

        let check_totals = |rt: &RedDBRuntime, label: &str| {
            let h0 = fast_ungrouped_numeric_agg_hits();
            let res = rt.exec(
                "SELECT COUNT(*) AS n, SUM(amount) AS s, AVG(amount) AS a, SUM(bonus) AS b FROM orders",
            );
            assert!(
                fast_ungrouped_numeric_agg_hits() > h0,
                "{label}: expected fast ungrouped numeric agg hit"
            );
            let row = &res.result.records[0];
            assert_eq!(row.get("n"), Some(&Value::Integer(5_002)), "{label}: count");
            assert_eq!(
                row.get("s"),
                Some(&Value::Integer(exp_sum as i64)),
                "{label}: exact sum"
            );
            let Some(Value::Float(avg)) = row.get("a") else {
                panic!("{label}: expected float avg, got {:?}", row.get("a"));
            };
            assert!(
                (*avg - (exp_sum as f64 / exp_non_null as f64)).abs() < 1e-6,
                "{label}: avg mismatch"
            );
            let Some(Value::Float(bsum)) = row.get("b") else {
                panic!("{label}: expected float bonus sum, got {:?}", row.get("b"));
            };
            assert!((*bsum - exp_bonus).abs() < 1e-6, "{label}: bonus sum");

            let h1 = fast_ungrouped_numeric_agg_hits();
            let filt = rt.exec(
                "SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders WHERE id >= 100 AND id <= 1000",
            );
            assert!(
                fast_ungrouped_numeric_agg_hits() > h1,
                "{label}: expected fast filtered ungrouped agg hit"
            );
            assert_eq!(
                filt.result.records[0].get("n"),
                Some(&Value::Integer(exp_filtered_n)),
                "{label}: filtered count"
            );
            assert_eq!(
                filt.result.records[0].get("s"),
                Some(&Value::Integer(exp_filtered_sum as i64)),
                "{label}: filtered sum"
            );
        };

        // 1) Resident path (including mixed named rows as produced by single-row replication).
        check_totals(&rt, "resident");
        {
            use crate::storage::unified::entity::{EntityData, EntityKind, RowData};
            let named_entity = UnifiedEntity::new(
                EntityId::new(99_999),
                EntityKind::TableRow {
                    table: "orders".into(),
                    row_id: 99_999,
                },
                EntityData::Row(RowData::with_names(
                    vec![
                        Value::Integer(99_999),
                        Value::Integer(1),
                        Value::text("open"),
                        Value::Integer(42),
                        Value::Float(0.0),
                    ],
                    vec![
                        "id".into(),
                        "customer".into(),
                        "state".into(),
                        "amount".into(),
                        "bonus".into(),
                    ],
                )),
            );
            rt.db().store().insert("orders", named_entity).unwrap();
            let hn = fast_ungrouped_numeric_agg_hits();
            let mixed = rt.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders");
            assert!(
                fast_ungrouped_numeric_agg_hits() > hn,
                "mixed positional + named rows must stay on fast path"
            );
            assert_eq!(
                mixed.result.records[0].get("n"),
                Some(&Value::Integer(5_003))
            );
            assert_eq!(
                mixed.result.records[0].get("s"),
                Some(&Value::Integer((exp_sum + 42) as i64))
            );
            assert!(rt
                .db()
                .store()
                .delete("orders", EntityId::new(99_999))
                .unwrap());
        }

        // 2) MVCC: uncommitted insert/delete on another connection stays invisible.
        rt.exec("BEGIN");
        rt.exec("INSERT INTO orders (id, customer, state, amount, bonus) VALUES (20000, 1, 'tmp', 999999, 10.0)");
        rt.exec("DELETE FROM orders WHERE id = 1");
        std::thread::scope(|scope| {
            let reader = rt.clone();
            scope.spawn(move || {
                crate::runtime::mvcc::set_current_connection_id(42);
                check_totals(&reader, "resident-concurrent-uncommitted");
                crate::runtime::mvcc::clear_current_connection_id();
            });
        });
        rt.exec("ROLLBACK");
        check_totals(&rt, "resident-after-rollback");

        // 3) Checkpointed backed + resident overlay path (with active query_budget::Scope
        // as installed by PGWire/HTTP/gRPC server handlers).
        rt.checkpoint().unwrap();
        {
            let slots = std::sync::atomic::AtomicU64::new(0);
            let limits = crate::runtime::resource_limits::ResourceLimits {
                max_query_duration: Some(std::time::Duration::from_secs(30)),
                ..Default::default()
            };
            let _budget = crate::runtime::query_budget::Scope::enter(&limits, &slots).unwrap();
            assert!(crate::runtime::query_budget::active());
            check_totals(&rt, "backed-with-query-budget");
        }

        // 3b) Backed table + resident overlay mutations (update, delete, and fresh inserts > max_backed_id).
        rt.exec("UPDATE orders SET amount = amount + 100 WHERE id = 2");
        rt.exec("DELETE FROM orders WHERE id = 3");
        rt.exec("INSERT INTO orders (id, customer, state, amount, bonus) VALUES (30001, 7, 'new', 500, 2.0), (30002, 8, 'new', 700, 3.0)");
        let expected_after_overlay_sum = exp_sum + 100 - 3 + 500 + 700;
        let expected_after_overlay_cnt = 5_002 - 1 + 2;
        let ho = fast_ungrouped_numeric_agg_hits();
        let over = rt.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders");
        assert!(fast_ungrouped_numeric_agg_hits() > ho);
        assert_eq!(
            over.result.records[0].get("n"),
            Some(&Value::Integer(expected_after_overlay_cnt))
        );
        assert_eq!(
            over.result.records[0].get("s"),
            Some(&Value::Integer(expected_after_overlay_sum as i64))
        );

        // 4) Masked column must bypass fast path and hide values.
        rt.exec("CREATE TABLE masked_orders (id INT, amount INT MASKED WITH DEFAULT)");
        rt.exec("INSERT INTO masked_orders (id, amount) VALUES (1, 100), (2, 200)");
        let auth = Arc::new(crate::auth::AuthStore::new(
            crate::auth::AuthConfig::strict(),
        ));
        auth.bootstrap("admin", "pw").unwrap();
        auth.create_user("reader", "pw", crate::auth::Role::Read)
            .unwrap();
        rt.set_auth_store(auth);
        let hm = fast_ungrouped_numeric_agg_hits();
        crate::runtime::mvcc::set_current_auth_identity(
            "reader".to_string(),
            crate::auth::Role::Read,
        );
        let masked_res = rt.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM masked_orders");
        crate::runtime::mvcc::clear_current_auth_identity();
        assert_eq!(
            fast_ungrouped_numeric_agg_hits(),
            hm,
            "masked table must not use unmasked fast path"
        );
        assert_eq!(
            masked_res.result.records[0].get("s"),
            Some(&Value::Integer(0))
        );
    }

    #[test]
    fn fast_ungrouped_numeric_agg_bails_on_schemaless_rows_and_moderation() {
        use crate::storage::unified::entity::{EntityData, EntityKind, RowData};
        let dir = tempfile::tempdir().unwrap();
        let opts = crate::RedDBOptions::persistent(dir.path().join("fast_scalar_edge.rdb"))
            .with_auto_checkpoint(0);
        let rt = RedDBRuntime::with_options(opts).unwrap();
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.result_cache.enabled = false",
                "CREATE TABLE pos_orders (id INT, amount INT)",
                "INSERT INTO pos_orders (id, amount) VALUES (1, 100)",
            ],
        );

        let insert_schemaless = |row_id: u64, id: i64, amount: i64| {
            let entity = UnifiedEntity::new(
                EntityId::new(row_id),
                EntityKind::TableRow {
                    table: "pos_orders".into(),
                    row_id,
                },
                EntityData::Row(RowData {
                    columns: vec![Value::Integer(id), Value::Integer(amount)],
                    schema: None,
                    named: None,
                }),
            );
            rt.db().store().insert("pos_orders", entity).unwrap();
        };

        // 1) Resident positional row with row.schema == None must bail to generic path.
        insert_schemaless(9001, 2, 250);
        let h0 = fast_ungrouped_numeric_agg_hits();
        let res = rt.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM pos_orders");
        assert_eq!(
            fast_ungrouped_numeric_agg_hits(),
            h0,
            "resident schemaless positional row must bail out of fast path"
        );
        assert_eq!(res.result.records[0].get("n"), Some(&Value::Integer(2)));
        assert_eq!(res.result.records[0].get("s"), Some(&Value::Integer(350)));
        let filt = rt.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM pos_orders WHERE id >= 2");
        assert_eq!(filt.result.records[0].get("n"), Some(&Value::Integer(1)));
        assert_eq!(filt.result.records[0].get("s"), Some(&Value::Integer(250)));

        // 2) Backed table with schemaless positional row in resident overlay must also bail.
        rt.checkpoint().unwrap();
        insert_schemaless(9002, 3, 50);
        let h1 = fast_ungrouped_numeric_agg_hits();
        let res_backed = rt.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM pos_orders");
        assert_eq!(
            fast_ungrouped_numeric_agg_hits(),
            h1,
            "backed overlay schemaless positional row must bail out of fast path"
        );
        assert_eq!(
            res_backed.result.records[0].get("n"),
            Some(&Value::Integer(3))
        );
        assert_eq!(
            res_backed.result.records[0].get("s"),
            Some(&Value::Integer(400))
        );

        // 3) Rows carrying __moderation_status ('pending' / 'rejected') must stay hidden
        // on both resident and backed paths (including named/compact-vocab and positional).
        rt.exec("CREATE TABLE mod_orders (id INT, amount INT)");
        let mod_schema = Arc::new(vec![
            "id".to_string(),
            "amount".to_string(),
            reddb_engine::storage::visibility::MODERATION_STATUS_FIELD.to_string(),
        ]);
        for (row_id, amount, status) in [
            (1u64, 100i64, "approved"),
            (2u64, 999i64, "pending"),
            (3u64, 777i64, "rejected"),
        ] {
            let entity = UnifiedEntity::new(
                EntityId::new(row_id),
                EntityKind::TableRow {
                    table: "mod_orders".into(),
                    row_id,
                },
                EntityData::Row(RowData {
                    columns: vec![
                        Value::Integer(row_id as i64),
                        Value::Integer(amount),
                        Value::text(status),
                    ],
                    schema: Some(Arc::clone(&mod_schema)),
                    named: None,
                }),
            );
            rt.db().store().insert("mod_orders", entity).unwrap();
        }
        for phase in ["resident", "backed"] {
            if phase == "backed" {
                rt.checkpoint().unwrap();
            }
            let mres = rt.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM mod_orders");
            assert_eq!(
                mres.result.records[0].get("n"),
                Some(&Value::Integer(1)),
                "{phase}: hidden moderation rows must not be counted"
            );
            assert_eq!(
                mres.result.records[0].get("s"),
                Some(&Value::Integer(100)),
                "{phase}: hidden moderation rows must not be summed"
            );
        }

        // 4) Collection whose column_schema includes __moderation_status (positional data_tag 0)
        // must bypass fast path completely on both resident and backed paths.
        rt.db()
            .store()
            .get_or_create_collection("mod_pos_orders")
            .set_column_schema_if_empty((*mod_schema).clone());
        rt.exec("CREATE TABLE IF NOT EXISTS mod_pos_orders (id INT, amount INT)");
        for (row_id, amount, status) in [
            (1u64, 100i64, "approved"),
            (2u64, 999i64, "pending"),
            (3u64, 777i64, "rejected"),
        ] {
            let entity = UnifiedEntity::new(
                EntityId::new(row_id),
                EntityKind::TableRow {
                    table: "mod_pos_orders".into(),
                    row_id,
                },
                EntityData::Row(RowData {
                    columns: vec![
                        Value::Integer(row_id as i64),
                        Value::Integer(amount),
                        Value::text(status),
                    ],
                    schema: Some(Arc::clone(&mod_schema)),
                    named: None,
                }),
            );
            rt.db().store().insert("mod_pos_orders", entity).unwrap();
        }
        for phase in ["resident", "backed"] {
            if phase == "backed" {
                rt.checkpoint().unwrap();
            }
            let hm = fast_ungrouped_numeric_agg_hits();
            let mres = rt.exec("SELECT COUNT(*) AS n, SUM(amount) AS s FROM mod_pos_orders");
            assert_eq!(
                fast_ungrouped_numeric_agg_hits(),
                hm,
                "{phase}: positional moderation schema must bypass fast path"
            );
            assert_eq!(
                mres.result.records[0].get("n"),
                Some(&Value::Integer(1)),
                "{phase}: positional hidden moderation rows must not be counted"
            );
            assert_eq!(
                mres.result.records[0].get("s"),
                Some(&Value::Integer(100)),
                "{phase}: positional hidden moderation rows must not be summed"
            );
        }
    }
}
