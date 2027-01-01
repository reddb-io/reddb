use super::*;
use crate::application::SearchContextInput;
use crate::catalog::CollectionModel;
use crate::runtime::impl_core::SnapshotContext;
use crate::runtime::index_store::IndexMethodKind;
use crate::storage::query::planner::stats_provider::CatalogStatsProvider;
use crate::storage::query::planner::CanonicalLogicalNode;
use crate::storage::query::unified::VectorQueryStats;
use crate::storage::unified::context_index::{
    entity_tokens_for_search, tokenize_query, ContextSearchHit,
};
use crate::storage::unified::entity::RowData;
use crate::storage::unified::manager::SegmentManager;
use crate::storage::{Metadata, UnifiedStore};
use reddb_rql::ast::Expr;

fn rewrite_plan_node(
    node: &mut CanonicalLogicalNode,
    filtered: Option<(f64, f64)>,
    rewrite: &mut impl FnMut(&mut CanonicalLogicalNode, Option<(f64, f64)>) -> bool,
) -> bool {
    if rewrite(node, filtered) {
        return true;
    }
    let filtered = (node.operator == "filter")
        .then_some((node.estimated_rows, node.estimated_selectivity))
        .or(filtered);
    node.children
        .iter_mut()
        .any(|child| rewrite_plan_node(child, filtered, rewrite))
}

fn apply_filtered_estimate(node: &mut CanonicalLogicalNode, filtered: Option<(f64, f64)>) {
    if let Some((rows, selectivity)) = filtered {
        node.estimated_rows = node.estimated_rows.min(rows);
        node.estimated_selectivity = node.estimated_selectivity.min(selectivity);
    }
}

fn revert_index_seek_node(node: &mut CanonicalLogicalNode, reason: &str) {
    node.operator = "table_scan".to_string();
    node.details.remove("index");
    node.details.remove("index_hint");
    node.details
        .insert("reason".to_string(), reason.to_string());
}

fn rewrite_scan_node(
    node: &mut CanonicalLogicalNode,
    operator: &str,
    details: &[(&str, &str)],
    clear_hint: bool,
    apply_filter: bool,
) -> bool {
    rewrite_plan_node(node, None, &mut |n, filtered| {
        if n.operator != "table_scan" && n.operator != "index_seek" {
            return false;
        }
        n.operator = operator.to_string();
        if clear_hint {
            n.details.remove("index_hint");
        }
        for &(k, v) in details {
            n.details.insert(k.to_string(), v.to_string());
        }
        if apply_filter {
            apply_filtered_estimate(n, filtered);
        }
        true
    })
}

fn mark_guarded_index_seek_as_table_scan(node: &mut CanonicalLogicalNode, reason: &str) -> bool {
    rewrite_plan_node(node, None, &mut |n, _| {
        if n.operator != "index_seek" {
            return false;
        }
        revert_index_seek_node(n, reason);
        true
    })
}

fn mark_unmatched_registry_index_seek_as_table_scan(
    node: &mut CanonicalLogicalNode,
    registry_index_names: &[String],
) -> bool {
    rewrite_plan_node(node, None, &mut |n, _| {
        if n.operator == "index_seek"
            && n.details
                .get("index_hint")
                .or_else(|| n.details.get("index"))
                .is_some_and(|hint| registry_index_names.iter().any(|name| name == hint))
        {
            revert_index_seek_node(n, "predicate does not match an available runtime index");
            return true;
        }
        false
    })
}

fn wrap_plan_as_hypertable_chunk_prune(
    node: &mut CanonicalLogicalNode,
    table: &str,
    total_chunks: usize,
    kept_chunks: usize,
) {
    let child = std::mem::take(node);
    let details = std::collections::BTreeMap::from([
        ("table".to_string(), table.to_string()),
        ("chunks_total".to_string(), total_chunks.to_string()),
        ("chunks_kept".to_string(), kept_chunks.to_string()),
        (
            "reason".to_string(),
            "hypertable time predicate prunes chunk scan bounds".to_string(),
        ),
    ]);
    *node = CanonicalLogicalNode {
        operator: "hypertable_chunk_prune".into(),
        source: Some(table.to_string()),
        details,
        estimated_rows: child.estimated_rows,
        estimated_selectivity: child.estimated_selectivity,
        estimated_confidence: child.estimated_confidence,
        operator_cost: child.operator_cost,
        children: vec![child],
    };
}

fn explain_literal_f64(expr: &Expr) -> Option<f64> {
    let Expr::Literal { value, .. } = expr else {
        return None;
    };
    match value {
        Value::Float(v) => Some(*v),
        Value::Integer(v) => Some(*v as f64),
        Value::UnsignedInteger(v) => Some(*v as f64),
        _ => None,
    }
}

fn flip_geo_compare_op(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Lt => CompareOp::Gt,
        CompareOp::Le => CompareOp::Ge,
        CompareOp::Gt => CompareOp::Lt,
        CompareOp::Ge => CompareOp::Le,
        other => other,
    }
}

fn filter_field_matches_index_column(
    field: &reddb_rql::ast::FieldRef,
    column: &str,
    table: &TableQuery,
) -> bool {
    super::authz::policy_columns::policy_column_name_from_field_ref(
        field,
        &table.table,
        table.alias.as_deref(),
    )
    .as_deref()
        == Some(column)
}

fn value_supports_hash_lookup(value: &Value) -> bool {
    matches!(
        value,
        Value::Text(_)
            | Value::Uuid(_)
            | Value::Integer(_)
            | Value::BigInt(_)
            | Value::UnsignedInteger(_)
    )
}

fn filter_is_hash_equality(filter: &Filter, column: &str, table: &TableQuery) -> bool {
    matches!(
        filter,
        Filter::Compare { field, op: CompareOp::Eq, value }
            if filter_field_matches_index_column(field, column, table)
                && value_supports_hash_lookup(value)
    )
}

fn filter_has_hash_equality(filter: &Filter, column: &str, table: &TableQuery) -> bool {
    match filter {
        Filter::And(left, right) => {
            filter_has_hash_equality(left, column, table)
                || filter_has_hash_equality(right, column, table)
        }
        other => filter_is_hash_equality(other, column, table),
    }
}

fn filter_has_hash_predicate(filter: &Filter, column: &str, table: &TableQuery) -> bool {
    filter_has_hash_equality(filter, column, table)
        || matches!(
            filter,
            Filter::In { field, values }
                if !values.is_empty()
                    && filter_field_matches_index_column(field, column, table)
                    && values.iter().all(value_supports_hash_lookup)
        )
}

fn sorted_range_family(value: &Value) -> Option<reddb_types::CanonicalKeyFamily> {
    let family = reddb_types::value_to_canonical_key(value)?.family();
    matches!(
        family,
        reddb_types::CanonicalKeyFamily::Integer
            | reddb_types::CanonicalKeyFamily::BigInt
            | reddb_types::CanonicalKeyFamily::UnsignedInteger
            | reddb_types::CanonicalKeyFamily::Text
    )
    .then_some(family)
}

fn filter_is_sorted_range(filter: &Filter, column: &str, table: &TableQuery) -> bool {
    match filter {
        Filter::Compare { field, op, value } => {
            matches!(
                op,
                CompareOp::Lt | CompareOp::Le | CompareOp::Gt | CompareOp::Ge
            ) && filter_field_matches_index_column(field, column, table)
                && sorted_range_family(value).is_some()
        }
        Filter::Between { field, low, high } => {
            filter_field_matches_index_column(field, column, table)
                && sorted_range_family(low).is_some()
                && sorted_range_family(low) == sorted_range_family(high)
        }
        _ => false,
    }
}

fn filter_has_sorted_predicate(filter: &Filter, column: &str, table: &TableQuery) -> bool {
    if filter_is_sorted_range(filter, column, table)
        || filter_is_hash_equality(filter, column, table)
    {
        return true;
    }
    match filter {
        Filter::In { field, values } => {
            filter_field_matches_index_column(field, column, table)
                && values
                    .first()
                    .and_then(sorted_range_family)
                    .is_some_and(|family| {
                        values
                            .iter()
                            .all(|value| sorted_range_family(value) == Some(family))
                    })
        }
        Filter::And(left, right) => {
            filter_has_sorted_predicate(left, column, table)
                || filter_has_sorted_predicate(right, column, table)
        }
        _ => false,
    }
}

fn filter_has_composite_prefix_range(
    filter: &Filter,
    columns: &[String],
    table: &TableQuery,
) -> bool {
    let [prefix, range] = columns else {
        return false;
    };
    let Filter::And(left, right) = filter else {
        return false;
    };
    (filter_is_hash_equality(left, prefix, table) && filter_is_sorted_range(right, range, table))
        || (filter_is_hash_equality(right, prefix, table)
            && filter_is_sorted_range(left, range, table))
}

fn explain_h3_cover_is_enumerable(lat: f64, lon: f64, radius_km: f64, resolution: u8) -> bool {
    #[cfg(feature = "geo-h3")]
    {
        crate::geo::h3::lat_lng_to_cell(lat, lon, resolution) != 0
            && crate::geo::h3::radius_cover_ring(radius_km, resolution).is_some()
    }
    #[cfg(not(feature = "geo-h3"))]
    {
        let _ = (lat, lon, radius_km, resolution);
        false
    }
}

fn scope_collection_set(scope: &Option<Vec<String>>) -> Option<BTreeSet<String>> {
    scope.as_ref().map(|items| {
        items
            .iter()
            .map(|item| item.trim().to_string())
            .filter(|item| !item.is_empty())
            .collect()
    })
}

fn scored_dsl_match(entity: UnifiedEntity, score: f32) -> ScoredMatch {
    ScoredMatch {
        entity,
        score,
        components: MatchComponents {
            text_relevance: Some(score),
            structured_match: Some(score),
            filter_match: true,
            final_score: Some(score),
            ..Default::default()
        },
        path: None,
    }
}

fn finish_dsl_search(
    matches: Vec<ScoredMatch>,
    scanned: usize,
    started: std::time::Instant,
    explanation: String,
    entity_types: Option<Vec<String>>,
    capabilities: Option<Vec<String>>,
    limit: usize,
) -> DslQueryResult {
    let mut result = DslQueryResult {
        matches,
        scanned,
        execution_time_us: started.elapsed().as_micros() as u64,
        explanation,
    };
    normalize_runtime_dsl_result_scores(&mut result);
    runtime_filter_dsl_result(&mut result, entity_types, capabilities);
    result.matches.truncate(limit);
    result
}

fn inline_parsed_ctes(
    parsed: reddb_rql::ast::QueryWithCte,
) -> RedDBResult<(QueryExpr, Vec<String>)> {
    let names = parsed
        .with_clause
        .as_ref()
        .map(|w| w.ctes.iter().map(|c| c.name.clone()).collect())
        .unwrap_or_default();
    let inlined =
        crate::storage::query::executors::inline_ctes(parsed).map_err(RedDBError::query)?;
    Ok((inlined, names))
}

impl RedDBRuntime {
    pub fn explain_query(&self, query: &str) -> RedDBResult<RuntimeQueryExplain> {
        self.explain_query_with_params(query, &[])
    }
    pub fn explain_query_with_params(
        &self,
        query: &str,
        params: &[Value],
    ) -> RedDBResult<RuntimeQueryExplain> {
        let mode = detect_mode(query);
        crate::bail_if!(
            matches!(mode, QueryMode::Unknown),
            RedDBError::query("unable to detect query mode")
        );
        let has_with = super::impl_core::has_with_prefix(query);
        let (expr, cte_names) = if params.is_empty() {
            if has_with {
                inline_parsed_ctes(reddb_rql::parser::parse(query).map_err(RedDBError::query)?)?
            } else {
                (parse_multi(query).map_err(RedDBError::query)?, Vec::new())
            }
        } else {
            let (expr, vectors, cte_names) = if has_with {
                let (parsed, vectors) =
                    reddb_rql::parser::parse_for_binding(query).map_err(RedDBError::query)?;
                let (inlined, names) = inline_parsed_ctes(parsed)?;
                (inlined, vectors, names)
            } else {
                let (expr, vectors) =
                    reddb_rql::modes::parse_multi_for_binding(query).map_err(RedDBError::query)?;
                (expr, vectors, Vec::new())
            };
            let bound =
                crate::storage::query::user_params::bind_with_vectors(&expr, &vectors, params)
                    .map_err(|err| RedDBError::Validation {
                        message: err.to_string(),
                        validation: crate::json!({
                            "code": "INVALID_PARAMS",
                            "surface": "query.params",
                        }),
                    })?;
            (bound, cte_names)
        };
        self.explain_query_expr(query, mode, expr, cte_names)
    }
    pub(super) fn explain_query_expr(
        &self,
        query: &str,
        mode: QueryMode,
        expr: QueryExpr,
        cte_names: Vec<String>,
    ) -> RedDBResult<RuntimeQueryExplain> {
        self.check_plan_privilege(&expr)
            .map_err(|error| crate::err!(Query, "permission denied: {error}"))?;
        let statement = query_expr_name(&expr);
        let snapshot = self.inner.db.snapshot();
        let stats: Arc<dyn crate::query::planner::StatsProvider> =
            Arc::new(CatalogStatsProvider::from_db(&snapshot));
        let plan = QueryPlanner::with_stats_provider(Arc::clone(&stats)).plan(expr.clone());
        let cardinality = CostEstimator::with_stats(stats).estimate_cardinality(&plan.optimized);
        let is_universal =
            matches!(&expr, QueryExpr::Table(t) if is_universal_query_source(&t.table));
        let mut logical_plan = CanonicalPlanner::new(&snapshot).build(&plan.optimized);
        self.apply_runtime_index_explain_hint(&plan.optimized, &mut logical_plan.root);
        let mut explain = RuntimeQueryExplain {
            query: query.to_string(),
            mode,
            statement,
            is_universal,
            plan_cost: plan.cost,
            estimated_rows: cardinality.rows,
            estimated_selectivity: cardinality.selectivity,
            estimated_confidence: cardinality.confidence,
            passes_applied: plan.passes_applied,
            logical_plan,
            cte_materializations: cte_names,
        };
        if super::impl_core_result_cache_scopes::plan_counts_hidden_rows(self, &expr) {
            explain.leave_out_estimates();
        }
        Ok(explain)
    }
    fn apply_table_index_route(
        &self,
        table: &TableQuery,
        node: &mut CanonicalLogicalNode,
        lookup_filter: Option<&Filter>,
        bound_filter: Option<&Filter>,
    ) -> bool {
        if self.table_filter_has_geo_h3_route(table) {
            rewrite_scan_node(
                node,
                "geo_h3_index_seek",
                &[("reason", "geo predicate uses H3 covering-cell candidates")],
                false,
                false,
            );
            true
        } else if let Some(index_name) = self.table_filter_index_name(table, lookup_filter) {
            rewrite_scan_node(
                node,
                "index_seek",
                &[
                    ("index", &index_name),
                    ("reason", "runtime index registry has a usable index"),
                ],
                true,
                true,
            );
            true
        } else if let Some(outcome) = self.table_filter_skip_scan_hint(table, bound_filter) {
            match outcome {
                Ok((index_name, skipped_columns, seek_column)) => {
                    let skipped = skipped_columns.join(", ");
                    rewrite_scan_node(
                        node,
                        "index_skip_scan",
                        &[
                            ("index", &index_name),
                            ("skipped_columns", &skipped),
                            ("seek_column", &seek_column),
                            (
                                "reason",
                                "composite B-tree index skips low-cardinality leading prefix",
                            ),
                        ],
                        true,
                        true,
                    );
                }
                Err(()) => {
                    mark_guarded_index_seek_as_table_scan(
                        node,
                        "composite B-tree leading prefix exceeds skip-scan cardinality guardrail",
                    );
                }
            }
            true
        } else {
            false
        }
    }
    fn apply_runtime_index_explain_hint(&self, expr: &QueryExpr, node: &mut CanonicalLogicalNode) {
        let QueryExpr::Table(table) = expr else {
            return;
        };
        if table.filter.is_none() && table.where_expr.is_none() {
            return;
        }
        let chunk_prune = self.table_filter_has_hypertable_chunk_prune(table);
        let db_snapshot = self.inner.db.snapshot();
        if reddb_rql::sql_lowering::effective_table_filter(table)
            .as_ref()
            .is_some_and(|filter| self.explain_filter_touches_masked(table, filter))
        {
            mark_guarded_index_seek_as_table_scan(
                node,
                "predicate references a masked column and cannot use raw indexes",
            );
        } else {
            use super::query_exec::table::TableIndexExplainPolicy;
            match super::query_exec::table::explain_table_index_policy(
                &db_snapshot,
                table,
                &self.inner.index_store,
            ) {
                TableIndexExplainPolicy::Aggregate => {
                    self.apply_table_index_route(table, node, None, None);
                }
                TableIndexExplainPolicy::Blocked { reason } => {
                    if !is_universal_query_source(&table.table)
                        && self.table_filter_has_geo_h3_route(table)
                    {
                        rewrite_scan_node(
                            node,
                            "geo_h3_index_seek",
                            &[("reason", "geo predicate uses H3 covering-cell candidates")],
                            false,
                            false,
                        );
                    } else {
                        mark_guarded_index_seek_as_table_scan(node, reason);
                    }
                }
                TableIndexExplainPolicy::Allowed {
                    bound_filter,
                    lookup_filter,
                    has_expression_residual,
                    has_cron_window,
                    has_ordered_end,
                    has_direct_rid_lookup,
                } => {
                    let routed = self.apply_table_index_route(
                        table,
                        node,
                        lookup_filter.as_deref(),
                        bound_filter.as_deref(),
                    );
                    if !routed
                        && !has_expression_residual
                        && !has_cron_window
                        && !has_ordered_end
                        && !has_direct_rid_lookup
                    {
                        let names: Vec<String> = self
                            .inner
                            .index_store
                            .list_indices(&table.table)
                            .into_iter()
                            .map(|index| index.name)
                            .collect();
                        mark_unmatched_registry_index_seek_as_table_scan(node, &names);
                    }
                }
            }
        }
        if let Some((total_chunks, kept_chunks)) = chunk_prune {
            wrap_plan_as_hypertable_chunk_prune(node, &table.table, total_chunks, kept_chunks);
        }
    }
    fn explain_filter_touches_masked(&self, table: &TableQuery, filter: &Filter) -> bool {
        if crate::runtime::masking::filter_references_masked_column(
            &table.table,
            table.alias.as_deref(),
            filter,
        ) {
            return true;
        }
        let Some(plan) = self.masking_plan_for_caller(&table.table) else {
            return false;
        };
        let mut columns = std::collections::BTreeSet::new();
        super::authz::policy_columns::collect_filter_columns(
            filter,
            &table.table,
            table.alias.as_deref(),
            &mut columns,
        );
        columns.iter().any(|column| plan.covers(column))
    }
    fn table_filter_has_hypertable_chunk_prune(
        &self,
        table: &TableQuery,
    ) -> Option<(usize, usize)> {
        let spec = self.inner.db.snapshot().hypertables().get(&table.table)?;
        if !spec.chunks_complete {
            return None;
        }
        let chunks = self
            .inner
            .db
            .snapshot()
            .hypertables()
            .show_chunks(&table.table);
        if chunks.is_empty() {
            return None;
        }
        let filter = reddb_rql::sql_lowering::effective_table_filter(table);
        let kept = crate::storage::query::planner::hypertable_pruning::prune_hypertable_chunks(
            &spec,
            &chunks,
            filter.as_ref(),
        );
        (kept.len() < chunks.len()).then_some((chunks.len(), kept.len()))
    }
    fn table_filter_index_name(
        &self,
        table: &TableQuery,
        filter_override: Option<&Filter>,
    ) -> Option<String> {
        let owned = filter_override
            .is_none()
            .then(|| reddb_rql::sql_lowering::effective_table_filter(table))
            .flatten();
        let filter = filter_override.or(owned.as_ref())?;
        let mut indices: Vec<_> = self
            .inner
            .index_store
            .list_indices(&table.table)
            .into_iter()
            .filter(|index| {
                index.predicate_implied_by(Some(filter))
                    && match index.method {
                        IndexMethodKind::Hash => matches!(
                            index.columns.as_slice(),
                            [col] if filter_has_hash_predicate(filter, col, table)
                        ),
                        IndexMethodKind::BTree => match index.columns.as_slice() {
                            [col] => filter_has_sorted_predicate(filter, col, table),
                            cols => filter_has_composite_prefix_range(filter, cols, table),
                        },
                        _ => false,
                    }
            })
            .collect();
        indices.sort_unstable_by(|l, r| {
            r.columns
                .len()
                .cmp(&l.columns.len())
                .then_with(|| l.name.cmp(&r.name))
        });
        indices.into_iter().next().map(|index| index.name)
    }
    fn table_filter_skip_scan_hint(
        &self,
        table: &TableQuery,
        filter_override: Option<&Filter>,
    ) -> Option<Result<(String, Vec<String>, String), ()>> {
        let owned = filter_override
            .is_none()
            .then(|| reddb_rql::sql_lowering::effective_table_filter(table))
            .flatten();
        let filter = filter_override.or(owned.as_ref())?;
        let mut saw_rejected = false;
        if let Some(outcome) = self
            .inner
            .index_store
            .paged_btree_skip_scan_hint(&table.table, filter)
        {
            match outcome {
                Ok(hint) => return Some(Ok(hint)),
                Err(()) => saw_rejected = true,
            }
        }
        let mut candidates: Vec<_> = self
            .inner
            .index_store
            .list_indices(&table.table)
            .into_iter()
            .filter(|i| {
                i.method == IndexMethodKind::BTree
                    && i.columns.len() >= 2
                    && !i.is_partial()
                    && i.predicate_implied_by(Some(filter))
            })
            .filter_map(|index| {
                let plan = super::query_exec::indexed_scan::plan_composite_skip_scan(
                    filter,
                    &index.columns,
                )?;
                if plan.seek_is_eq
                    && self
                        .inner
                        .index_store
                        .find_hash_index_for_column(&table.table, &plan.seek_column)
                        .is_some()
                {
                    return None;
                }
                Some((index.name, plan))
            })
            .collect();
        candidates.sort_by(|(l_name, l), (r_name, r)| {
            let score = |p: &super::query_exec::indexed_scan::CompositeSkipScanPlan| {
                p.fixed_prefix.len()
                    + usize::from(p.skip_range.is_some() || p.skip_in_keys.is_some())
            };
            l.skipped_columns
                .len()
                .cmp(&r.skipped_columns.len())
                .then_with(|| score(r).cmp(&score(l)))
                .then_with(|| (!l.seek_is_eq).cmp(&(!r.seek_is_eq)))
                .then_with(|| l_name.cmp(r_name))
        });
        let has_resident_candidates = !candidates.is_empty();
        for (index_name, plan) in candidates {
            let is_viable = |bounds| {
                self.inner.index_store.sorted.composite_skip_scan_is_viable(
                    &table.table,
                    &plan.columns,
                    &plan.fixed_prefix,
                    bounds,
                    plan.seek_col,
                    plan.seek_family,
                )
            };
            let viable = match &plan.skip_in_keys {
                Some(keys) => keys.iter().all(|k| {
                    is_viable(Some((
                        std::ops::Bound::Included(k),
                        std::ops::Bound::Included(k),
                    )))
                }),
                None => is_viable(
                    plan.skip_range
                        .as_ref()
                        .map(|(lo, hi)| (lo.as_ref(), hi.as_ref())),
                ),
            };
            if viable {
                return Some(Ok((index_name, plan.skipped_columns, plan.seek_column)));
            }
            saw_rejected = true;
        }
        (saw_rejected || has_resident_candidates).then_some(Err(()))
    }
    fn table_filter_has_geo_h3_route(&self, table: &TableQuery) -> bool {
        reddb_rql::sql_lowering::effective_table_filter(table)
            .is_some_and(|filter| self.filter_has_geo_h3_route(table.table.as_str(), &filter))
    }
    fn filter_has_geo_h3_route(&self, table: &str, filter: &Filter) -> bool {
        match filter {
            Filter::CompareExpr { lhs, op, rhs } => {
                self.geo_h3_route_column(lhs, *op, rhs)
                    .or_else(|| self.geo_h3_route_column(rhs, flip_geo_compare_op(*op), lhs))
                    .is_some_and(|col| self.h3_route_resolution(table, col).is_some())
                    || self.geo_within_has_h3_route(table, lhs, *op, rhs)
                    || self.geo_within_has_h3_route(table, rhs, flip_geo_compare_op(*op), lhs)
            }
            Filter::And(l, r) => {
                self.filter_has_geo_h3_route(table, l) || self.filter_has_geo_h3_route(table, r)
            }
            Filter::Or(l, r) => {
                self.filter_has_geo_h3_route(table, l) && self.filter_has_geo_h3_route(table, r)
            }
            _ => false,
        }
    }
    fn h3_route_resolution(&self, table: &str, column: &str) -> Option<u8> {
        match self
            .inner
            .index_store
            .find_index_for_column(table, column)?
            .method
        {
            IndexMethodKind::H3 { resolution } => Some(resolution),
            _ => None,
        }
    }
    fn geo_within_has_h3_route(&self, table: &str, lhs: &Expr, op: CompareOp, rhs: &Expr) -> bool {
        #[cfg(feature = "geo-h3")]
        {
            let Some(predicate) =
                reddb_rql::ast::geo_predicate::geo_within_truth_test(lhs, op, rhs)
            else {
                return false;
            };
            let Some(resolution) = self.h3_route_resolution(table, predicate.column) else {
                return false;
            };
            crate::geo::h3::polygon_to_cover_cells(
                &predicate.vertices,
                resolution,
                crate::geo::h3::MAX_POLYGON_COVER_CELLS,
            )
            .is_some_and(|cells| !cells.is_empty())
        }
        #[cfg(not(feature = "geo-h3"))]
        {
            let _ = (table, lhs, op, rhs);
            false
        }
    }
    fn geo_h3_route_column<'a>(&self, lhs: &'a Expr, op: CompareOp, rhs: &Expr) -> Option<&'a str> {
        if !matches!(op, CompareOp::Lt | CompareOp::Le) {
            return None;
        }
        let radius_km = explain_literal_f64(rhs)?;
        if radius_km.partial_cmp(&0.0) != Some(std::cmp::Ordering::Greater) {
            return None;
        }
        let Expr::FunctionCall { name, args, .. } = lhs else {
            return None;
        };
        if !(name.eq_ignore_ascii_case("GEO_DISTANCE") || name.eq_ignore_ascii_case("HAVERSINE")) {
            return None;
        }
        let [Expr::Column { field, .. }, lat, lon] = args.as_slice() else {
            return None;
        };
        if !explain_h3_cover_is_enumerable(
            explain_literal_f64(lat)?,
            explain_literal_f64(lon)?,
            radius_km,
            9,
        ) {
            return None;
        }
        match field {
            FieldRef::TableColumn { column, .. } => Some(column.as_str()),
            _ => None,
        }
    }
    pub(crate) fn search_collection_visible(&self, collection: &str) -> bool {
        if super::impl_ddl::is_system_schema_name(collection) && !self.may_read_sensitive_config() {
            return false;
        }
        if self
            .check_collection_privilege(reddb_rql::ast::PolicyAction::Select, collection)
            .is_err()
        {
            return false;
        }
        if self.check_whole_rows(collection).is_err() {
            return false;
        }
        let client_request = super::execution_context::current_auth_identity().is_some()
            || super::execution_context::anonymous_request_active();
        !client_request
            || !self
                .db()
                .collection_contract_arc(collection)
                .is_some_and(|contract| {
                    contract
                        .declared_columns
                        .iter()
                        .any(|column| column.masking.is_some())
                })
    }
    pub(crate) fn search_scope(&self, collections: Option<Vec<String>>) -> Option<Vec<String>> {
        let mut scope = runtime_search_collections(&self.inner.db.snapshot(), collections);
        if let Some(names) = scope.as_mut() {
            names.retain(|name| self.search_collection_visible(name.trim()));
        }
        scope
    }
    fn require_search_collection_visible(&self, collection: &str) -> RedDBResult<()> {
        self.check_whole_rows(collection)?;
        if self.search_collection_visible(collection) {
            Ok(())
        } else {
            Err(crate::err!(Query, "permission denied: system collection `{collection}` is not searchable by this caller"))
        }
    }
    pub fn search_similar(
        &self,
        collection: &str,
        vector: &[f32],
        k: usize,
        min_score: f32,
    ) -> RedDBResult<Vec<SimilarResult>> {
        let _view = self.read_view()?;
        self.require_search_collection_visible(collection)?;
        crate::application::collection_contract_enforcer::ensure_collection_model_read(
            &self.db(),
            collection,
            CollectionModel::Vector,
        )?;
        let mut query = reddb_rql::ast::VectorQuery::new(
            collection,
            reddb_rql::ast::VectorSource::Literal(vector.to_vec()),
        )
        .limit(k);
        query.metric = Some(reddb_rql::ast::DistanceMetric::Cosine);
        query.threshold = Some(min_score);
        let matches = super::query_exec::runtime_vector_matches(
            self,
            &query,
            vector,
            &mut VectorQueryStats::default(),
        )?;
        if let Some(denied) = self.denied_columns(collection) {
            for found in &matches {
                denied.check_entity(&found.entity, None)?;
            }
        }
        Ok(matches)
    }
    pub fn search_ivf(
        &self,
        collection: &str,
        vector: &[f32],
        k: usize,
        n_lists: usize,
        n_probes: Option<usize>,
    ) -> RedDBResult<RuntimeIvfSearchResult> {
        let view = self.read_view()?;
        self.require_search_collection_visible(collection)?;
        crate::application::collection_contract_enforcer::ensure_collection_model_read(
            &self.db(),
            collection,
            CollectionModel::Vector,
        )?;
        let _row_policies =
            self.prepare_row_policies(collection, &[reddb_rql::ast::PolicyAction::Select])?;
        let store = self.inner.db.snapshot().store();
        let manager = store
            .get_collection(collection)
            .ok_or_else(|| RedDBError::NotFound(collection.to_string()))?;
        let rls_enabled = self.is_rls_enabled(collection);
        let mut rls_cache = HashMap::new();
        let cold_cursor = {
            let _publication = store.vault_publication_lock.lock();
            manager.try_paged_entity_cursor(Some(view.snapshot.clone()))?
        };
        let mut vectors: Vec<(u64, Vec<f32>)> = Vec::new();
        if let Some(cursor) = cold_cursor {
            for record in cursor {
                let (entity, metadata) = record?;
                if !crate::runtime::impl_core::entity_visible_with_context(
                    Some(&view.snapshot),
                    &entity,
                ) {
                    continue;
                }
                if rls_enabled
                    && !self.search_entity_rls_allowed_with_metadata(
                        collection,
                        &entity,
                        Some(metadata.as_ref()),
                        &mut rls_cache,
                    )
                {
                    continue;
                }
                if let EntityData::Vector(data) = &entity.data {
                    if !data.dense.is_empty() {
                        vectors.push((entity.id.raw(), data.dense.clone()));
                    }
                }
            }
        } else {
            vectors = manager
                .scan(Some(&view.snapshot), |_| true)
                .into_iter()
                .filter(|entity| {
                    !rls_enabled
                        || self.search_entity_rls_allowed(collection, entity, &mut rls_cache)
                })
                .filter_map(|entity| match &entity.data {
                    EntityData::Vector(data) if !data.dense.is_empty() => {
                        Some((entity.id.raw(), data.dense.clone()))
                    }
                    _ => None,
                })
                .collect();
        }
        crate::bail_if!(
            vectors.is_empty(),
            Query,
            "collection '{collection}' does not contain vector entities"
        );
        let dimension = vectors[0].1.len();
        crate::bail_if!(
            vector.len() != dimension,
            Query,
            "query vector dimension mismatch: expected {dimension}, got {}",
            vector.len()
        );
        let consistent: Vec<(u64, Vec<f32>)> = vectors
            .into_iter()
            .filter(|(_, item)| item.len() == dimension)
            .collect();
        crate::bail_if!(
            consistent.is_empty(),
            Query,
            "collection '{collection}' does not contain consistent vector dimensions"
        );
        let probes = n_probes.unwrap_or_else(|| (n_lists.max(1) / 10).max(1));
        let mut ivf = IvfIndex::new(IvfConfig::new(dimension, n_lists.max(1)).with_probes(probes));
        let training_vectors: Vec<Vec<f32>> =
            consistent.iter().map(|(_, item)| item.clone()).collect();
        ivf.train(&training_vectors);
        ivf.add_batch_with_ids(consistent);
        let stats = ivf.stats();
        let mut matches: Vec<_> = ivf
            .search_with_probes(vector, k.max(1), probes)
            .into_iter()
            .map(|result| RuntimeIvfMatch {
                entity_id: result.id,
                distance: result.distance,
                entity: self.inner.db.snapshot().get(EntityId::new(result.id)),
            })
            .collect();
        if let Some(denied) = self.denied_columns(collection) {
            for entity in matches.iter().filter_map(|found| found.entity.as_ref()) {
                denied.check_entity(entity, None)?;
            }
        }
        matches.sort_unstable_by(|left, right| {
            left.distance
                .partial_cmp(&right.distance)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| left.entity_id.cmp(&right.entity_id))
        });
        Ok(RuntimeIvfSearchResult {
            collection: collection.to_string(),
            k: k.max(1),
            n_lists: stats.n_lists,
            n_probes: probes,
            stats,
            matches,
        })
    }
    pub(super) fn resident_search_matches<T>(
        manager: &SegmentManager,
        snapshot: &SnapshotContext,
        limit: usize,
        mut select: impl FnMut(&UnifiedEntity) -> Option<T>,
    ) -> Vec<T> {
        let mut matches = Vec::new();
        if limit == 0 {
            return matches;
        }
        manager.scan_batches(
            Some(snapshot),
            || true,
            |batch| {
                for raw in batch {
                    let mut restored;
                    let entity = if matches!(&raw.data, EntityData::Row(row) if row.named.is_none() && row.schema.is_none()) {
                        restored = raw.clone();
                        manager.restore_owned_row_schemas(std::iter::once(&mut restored));
                        &restored
                    } else {
                        raw
                    };
                    if let Some(hit) = select(entity) {
                        matches.push(hit);
                        if matches.len() == limit {
                            return false;
                        }
                    }
                }
                true
            },
        );
        matches
    }
    fn context_scan_matches(
        store: &UnifiedStore,
        manager: &SegmentManager,
        snapshot: &SnapshotContext,
        limit: usize,
        mut score: impl FnMut(&UnifiedEntity) -> Option<f32>,
    ) -> RedDBResult<Vec<(UnifiedEntity, f32)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let paged_cursor = || {
            let _publication = store.vault_publication_lock.lock();
            manager.try_paged_entity_cursor(Some(snapshot.clone()))
        };
        let mut cursor = paged_cursor()?;
        if cursor.is_none() {
            #[cfg(test)]
            search_scan_tests::run_before_memory_scan();
            let hits = Self::resident_search_matches(manager, snapshot, limit, |entity| {
                score(entity).map(|value| (entity.clone(), value))
            });
            cursor = paged_cursor()?;
            if cursor.is_none() {
                return Ok(hits);
            }
        }
        let mut hits = Vec::new();
        for record in cursor.into_iter().flatten() {
            super::function_budget::charge(1)?;
            let (entity, _) = record?;
            if let Some(value) = score(&entity) {
                hits.push((entity, value));
                if hits.len() == limit {
                    break;
                }
            }
        }
        Ok(hits)
    }
    pub(crate) fn visit_search_rows(
        store: &UnifiedStore,
        manager: &SegmentManager,
        snapshot: Option<&SnapshotContext>,
        mut visit: impl FnMut(UnifiedEntity) -> bool,
    ) -> RedDBResult<()> {
        let paged_cursor = || {
            let _publication = store.vault_publication_lock.lock();
            manager.try_paged_entity_cursor(snapshot.cloned())
        };
        let mut cursor = paged_cursor()?;
        if cursor.is_none() {
            #[cfg(test)]
            search_scan_tests::run_before_memory_scan();
            let rows = manager.scan(snapshot, |_| true);
            cursor = paged_cursor()?;
            if cursor.is_none() {
                for entity in rows {
                    if !visit(entity) {
                        break;
                    }
                }
                return Ok(());
            }
        }
        for record in cursor.into_iter().flatten() {
            super::function_budget::charge(1)?;
            let (entity, _) = record?;
            if !visit(entity) {
                break;
            }
        }
        Ok(())
    }
    fn visible_context_hits(
        &self,
        store: &UnifiedStore,
        snapshot: &SnapshotContext,
        rls_cache: &mut HashMap<String, Option<reddb_rql::ast::Filter>>,
        limit: usize,
        search: impl Fn(usize) -> Vec<ContextSearchHit>,
    ) -> Vec<(ContextSearchHit, UnifiedEntity)> {
        visible_hits(limit, search, |hit| {
            store.get(&hit.collection, hit.entity_id).filter(|entity| {
                self.search_entity_allowed(&hit.collection, entity, snapshot, rls_cache)
            })
        })
    }
    fn ensure_context_field_index_hydrated(
        &self,
        store: &Arc<UnifiedStore>,
        allowed_collections: Option<&BTreeSet<String>>,
        snapshot: Option<&SnapshotContext>,
    ) -> RedDBResult<()> {
        const HYDRATE_BATCH_SIZE: usize = 1024;
        let context_index = store.context_index();
        let candidates: Vec<String> = match allowed_collections {
            Some(allowed) => allowed
                .iter()
                .filter(|col| {
                    context_index.is_collection_enabled(col)
                        && !context_index.is_collection_fields_hydrated(col)
                })
                .cloned()
                .collect(),
            None => context_index.collections_needing_field_hydration(),
        };
        if candidates.is_empty() {
            return Ok(());
        }
        for col_name in candidates {
            if snapshot.is_some_and(|ctx| ctx.index_is_behind(&col_name)) {
                continue;
            }
            let Some(manager) = store.get_collection(&col_name) else {
                continue;
            };
            let _hydrate_guard = context_index.lock_hydration();
            if !context_index.is_collection_enabled(&col_name)
                || context_index.is_collection_fields_hydrated(&col_name)
            {
                continue;
            }
            context_index.activate_collection_field_index(&col_name);
            let physical_count = manager.count();
            if !context_index.is_collection_hydrated(&col_name)
                && context_index.collection_seen_count(&col_name) >= physical_count
            {
                context_index.mark_collection_hydrated(&col_name);
            }
            let tokens_hydrated = context_index.is_collection_hydrated(&col_name);
            if tokens_hydrated && context_index.collection_unindexed_field_count(&col_name) == 0 {
                let _ = context_index.mark_collection_fields_hydrated(&col_name);
                continue;
            }
            let mut batch: Vec<UnifiedEntity> = Vec::with_capacity(HYDRATE_BATCH_SIZE);
            Self::visit_search_rows(store, &manager, snapshot, |entity| {
                if snapshot.is_none() && entity.xmax != 0 {
                    return true;
                }
                batch.push(entity);
                if batch.len() >= HYDRATE_BATCH_SIZE {
                    if tokens_hydrated {
                        context_index.hydrate_field_values_for_existing(&col_name, batch.iter());
                    } else {
                        context_index.hydrate_entities_full(&col_name, batch.iter());
                    }
                    batch.clear();
                }
                true
            })?;
            if !batch.is_empty() {
                if tokens_hydrated {
                    context_index.hydrate_field_values_for_existing(&col_name, batch.iter());
                } else {
                    context_index.hydrate_entities_full(&col_name, batch.iter());
                }
            }
            if snapshot.is_some_and(|ctx| ctx.writer_began_after(&col_name)) {
                continue;
            }
            if !tokens_hydrated {
                context_index.mark_collection_hydrated(&col_name);
            }
            let _ = context_index.mark_collection_fields_hydrated(&col_name);
        }
        Ok(())
    }
    pub fn search_multimodal(
        &self,
        query: String,
        collections: Option<Vec<String>>,
        entity_types: Option<Vec<String>>,
        capabilities: Option<Vec<String>>,
        limit: Option<usize>,
    ) -> RedDBResult<DslQueryResult> {
        let view = self.read_view()?;
        let started = std::time::Instant::now();
        let query = query.trim().to_string();
        crate::bail_if!(
            query.is_empty(),
            RedDBError::query("field 'query' cannot be empty")
        );
        let _row_policies = self.prepare_read_policies(collections.as_deref())?;
        let collection_scope = self.search_scope(collections);
        let allowed_collections = scope_collection_set(&collection_scope);
        let result_limit = limit.unwrap_or(25).max(1);
        let store = self.inner.db.snapshot().store();
        let mut rls_cache = HashMap::new();
        let hits = self.visible_context_hits(
            &store,
            &view.snapshot,
            &mut rls_cache,
            result_limit,
            |count| {
                store
                    .context_index()
                    .search(&query, count, allowed_collections.as_ref())
            },
        );
        let mut scored: HashMap<u64, (UnifiedEntity, usize)> = hits
            .into_iter()
            .map(|(hit, entity)| (hit.entity_id.raw(), (entity, hit.matched_tokens)))
            .collect();
        let index_hits = scored.len();
        let query_tokens = tokenize_query(&query);
        if scored.is_empty() {
            let mut ranking = BTreeSet::new();
            for collection in collection_scope.into_iter().flatten() {
                let Some(manager) = store.get_collection(&collection) else {
                    continue;
                };
                Self::visit_search_rows(&store, &manager, Some(&view.snapshot), |entity| {
                    if !self.search_entity_allowed(
                        &collection,
                        &entity,
                        &view.snapshot,
                        &mut rls_cache,
                    ) {
                        return true;
                    }
                    let entity_tokens = entity_tokens_for_search(&entity);
                    let overlap = query_tokens
                        .iter()
                        .filter(|token| entity_tokens.binary_search(token).is_ok())
                        .count();
                    let id = entity.id.raw();
                    if overlap == 0
                        || scored.contains_key(&id)
                        || !search_result_accepted(&entity, &entity_types, &capabilities)
                    {
                        return true;
                    }
                    ranking.insert((std::cmp::Reverse(overlap), id));
                    scored.insert(id, (entity, overlap));
                    if ranking.len() > result_limit {
                        let (_, last) = ranking.pop_last().expect("ranking over limit");
                        scored.remove(&last);
                    }
                    true
                })?;
            }
        }
        let query_tokens_len = query_tokens.len().max(1) as f32;
        let matches = scored
            .into_values()
            .map(|(entity, overlap)| {
                scored_dsl_match(entity, (overlap as f32 / query_tokens_len).min(1.0))
            })
            .collect();
        Ok(finish_dsl_search(
            matches,
            index_hits,
            started,
            format!("Multimodal search for '{query}' ({index_hits} index hits via ContextIndex)"),
            entity_types,
            capabilities,
            result_limit,
        ))
    }
    pub fn search_index(
        &self,
        index: String,
        value: String,
        exact: bool,
        collections: Option<Vec<String>>,
        entity_types: Option<Vec<String>>,
        capabilities: Option<Vec<String>>,
        limit: Option<usize>,
    ) -> RedDBResult<DslQueryResult> {
        let view = self.read_view()?;
        let started = std::time::Instant::now();
        let (index, value) = (index.trim().to_string(), value.trim().to_string());
        crate::bail_if!(
            index.is_empty(),
            RedDBError::query("field 'index' cannot be empty")
        );
        crate::bail_if!(
            value.is_empty(),
            RedDBError::query("field 'value' cannot be empty")
        );
        let _row_policies = self.prepare_read_policies(collections.as_deref())?;
        let collection_scope = self.search_scope(collections.clone());
        let allowed_collections = scope_collection_set(&collection_scope);
        let result_limit = limit.unwrap_or(25).max(1);
        let store = self.inner.db.snapshot().store();
        self.ensure_context_field_index_hydrated(
            &store,
            allowed_collections.as_ref(),
            Some(&view.snapshot),
        )?;
        let mut rls_cache = HashMap::new();
        let hits = self.visible_context_hits(
            &store,
            &view.snapshot,
            &mut rls_cache,
            result_limit,
            |count| {
                store.context_index().search_field(
                    &index,
                    &value,
                    exact,
                    count,
                    allowed_collections.as_ref(),
                )
            },
        );
        if hits.is_empty() {
            return self.search_multimodal(
                format!("{index}:{value}"),
                collections,
                entity_types,
                capabilities,
                limit,
            );
        }
        let matches: Vec<ScoredMatch> = hits
            .into_iter()
            .map(|(hit, entity)| scored_dsl_match(entity, hit.score))
            .collect();
        let index_hits = matches.len();
        Ok(finish_dsl_search(
            matches,
            index_hits,
            started,
            format!(
                "Indexed lookup for {index}={value} (exact={exact}, {index_hits} hits via ContextIndex)"
            ),
            entity_types,
            capabilities,
            result_limit,
        ))
    }
    pub fn search_text(
        &self,
        query: String,
        collections: Option<Vec<String>>,
        entity_types: Option<Vec<String>>,
        capabilities: Option<Vec<String>>,
        fields: Option<Vec<String>>,
        limit: Option<usize>,
        fuzzy: bool,
    ) -> RedDBResult<DslQueryResult> {
        let view = self.read_view()?;
        let started = std::time::Instant::now();
        let _row_policies = self.prepare_read_policies(collections.as_deref())?;
        let collection_scope = self.search_scope(collections);
        if collection_scope.as_ref().is_some_and(Vec::is_empty) {
            return Ok(DslQueryResult {
                matches: Vec::new(),
                scanned: 0,
                execution_time_us: started.elapsed().as_micros() as u64,
                explanation: "Text search: no searchable collection in scope".into(),
            });
        }
        let store = self.inner.db.snapshot().store();
        let limit = limit.map(|limit| limit.max(1));
        let mut rls_cache = HashMap::new();
        let mut result = DslQueryResult {
            matches: Vec::new(),
            scanned: 0,
            execution_time_us: 0,
            explanation: format!("Text search for '{query}'"),
        };
        let mut unknown_fields = fields.clone().unwrap_or_default();
        let mut saw_a_row = false;
        for collection in collection_scope.unwrap_or_else(|| store.list_collections()) {
            if !self.search_collection_visible(&collection) {
                continue;
            }
            let mut builder = TextSearchBuilder::new(query.as_str()).in_collection(&collection);
            for field in fields.iter().flatten() {
                builder = builder.in_field(field);
            }
            if fuzzy {
                builder = builder.fuzzy();
            }
            if let Some(limit) = limit {
                builder = builder.limit(limit);
            }
            let denied = self.denied_columns(&collection);
            let rls_enabled = self.is_rls_enabled(&collection);
            let need_schema = !unknown_fields.is_empty() || denied.is_some();
            let columns = need_schema
                .then(|| {
                    store
                        .get_collection(&collection)
                        .and_then(|manager| manager.column_schema())
                })
                .flatten();
            if !unknown_fields.is_empty() {
                if let Some(contract) = self.inner.db.snapshot().collection_contract(&collection) {
                    unknown_fields.retain(|field| {
                        let mut declared = contract.declared_columns.iter();
                        !declared.any(|column| column.name == *field)
                    });
                }
            }
            let columns = columns.as_deref().map(Vec::as_slice);
            let stored = super::StoredRows::of(&self.inner.db.snapshot(), &collection);
            let found = builder
                .execute_filtered(&store, Some(&view.snapshot), &stored, |entity| {
                    if !crate::runtime::impl_core::entity_visible_with_context(
                        Some(&view.snapshot),
                        entity,
                    ) {
                        return false;
                    }
                    if let Some(ref denied) = denied {
                        if denied.check_entity(entity, columns).is_err() {
                            return false;
                        }
                    }
                    if rls_enabled
                        && !self.search_entity_rls_allowed(&collection, entity, &mut rls_cache)
                    {
                        return false;
                    }
                    saw_a_row = true;
                    unknown_fields.retain(|field| {
                        super::search_field_value(entity, columns, field).is_none()
                    });
                    search_result_accepted(entity, &entity_types, &capabilities)
                })
                .map_err(|err| {
                    super::function_budget::charge(0)
                        .err()
                        .unwrap_or_else(|| RedDBError::Query(err.to_string()))
                })?;
            result.scanned += found.scanned;
            result.matches.extend(found.matches);
            normalize_runtime_dsl_result_scores(&mut result);
            if let Some(limit) = limit {
                result.matches.truncate(limit);
            }
        }
        crate::bail_if!(
            saw_a_row && !unknown_fields.is_empty(),
            Query,
            "none of the searched rows has the field `{}`",
            unknown_fields.join("` or `")
        );
        result.execution_time_us = started.elapsed().as_micros() as u64;
        for item in &mut result.matches {
            item.components.text_relevance = Some(item.score);
            item.components.final_score = Some(item.score);
        }
        Ok(result)
    }
    pub(crate) fn search_entity_allowed(
        &self,
        collection: &str,
        entity: &UnifiedEntity,
        snapshot: &SnapshotContext,
        rls_cache: &mut HashMap<String, Option<reddb_rql::ast::Filter>>,
    ) -> bool {
        use crate::runtime::impl_core::entity_visible_with_context;
        if !self.search_collection_visible(collection) {
            return false;
        }
        if !entity_visible_with_context(Some(snapshot), entity) {
            return false;
        }
        if let Some(denied) = self.denied_columns(collection) {
            let manager = self.inner.db.snapshot().store().get_collection(collection);
            let schema = manager.and_then(|manager| manager.column_schema());
            let schema = schema.as_deref().map(Vec::as_slice);
            if denied.check_entity(entity, schema).is_err() {
                return false;
            }
        }
        self.search_entity_rls_allowed(collection, entity, rls_cache)
    }
    pub(crate) fn search_entity_rls_allowed(
        &self,
        collection: &str,
        entity: &UnifiedEntity,
        rls_cache: &mut HashMap<String, Option<reddb_rql::ast::Filter>>,
    ) -> bool {
        self.search_entity_rls_allowed_with_metadata(collection, entity, None, rls_cache)
    }
    pub(crate) fn search_entity_rls_allowed_with_metadata(
        &self,
        collection: &str,
        entity: &UnifiedEntity,
        preloaded_metadata: Option<Option<&Metadata>>,
        rls_cache: &mut HashMap<String, Option<reddb_rql::ast::Filter>>,
    ) -> bool {
        use crate::runtime::impl_core::{rls_policy_filter, rls_policy_filter_for_kind};
        use crate::storage::unified::entity::EntityKind;
        use reddb_rql::ast::{PolicyAction, PolicyTargetKind};
        if !self.is_rls_enabled(collection) {
            return true;
        }
        let kind = super::rls_injection::entity_policy_target_kind(self, collection, entity);
        let cache_key = format!("{}\0{}", collection, kind.as_ident());
        let filter = rls_cache.entry(cache_key).or_insert_with(|| {
            super::rls_injection::admitted(if kind == PolicyTargetKind::Table {
                rls_policy_filter(self, collection, PolicyAction::Select)
            } else {
                rls_policy_filter_for_kind(self, collection, PolicyAction::Select, kind)
            })
        });
        let Some(filter) = filter else {
            return false;
        };
        if matches!(entity.kind, EntityKind::Vector { .. }) {
            let loaded;
            let metadata = match preloaded_metadata {
                Some(metadata) => metadata,
                None => {
                    match self.inner.db.snapshot().store().try_get_metadata(
                        collection,
                        entity.id,
                        usize::MAX,
                    ) {
                        Ok(metadata) => loaded = metadata,
                        Err(_) => return false,
                    }
                    loaded.as_ref()
                }
            };
            let none = Metadata::default();
            return super::query_exec::evaluate_vector_filter(
                Some(&self.inner.db.snapshot()),
                entity,
                metadata.unwrap_or(&none),
                filter,
                collection,
                collection,
            )
            .unwrap_or(false);
        }
        super::query_exec::evaluate_entity_filter_with_db(
            Some(&self.inner.db.snapshot()),
            entity,
            filter,
            collection,
            collection,
        )
    }
    pub fn search_context(&self, input: SearchContextInput) -> RedDBResult<ContextSearchResult> {
        let view = self.read_view()?;
        let started = std::time::Instant::now();
        let result_limit = input.limit.unwrap_or(25).max(1);
        let graph_depth = input.graph_depth.unwrap_or(1).min(3);
        let graph_max_edges = input.graph_max_edges.unwrap_or(20);
        let max_cross_refs = input.max_cross_refs.unwrap_or(10);
        let min_score = input.min_score.unwrap_or(0.0).max(0.0);
        let query = input.query.trim().to_string();
        crate::bail_if!(
            query.is_empty(),
            RedDBError::query("field 'query' cannot be empty")
        );
        let mut rls_cache = HashMap::new();
        let store = self.inner.db.snapshot().store();
        let _row_policies = self.prepare_read_policies(input.collections.as_deref())?;
        let collection_scope = self.search_scope(input.collections);
        let allowed_collections = scope_collection_set(&collection_scope);
        let mut scored: HashMap<u64, (UnifiedEntity, f32, DiscoveryMethod, String)> =
            HashMap::new();
        let mut tiers_used: Vec<String> = Vec::new();
        let (mut entities_reindexed, mut collections_searched) = (0usize, 0usize);
        let index_cap = result_limit.saturating_mul(2).max(32);
        let mut add_index_hits = |hits: Vec<ContextSearchHit>, tier: &str, field: &str| {
            if !hits.is_empty() && !tiers_used.iter().any(|t| t == tier) {
                tiers_used.push(tier.to_string());
            }
            for hit in hits {
                if hit.score < min_score {
                    continue;
                }
                if let Some(entity) = store.get(&hit.collection, hit.entity_id).filter(|e| {
                    self.search_entity_allowed(&hit.collection, e, &view.snapshot, &mut rls_cache)
                }) {
                    scored.entry(hit.entity_id.raw()).or_insert((
                        entity,
                        hit.score,
                        DiscoveryMethod::Indexed {
                            field: field.to_string(),
                        },
                        hit.collection,
                    ));
                }
            }
        };
        if let Some(ref field) = input.field {
            self.ensure_context_field_index_hydrated(
                &store,
                allowed_collections.as_ref(),
                Some(&view.snapshot),
            )?;
            let hits = store.context_index().search_field(
                field,
                &query,
                true,
                index_cap,
                allowed_collections.as_ref(),
            );
            add_index_hits(hits, "index", field);
        }
        add_index_hits(
            store
                .context_index()
                .search(&query, index_cap, allowed_collections.as_ref()),
            "multimodal",
            "_token",
        );
        if input.global_scan.unwrap_or(true) && scored.len() < result_limit {
            let all_collections = collection_scope
                .clone()
                .unwrap_or_else(|| store.list_collections());
            collections_searched = all_collections.len();
            let query_tokens = tokenize_query(&query);
            if !query_tokens.is_empty() {
                let mut scan_found = false;
                let do_reindex = input.reindex.unwrap_or(true);
                for col in &all_collections {
                    let Some(manager) = store.get_collection(col) else {
                        continue;
                    };
                    let denied = self.denied_columns(col);
                    let schema = denied.as_ref().and_then(|_| manager.column_schema());
                    let schema = schema.as_deref().map(Vec::as_slice);
                    let remaining = result_limit.saturating_mul(2).saturating_sub(scored.len());
                    let hits = Self::context_scan_matches(
                        &store,
                        &manager,
                        &view.snapshot,
                        remaining,
                        |entity| {
                            if scored.contains_key(&entity.id.raw())
                                || !self.search_entity_rls_allowed(col, entity, &mut rls_cache)
                            {
                                return None;
                            }
                            let tokens = entity_tokens_for_search(entity);
                            let overlap = query_tokens
                                .iter()
                                .filter(|t| tokens.binary_search(t).is_ok())
                                .count();
                            if overlap == 0
                                || denied
                                    .as_ref()
                                    .is_some_and(|d| d.check_entity(entity, schema).is_err())
                            {
                                return None;
                            }
                            let score =
                                (overlap as f32 / query_tokens.len().max(1) as f32).min(1.0) * 0.9;
                            (score >= min_score).then_some(score)
                        },
                    )?;
                    for (entity, score) in hits {
                        scan_found = true;
                        if do_reindex {
                            store.context_index().index_entity(col, &entity);
                            entities_reindexed += 1;
                        }
                        scored.insert(
                            entity.id.raw(),
                            (entity, score, DiscoveryMethod::GlobalScan, col.clone()),
                        );
                    }
                    if scored.len() >= result_limit.saturating_mul(2) {
                        break;
                    }
                }
                if scan_found {
                    tiers_used.push("scan".to_string());
                }
            }
        }
        let direct_matches = scored.len();
        let mut expanded_cross_refs = 0usize;
        if input.follow_cross_refs.unwrap_or(true) {
            let seed: Vec<_> = scored
                .values()
                .filter(|(e, ..)| !e.cross_refs().is_empty())
                .map(|(e, score, ..)| (e.id.raw(), *score, e.cross_refs().to_vec()))
                .collect();
            for (source_id, source_score, cross_refs) in seed {
                for xref in cross_refs.iter().take(max_cross_refs) {
                    if scored.contains_key(&xref.target.raw())
                        || allowed_collections
                            .as_ref()
                            .is_some_and(|s| !s.contains(&xref.target_collection))
                    {
                        continue;
                    }
                    let decayed = source_score * xref.weight * 0.8;
                    if decayed < min_score {
                        continue;
                    }
                    if let Some(target) =
                        store.get(&xref.target_collection, xref.target).filter(|t| {
                            self.search_entity_allowed(
                                &xref.target_collection,
                                t,
                                &view.snapshot,
                                &mut rls_cache,
                            )
                        })
                    {
                        expanded_cross_refs += 1;
                        scored.insert(
                            xref.target.raw(),
                            (
                                target,
                                decayed,
                                DiscoveryMethod::CrossReference {
                                    source_id,
                                    ref_type: format!("{:?}", xref.ref_type),
                                },
                                xref.target_collection.clone(),
                            ),
                        );
                    }
                }
            }
        }
        let mut graph_memory = super::search_graph::memory::GraphMemory::new(self);
        let expanded_graph =
            if input.expand_graph.unwrap_or(true) && graph_depth > 0 && graph_max_edges > 0 {
                self.search_context_expand_graph(
                    &mut scored,
                    allowed_collections.as_ref(),
                    graph_depth,
                    graph_max_edges,
                    min_score,
                    &mut graph_memory,
                    &mut rls_cache,
                )?
            } else {
                0
            };
        let mut expanded_vectors = 0usize;
        if let Some(ref vector) = input.vector {
            let cols = collection_scope.unwrap_or_else(|| store.list_collections());
            for col in &cols {
                for r in self
                    .search_similar(col, vector, result_limit, min_score)
                    .into_iter()
                    .flatten()
                {
                    if scored.contains_key(&r.entity_id.raw()) {
                        continue;
                    }
                    expanded_vectors += 1;
                    scored.insert(
                        r.entity_id.raw(),
                        (
                            r.entity,
                            r.score * 0.9,
                            DiscoveryMethod::VectorQuery {
                                similarity: r.score,
                            },
                            col.clone(),
                        ),
                    );
                }
            }
        }
        let mut connections = Vec::new();
        let found_ids: HashSet<u64> = scored.keys().copied().collect();
        for (entity, ..) in scored.values() {
            for xref in entity.cross_refs() {
                if found_ids.contains(&xref.target.raw()) {
                    connections.push(ContextConnection {
                        from_id: entity.id.raw(),
                        to_id: xref.target.raw(),
                        connection_type: ContextConnectionType::CrossRef(format!(
                            "{:?}",
                            xref.ref_type
                        )),
                        weight: xref.weight,
                    });
                }
            }
            if let EntityKind::GraphEdge(ref edge) = &entity.kind {
                if let (Ok(from_id), Ok(to_id)) =
                    (edge.from_node.parse::<u64>(), edge.to_node.parse::<u64>())
                {
                    if found_ids.contains(&from_id) || found_ids.contains(&to_id) {
                        connections.push(ContextConnection {
                            from_id,
                            to_id,
                            connection_type: ContextConnectionType::GraphEdge(
                                entity.kind.collection().to_string(),
                            ),
                            weight: match &entity.data {
                                EntityData::Edge(e) => e.weight / 1000.0,
                                _ => 1.0,
                            },
                        });
                    }
                }
            }
        }
        let mut buckets: [Vec<ContextEntity>; 6] = Default::default();
        let mut all: Vec<_> = scored.into_values().collect();
        all.sort_unstable_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.0.id.raw().cmp(&b.0.id.raw()))
        });
        for (entity, score, discovery, collection) in all {
            let idx = match runtime_entity_type_and_capabilities(&entity).0 {
                "graph_node" => 1,
                "graph_edge" => 2,
                "vector" => 3,
                "document" => 4,
                "kv" => 5,
                _ => 0,
            };
            if buckets[idx].len() < result_limit {
                buckets[idx].push(ContextEntity {
                    score,
                    discovery,
                    collection,
                    entity,
                });
            }
        }
        let total = buckets.iter().map(Vec::len).sum();
        let [tables, nodes, edges, vectors, documents, key_values] = buckets;
        Ok(ContextSearchResult {
            query,
            tables,
            graph: ContextGraphResult { nodes, edges },
            vectors,
            documents,
            key_values,
            connections,
            summary: ContextSummary {
                total_entities: total,
                direct_matches,
                expanded_via_graph: expanded_graph,
                expanded_via_cross_refs: expanded_cross_refs,
                expanded_via_vector_query: expanded_vectors,
                collections_searched,
                execution_time_us: started.elapsed().as_micros() as u64,
                tiers_used,
                entities_reindexed,
            },
        })
    }
}

fn visible_hits(
    limit: usize,
    search: impl Fn(usize) -> Vec<ContextSearchHit>,
    mut admit: impl FnMut(&ContextSearchHit) -> Option<UnifiedEntity>,
) -> Vec<(ContextSearchHit, UnifiedEntity)> {
    let mut count = limit.saturating_mul(2).max(32);
    let mut visited = HashSet::new();
    let mut found = Vec::new();
    loop {
        let hits = search(count);
        let all = hits.len() < count;
        for hit in hits {
            if visited.insert(hit.entity_id) {
                if let Some(entity) = admit(&hit) {
                    found.push((hit, entity));
                }
            }
        }
        if all || found.len() >= limit {
            return found;
        }
        count = count.saturating_mul(4);
    }
}
fn search_result_accepted(
    entity: &UnifiedEntity,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
) -> bool {
    if entity_types.is_none() && capabilities.is_none() {
        return true;
    }
    let mut single = DslQueryResult {
        matches: vec![ScoredMatch {
            entity: entity.clone(),
            score: 1.0,
            components: MatchComponents::default(),
            path: None,
        }],
        scanned: 0,
        execution_time_us: 0,
        explanation: String::new(),
    };
    runtime_filter_dsl_result(&mut single, entity_types.clone(), capabilities.clone());
    !single.matches.is_empty()
}
#[cfg(all(test, feature = "geo-h3"))]
mod h3_cover_agreement_tests {
    use super::explain_h3_cover_is_enumerable;
    use crate::geo::h3::radius_cover_cells;
    #[test]
    fn explain_and_executor_agree_on_the_cover_decision() {
        let (lat, lon) = (48.8566, 2.3522);
        for res in [0u8, 5, 7, 9, 12, 15] {
            for radius_km in [0.0, 0.05, 1.0, 25.0, 500.0, 20_000.0, f64::NAN] {
                assert_eq!(
                    explain_h3_cover_is_enumerable(lat, lon, radius_km, res),
                    radius_cover_cells(lat, lon, radius_km, res).is_some()
                );
            }
        }
    }
}
#[cfg(test)]
mod search_scan_tests {
    use super::*;
    thread_local! {
        static BEFORE_MEMORY_SCAN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }
    pub(super) fn run_before_memory_scan() {
        if let Some(action) = BEFORE_MEMORY_SCAN.take() {
            action();
        }
    }
    fn open_paged(path: &std::path::Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_storage_profile(crate::StorageDeployPreset::Embedded.selection())
                .unwrap()
                .with_bounded_disk_residency(true)
                .with_memory_budget(1 << 30),
        )
        .unwrap()
    }
    fn paged_runtime() -> (tempfile::TempDir, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let rt = open_paged(&dir.path().join("search.rdb"));
        (dir, rt)
    }
    fn exec_all(runtime: &RedDBRuntime, queries: &[&str]) {
        for q in queries {
            runtime.exec(q);
        }
    }
    fn insert_every_model(runtime: &RedDBRuntime) {
        exec_all(
            runtime,
            &[
                "CREATE TABLE people (name TEXT)",
                "INSERT INTO people (name) VALUES ('needle'), ('hay')",
                "INSERT INTO notes DOCUMENT VALUES ({\"title\":\"needle\"})",
                "INSERT INTO notes DOCUMENT VALUES ({\"title\":\"hay\"})",
                "CREATE KV settings",
                "KV PUT settings.color = 'needle'",
                "KV PUT settings.size = 'hay'",
                "INSERT INTO links NODE (label, node_type) VALUES ('needle', 'n')",
                "INSERT INTO links NODE (label, node_type) VALUES ('hay', 'n')",
            ],
        );
    }
    const MODELS: [&str; 4] = ["links", "notes", "people", "settings"];
    fn context(
        runtime: &RedDBRuntime,
        query: &str,
        collections: Option<&[&str]>,
        limit: usize,
    ) -> Vec<(String, u64)> {
        let result = runtime
            .search_context(SearchContextInput {
                query: query.into(),
                collections: owned(collections),
                follow_cross_refs: Some(false),
                expand_graph: Some(false),
                global_scan: Some(true),
                reindex: Some(false),
                limit: Some(limit),
                ..Default::default()
            })
            .unwrap();
        let mut found: Vec<_> = [
            result.tables,
            result.graph.nodes,
            result.vectors,
            result.documents,
            result.key_values,
        ]
        .into_iter()
        .flatten()
        .map(|row| (row.collection, row.entity.id.raw()))
        .collect();
        found.sort();
        found
    }
    fn dsl_ids(runtime: &RedDBRuntime, result: DslQueryResult) -> Vec<(String, u64)> {
        result
            .matches
            .into_iter()
            .map(|found| {
                (
                    collection_of(runtime, found.entity.id),
                    found.entity.id.raw(),
                )
            })
            .collect()
    }
    fn multimodal(
        runtime: &RedDBRuntime,
        query: &str,
        collections: Option<&[&str]>,
        types: Option<&[&str]>,
        limit: usize,
    ) -> Vec<(String, u64)> {
        dsl_ids(
            runtime,
            runtime
                .search_multimodal(
                    query.into(),
                    owned(collections),
                    owned(types),
                    None,
                    Some(limit),
                )
                .unwrap(),
        )
    }
    fn text(
        runtime: &RedDBRuntime,
        query: &str,
        collections: Option<&[&str]>,
        limit: impl Into<Option<usize>>,
    ) -> Vec<(String, u64)> {
        dsl_ids(
            runtime,
            runtime
                .search_text(
                    query.into(),
                    owned(collections),
                    None,
                    None,
                    None,
                    limit.into(),
                    false,
                )
                .unwrap(),
        )
    }
    fn hybrid_count(
        runtime: &RedDBRuntime,
        word: &str,
        collection: &str,
        k: usize,
        limit: Option<usize>,
    ) -> usize {
        runtime
            .search_hybrid(
                None,
                Some(word.into()),
                Some(k),
                owned(Some(&[collection])),
                None,
                None,
                None,
                Vec::new(),
                None,
                None,
                limit,
            )
            .unwrap()
            .matches
            .len()
    }
    fn as_conn<T>(conn: u64, f: impl FnOnce() -> T) -> T {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        set_current_connection_id(conn);
        let out = f();
        clear_current_connection_id();
        out
    }
    fn collection_of(runtime: &RedDBRuntime, id: EntityId) -> String {
        let store = runtime.db().store();
        store
            .list_collections()
            .into_iter()
            .find(|name| store.get(name, id).is_some())
            .unwrap()
    }
    fn owned(names: Option<&[&str]>) -> Option<Vec<String>> {
        names.map(|names| names.iter().map(|name| (*name).into()).collect())
    }
    fn collections(mut found: Vec<(String, u64)>) -> Vec<String> {
        found.sort();
        found.into_iter().map(|(c, _)| c).collect()
    }
    fn rows_on_disk(runtime: &RedDBRuntime, collection: &str) -> u64 {
        runtime
            .db()
            .store()
            .get_collection(collection)
            .expect(collection)
            .try_with_pinned_backing(|base| Ok(base.total_entities()))
            .unwrap()
            .unwrap_or(0)
    }
    #[test]
    fn b188_searches_find_rows_of_every_model_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("search.rdb");
        let check = |runtime: &RedDBRuntime| {
            assert_eq!(collections(context(runtime, "needle", None, 25)), MODELS);
            assert_eq!(
                collections(multimodal(runtime, "needle", None, None, 25)),
                MODELS
            );
            for c in MODELS {
                assert_eq!(collections(context(runtime, "needle", Some(&[c]), 25)), [c]);
                assert_eq!(
                    collections(multimodal(runtime, "needle", Some(&[c]), None, 25)),
                    [c]
                );
            }
        };
        let runtime = open_paged(&path);
        insert_every_model(&runtime);
        check(&runtime);
        runtime.checkpoint().unwrap();
        for c in MODELS {
            assert_eq!(rows_on_disk(&runtime, c), 2);
        }
        check(&runtime);
        drop(runtime);
        let runtime = open_paged(&path);
        check(&runtime);
        exec_all(
            &runtime,
            &[
                "INSERT INTO people (name) VALUES ('needle')",
                "DELETE FROM links WHERE label = 'needle'",
            ],
        );
        let both = ["notes", "people", "people", "settings"];
        assert_eq!(collections(context(&runtime, "needle", None, 25)), both);
        assert_eq!(
            collections(multimodal(&runtime, "needle", None, None, 25)),
            both
        );
    }
    fn ranking_fixture() -> (tempfile::TempDir, RedDBRuntime) {
        let (dir, runtime) = paged_runtime();
        runtime.exec("CREATE TABLE people (name TEXT)");
        for index in 0..60 {
            let name = ["one", "one two", "one two three"][index % 3];
            runtime.exec(&format!("INSERT INTO people (name) VALUES ('{name}')"));
            runtime.exec(&format!(
                "INSERT INTO links NODE (label, node_type, name) VALUES ('p', 'n', '{name}')"
            ));
        }
        (dir, runtime)
    }
    fn assert_ranking_limits(
        runtime: &RedDBRuntime,
        search: impl Fn(usize) -> Vec<(String, u64)>,
        matches: usize,
    ) {
        let full = search(200);
        assert_eq!(full.len(), matches);
        for on_disk in [0, 60] {
            assert_eq!(rows_on_disk(runtime, "people"), on_disk);
            assert_eq!(search(200), full);
            for limit in [1, 7, 25, 45] {
                assert_eq!(search(limit), full[..limit]);
            }
            runtime.checkpoint().unwrap();
        }
    }
    fn assert_limits_cut_the_full_ranking(types: Option<&[&str]>, matches: usize) {
        let (_dir, runtime) = ranking_fixture();
        assert_ranking_limits(
            &runtime,
            |limit| multimodal(&runtime, "one two three", None, types, limit),
            matches,
        );
        assert_eq!(context(&runtime, "one", Some(&["people"]), 5).len(), 5);
    }
    #[test]
    fn b188_multimodal_limits_keep_the_best_matches() {
        assert_limits_cut_the_full_ranking(None, 120);
    }
    #[test]
    fn b188_multimodal_limits_count_only_the_requested_types() {
        assert_limits_cut_the_full_ranking(Some(&["graph_node"]), 60);
        assert_limits_cut_the_full_ranking(Some(&["table"]), 60);
    }
    #[test]
    fn context_fallback_stops_at_the_limit_and_restarts_after_publication() {
        let (_dir, rt) = paged_runtime();
        rt.exec("CREATE TABLE people (name TEXT)");
        let values = (0..600)
            .map(|i| format!("('person-{i}')"))
            .collect::<Vec<_>>()
            .join(",");
        rt.exec(&format!("INSERT INTO people (name) VALUES {values}"));
        let view = rt.read_view().unwrap();
        let store = rt.db().store();
        let manager = store.get_collection("people").unwrap();
        let mut seen = 0;
        let hits = RedDBRuntime::context_scan_matches(&store, &manager, &view.snapshot, 2, |_| {
            seen += 1;
            Some(1.0)
        })
        .unwrap();
        assert_eq!((seen, hits.len()), (2, 2));
        let mut checkpointed = false;
        let hits = RedDBRuntime::context_scan_matches(&store, &manager, &view.snapshot, 3, |_| {
            if !checkpointed {
                rt.checkpoint().unwrap();
                checkpointed = true;
            }
            Some(1.0)
        })
        .unwrap();
        assert!(checkpointed);
        assert_eq!(rows_on_disk(&rt, "people"), 600);
        let unique: HashSet<_> = hits.iter().map(|(row, _)| row.id).collect();
        assert_eq!((hits.len(), unique.len()), (3, 3));
    }
    #[test]
    fn b188_checkpoint_during_the_scan_does_not_lose_rows() {
        for search in ["context", "multimodal", "text"] {
            let (_dir, runtime) = paged_runtime();
            exec_all(
                &runtime,
                &[
                    "CREATE TABLE people (name TEXT)",
                    "INSERT INTO people (name) VALUES ('needle')",
                ],
            );
            let checkpointing = runtime.clone();
            BEFORE_MEMORY_SCAN.set(Some(Box::new(move || checkpointing.checkpoint().unwrap())));
            let scope = Some(&["people"][..]);
            let found = match search {
                "context" => context(&runtime, "needle", scope, 25),
                "text" => text(&runtime, "needle", scope, 25),
                _ => multimodal(&runtime, "needle", scope, None, 25),
            };
            assert!(BEFORE_MEMORY_SCAN.take().is_none());
            assert_eq!(rows_on_disk(&runtime, "people"), 1);
            assert_eq!(collections(found), ["people"]);
        }
    }
    #[test]
    fn b188_rows_on_disk_keep_collection_and_row_policies() {
        use crate::auth::policies::Policy;
        use crate::auth::store::PrincipalRef;
        use crate::auth::{AuthConfig, AuthStore, Role, UserId};
        use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};
        let (_dir, runtime) = paged_runtime();
        insert_every_model(&runtime);
        runtime.checkpoint().unwrap();
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        const ALLOW: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
        const DENY: &str =
            r#",{"effect":"deny","actions":["select"],"resources":["collection:notes"]}"#;
        for (user, deny) in [("full", ""), ("limited", DENY)] {
            auth.create_user(user, "password", Role::Write).unwrap();
            let policy = format!(r#"{{"id":"p_{user}","version":1,"statements":[{ALLOW}{deny}]}}"#);
            auth.put_policy(Policy::from_json_str(&policy).unwrap())
                .unwrap();
            auth.attach_policy(
                PrincipalRef::User(UserId::platform(user)),
                &format!("p_{user}"),
            )
            .unwrap();
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(auth);
        let check = |user: &str, scope: Option<&[&str]>, expected: &[&str]| {
            let bundle = SnapshotBundle {
                auth: Some((user.to_string(), Role::Write)),
                auth_principal: Some(UserId::from_parts(None, user)),
                ..Default::default()
            };
            with_snapshot_bundle(&bundle, || {
                assert_eq!(
                    collections(context(&runtime, "needle", scope, 25)),
                    expected
                );
                assert_eq!(
                    collections(multimodal(&runtime, "needle", scope, None, 25)),
                    expected
                );
            });
        };
        check("full", None, &MODELS);
        check("limited", None, &["links", "people", "settings"]);
        check("limited", Some(&["notes"]), &[]);
        exec_all(
            &runtime,
            &[
                "CREATE POLICY visible_people ON people USING (name = 'hay')",
                "ALTER TABLE people ENABLE ROW LEVEL SECURITY",
            ],
        );
        check("full", None, &["links", "notes", "settings"]);
        check("full", Some(&["people"]), &[]);
    }
    #[test]
    fn b326_text_search_finds_rows_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("search.rdb");
        const ALL: [&str; 5] = ["faces", "links", "notes", "people", "settings"];
        let check = |runtime: &RedDBRuntime| {
            assert_eq!(collections(text(runtime, "needle", None, 25)), ALL);
            for c in ALL {
                assert_eq!(collections(text(runtime, "needle", Some(&[c]), 25)), [c]);
            }
            assert!(text(runtime, "absentword", None, 25).is_empty());
        };
        let runtime = open_paged(&path);
        insert_every_model(&runtime);
        exec_all(
            &runtime,
            &[
                "CREATE VECTOR faces DIM 2 METRIC cosine",
                "INSERT INTO faces VECTOR (embedding, content) VALUES ([1.0, 0.0], 'needle')",
                "INSERT INTO faces VECTOR (embedding, content) VALUES ([1.0, 0.0], 'hay')",
            ],
        );
        check(&runtime);
        runtime.checkpoint().unwrap();
        for c in ALL {
            assert_eq!(rows_on_disk(&runtime, c), 2);
        }
        check(&runtime);
        drop(runtime);
        let runtime = open_paged(&path);
        check(&runtime);
        exec_all(
            &runtime,
            &[
                "INSERT INTO people (name) VALUES ('new needle')",
                "UPDATE people SET name = 'pin' WHERE name = 'needle'",
                "UPDATE people SET name = 'needle' WHERE name = 'hay'",
                "DELETE FROM links WHERE label = 'needle'",
            ],
        );
        let changed = ["faces", "notes", "people", "people", "settings"];
        for _ in 0..2 {
            assert_eq!(collections(text(&runtime, "needle", None, 25)), changed);
            assert_eq!(collections(text(&runtime, "pin", None, 25)), ["people"]);
            runtime.checkpoint().unwrap();
        }
    }
    #[test]
    fn b326_text_search_limits_keep_the_best_matches() {
        let (_dir, runtime) = ranking_fixture();
        assert_ranking_limits(
            &runtime,
            |limit| text(&runtime, "one two three", Some(&["links", "people"]), limit),
            120,
        );
    }
    #[test]
    fn b188_text_search_applies_row_policies_to_graph_rows() {
        let runtime = RedDBRuntime::mem();
        insert_every_model(&runtime);
        let search = |types: Option<&[&str]>, limit| {
            collections(dsl_ids(
                &runtime,
                runtime
                    .search_text(
                        "needle".into(),
                        None,
                        owned(types),
                        None,
                        None,
                        limit,
                        false,
                    )
                    .unwrap(),
            ))
        };
        assert_eq!(search(None, None), MODELS);
        assert_eq!(search(None, Some(2)).len(), 2);
        assert_eq!(search(Some(&["graph_node"]), Some(1)), ["links"]);
        exec_all(
            &runtime,
            &[
                "CREATE POLICY nodes ON NODES OF links USING (label = 'hay')",
                "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
            ],
        );
        assert_eq!(search(None, None), ["notes", "people", "settings"]);
        assert!(search(Some(&["graph_node"]), Some(1)).is_empty());
    }
    fn found_by_each_search(
        runtime: &RedDBRuntime,
        collection: &str,
        word: &str,
        field: &str,
    ) -> [usize; 5] {
        let index = runtime
            .search_index(
                field.into(),
                word.into(),
                true,
                owned(Some(&[collection])),
                None,
                None,
                Some(50),
            )
            .unwrap()
            .matches
            .len();
        [
            text(runtime, word, Some(&[collection]), 50).len(),
            multimodal(runtime, word, Some(&[collection]), None, 50).len(),
            index,
            hybrid_count(runtime, word, collection, 50, Some(50)),
            context(runtime, word, Some(&[collection]), 50).len(),
        ]
    }
    #[test]
    fn b945_a_direct_search_sees_only_committed_rows() {
        let (_dir, runtime) = paged_runtime();
        exec_all(
            &runtime,
            &[
                "CREATE TABLE people (name TEXT)",
                "CREATE DOCUMENT notes",
                "CREATE GRAPH links",
                "CREATE VECTOR faces DIM 2 METRIC cosine",
            ],
        );
        let insert = |word: &str| {
            for query in [
                format!("INSERT INTO people (name) VALUES ('{word}')"),
                format!("INSERT INTO notes DOCUMENT VALUES ({{\"name\":\"{word}\"}})"),
                format!("INSERT INTO links NODE (label, node_type, name) VALUES ('{word}', 'n', '{word}')"),
                format!("INSERT INTO faces VECTOR (dense, content) VALUES ([1.0, 0.0], '{word}')"),
            ] {
                runtime.exec(&query);
            }
        };
        let vectors = || {
            (
                runtime
                    .search_similar("faces", &[1.0, 0.0], 50, 0.5)
                    .unwrap()
                    .len(),
                runtime
                    .search_ivf("faces", &[1.0, 0.0], 50, 1, Some(1))
                    .unwrap()
                    .matches
                    .len(),
            )
        };
        insert("kept");
        for (conn, word, end) in [
            (7, "undone", Some("ROLLBACK")),
            (8, "finished", Some("COMMIT")),
            (9, "pending", None),
        ] {
            as_conn(conn, || {
                runtime.exec("BEGIN");
                insert(word);
                if let Some(end) = end {
                    runtime.exec(end);
                }
            });
        }
        let check = |pending: usize| {
            for col in ["people", "notes", "links"] {
                for (word, expected) in [
                    ("kept", 1),
                    ("undone", 0),
                    ("finished", 1),
                    ("pending", pending),
                ] {
                    assert_eq!(
                        found_by_each_search(&runtime, col, word, "name"),
                        [expected; 5]
                    );
                }
            }
            assert_eq!(vectors(), (2 + pending, 2 + pending));
        };
        check(0);
        as_conn(9, || check(1));
        runtime.checkpoint().unwrap();
        check(0);
        as_conn(9, || runtime.exec("COMMIT"));
        check(1);
    }
    #[test]
    fn b945_a_search_finds_all_it_can_behind_uncommitted_rows() {
        let runtime = RedDBRuntime::mem();
        runtime.exec("CREATE TABLE people (name TEXT)");
        as_conn(7, || {
            runtime.exec("BEGIN");
            for _ in 0..200 {
                runtime.exec("INSERT INTO people (name) VALUES ('needle')");
            }
        });
        for _ in 0..60 {
            runtime.exec("INSERT INTO people (name) VALUES ('needle')");
        }
        assert_eq!(
            found_by_each_search(&runtime, "people", "needle", "name"),
            [50; 5]
        );
        as_conn(7, || runtime.exec("ROLLBACK"));
        assert_eq!(
            found_by_each_search(&runtime, "people", "needle", "name"),
            [50; 5]
        );
    }
    #[test]
    fn b945_a_direct_search_keeps_to_the_tenant() {
        use crate::runtime::execution_context::SessionTenantGuard;
        let (_dir, runtime) = paged_runtime();
        runtime.exec("CREATE TABLE people (org TEXT, name TEXT) TENANT BY (org)");
        let in_tenant = |tenant: &str| SessionTenantGuard::install(Some(tenant.into()));
        for (conn, tenant) in [(7, "acme"), (8, "globex")] {
            let _tenant = in_tenant(tenant);
            as_conn(conn, || {
                exec_all(
                    &runtime,
                    &[
                        "BEGIN",
                        &format!("INSERT INTO people (name) VALUES ('shared'), ('only{tenant}')"),
                        "COMMIT",
                        "BEGIN",
                        &format!("INSERT INTO people (name) VALUES ('shared'), ('open{tenant}')"),
                    ],
                );
            });
        }
        let check = || {
            for (tenant, other) in [("acme", "globex"), ("globex", "acme")] {
                let _tenant = in_tenant(tenant);
                for (word, expected) in [
                    ("shared".to_string(), 1),
                    (format!("only{tenant}"), 1),
                    (format!("open{tenant}"), 0),
                    (format!("only{other}"), 0),
                    (format!("open{other}"), 0),
                ] {
                    assert_eq!(
                        found_by_each_search(&runtime, "people", &word, "name"),
                        [expected; 5]
                    );
                }
            }
        };
        check();
        runtime.checkpoint().unwrap();
        check();
    }
    #[test]
    fn b344_text_search_looks_inside_documents() {
        for binary in [true, false] {
            let runtime = RedDBRuntime::mem();
            exec_all(
                &runtime,
                &[
                    &format!("SET CONFIG storage.binary_document_body = {binary}"),
                    "CREATE DOCUMENT papers",
                    "INSERT INTO papers DOCUMENT VALUES ({\"title\":\"Zebra crossing\",\"n\":1})",
                    "INSERT INTO papers DOCUMENT VALUES ({\"n\":2,\"author\":{\"name\":\"Ana\",\"pets\":[\"zebra\",{\"kind\":\"okapi\"}]}})",
                    "INSERT INTO papers DOCUMENT VALUES ({\"n\":3,\"title\":\"horse\"})",
                    "CREATE TABLE cells (details JSON)",
                    "INSERT INTO cells (details) VALUES ({\"deep\":[\"okapi\"]})",
                ],
            );
            let count = |word, col| text(&runtime, word, Some(&[col]), 25).len();
            assert_eq!(count("zebra", "papers"), 2);
            assert_eq!(count("okapi", "papers"), 1);
            assert_eq!(count("okapi", "cells"), 1);
            assert_eq!(count("author", "papers"), 0);
        }
    }
    #[test]
    fn b846_every_search_applies_row_policies_to_documents_saved_as_text() {
        for binary in [true, false] {
            let runtime = RedDBRuntime::mem();
            exec_all(
                &runtime,
                &[
                    &format!("SET CONFIG storage.binary_document_body = {binary}"),
                    "CREATE DOCUMENT papers",
                    "INSERT INTO papers DOCUMENT VALUES ({\"title\":\"zebra\",\"n\":1})",
                    "INSERT INTO papers DOCUMENT VALUES ({\"title\":\"zebra\",\"n\":2})",
                    "ALTER TABLE papers ENABLE ROW LEVEL SECURITY",
                ],
            );
            for (policy, expected) in [
                ("n = 1", 1),
                ("n <> 1", 1),
                ("n IS NULL", 0),
                ("NOT (n = 1)", 1),
                ("n NOT IN (1, 2)", 0),
            ] {
                runtime.exec(&format!("CREATE POLICY own ON papers USING ({policy})"));
                assert_eq!(
                    text(&runtime, "zebra", Some(&["papers"]), 25).len(),
                    expected
                );
                assert_eq!(
                    hybrid_count(&runtime, "zebra", "papers", 10, None),
                    expected
                );
                let ctx = runtime
                    .search_context(SearchContextInput {
                        query: "zebra".into(),
                        collections: owned(Some(&["papers"])),
                        ..Default::default()
                    })
                    .unwrap();
                assert_eq!(ctx.documents.len() + ctx.tables.len(), expected);
                runtime.exec("DROP POLICY own ON papers");
            }
        }
    }
    fn found_names(runtime: &RedDBRuntime, search: &str) -> Vec<String> {
        runtime
            .execute_query(search)
            .expect(search)
            .result
            .records
            .iter()
            .map(|row| {
                let Some(Value::UnsignedInteger(rid)) = row.get("entity_id") else {
                    panic!("{search}: {row:?}");
                };
                runtime
                    .db()
                    .store()
                    .get("words", EntityId::new(*rid))
                    .unwrap()
                    .data
                    .as_row()
                    .and_then(|row| row.get_field("name"))
                    .and_then(Value::as_text)
                    .unwrap()
                    .to_string()
            })
            .collect()
    }
    #[test]
    fn b833_fuzzy_text_search_finds_words_with_wrong_letters() {
        let runtime = RedDBRuntime::mem();
        exec_all(
            &runtime,
            &[
                "CREATE TABLE words (name TEXT)",
                "INSERT INTO words (name) VALUES ('Machine-Learning, part 1'), ('machine tools'), ('hay')",
                "INSERT INTO words (name) VALUES ('machne lerning'), ('cat'), ('Straße'), ('replication')",
            ],
        );
        let fuzzy = |words: &str| {
            found_names(
                &runtime,
                &format!("SEARCH TEXT '{words}' IN words LIMIT 10 FUZZY"),
            )
        };
        assert_eq!(
            fuzzy("machne lerning"),
            [
                "machne lerning",
                "Machine-Learning, part 1",
                "machine tools"
            ]
        );
        assert_eq!(
            found_names(&runtime, "SEARCH TEXT 'machne lerning' IN words LIMIT 10"),
            ["machne lerning"]
        );
        assert_eq!(
            found_names(&runtime, "SEARCH TEXT 'machne' IN words LIMIT 1 FUZZY"),
            ["machne lerning"]
        );
        assert_eq!(fuzzy("tolls"), ["machine tools"]);
        assert!(fuzzy("tollz").is_empty());
        assert_eq!(fuzzy("strase"), ["Straße"]);
        assert_eq!(fuzzy("replikazion"), ["replication"]);
        assert!(fuzzy("replikazjon").is_empty());
        assert!(fuzzy("cut").is_empty());
        assert_eq!(fuzzy("cat"), ["cat", "replication"]);
        assert!(fuzzy("?!").is_empty());
    }
    fn text_in_fields(
        runtime: &RedDBRuntime,
        query: &str,
        collections: Option<&[&str]>,
        fields: &[&str],
    ) -> Result<usize, String> {
        runtime
            .search_text(
                query.into(),
                owned(collections),
                None,
                None,
                owned(Some(fields)),
                Some(25),
                false,
            )
            .map(|found| found.matches.len())
            .map_err(|error| error.to_string())
    }
    #[test]
    fn b834_text_search_looks_only_in_the_named_fields() {
        for binary in [true, false] {
            let runtime = RedDBRuntime::mem();
            exec_all(
                &runtime,
                &[
                    &format!("SET CONFIG storage.binary_document_body = {binary}"),
                    "CREATE TABLE books (title TEXT, notes TEXT, isbn TEXT)",
                    "INSERT INTO books (title, notes) VALUES ('red fox', 'hay')",
                    "INSERT INTO books (title, notes) VALUES ('hay', 'red fox'), ('red', 'fox')",
                    "INSERT INTO papers DOCUMENT VALUES ({\"title\":\"red fox\",\"author\":{\"name\":\"Ana\"}})",
                    "INSERT INTO papers DOCUMENT VALUES ({\"title\":\"Ana\",\"author\":{\"name\":\"Bia\"}})",
                    "INSERT INTO net NODE (label, node_type, title) VALUES ('fox', 'n', 'hay')",
                    "INSERT INTO net NODE (label, node_type, title) VALUES ('hay', 'n', 'fox')",
                ],
            );
            let count = |q, col, fields: &[&str]| text_in_fields(&runtime, q, Some(&[col]), fields);
            assert_eq!(count("fox", "books", &[]), Ok(3));
            assert_eq!(count("fox", "books", &["title"]), Ok(1));
            assert_eq!(count("fox", "books", &["notes"]), Ok(2));
            assert_eq!(count("fox", "books", &["title", "notes"]), Ok(3));
            assert_eq!(count("books", "books", &["title"]), Ok(0));
            assert_eq!(count("ana", "papers", &["title"]), Ok(1));
            assert_eq!(count("ana", "papers", &["author"]), Ok(1));
            assert_eq!(count("ana", "papers", &["author.name"]), Ok(1));
            assert_eq!(count("fox", "net", &["label"]), Ok(1));
            assert_eq!(count("fox", "net", &["title"]), Ok(1));
        }
    }
    #[test]
    fn b834_a_field_that_no_row_has_is_an_error() {
        let runtime = RedDBRuntime::mem();
        exec_all(
            &runtime,
            &[
                "CREATE TABLE books (title TEXT, isbn TEXT)",
                "INSERT INTO books (title) VALUES ('red fox')",
                "CREATE TABLE empty (title TEXT)",
                "CREATE DOCUMENT papers",
            ],
        );
        let count =
            |cols: &[&str], fields: &[&str]| text_in_fields(&runtime, "fox", Some(cols), fields);
        assert!(count(&["books"], &["title", "titel"])
            .unwrap_err()
            .contains("has the field `titel`"));
        assert_eq!(count(&["books"], &["isbn"]), Ok(0));
        assert_eq!(count(&["empty"], &["titel"]), Ok(0));
        assert_eq!(count(&["papers"], &["name"]), Ok(0));
        exec_all(
            &runtime,
            &[
                "INSERT INTO papers DOCUMENT VALUES ({\"name\":\"fox\",\"secret\":\"x\",\"n\":2})",
                "INSERT INTO papers DOCUMENT VALUES ({\"name\":\"fox\",\"n\":1})",
            ],
        );
        assert_eq!(count(&["books", "papers"], &["name"]), Ok(2));
        assert_eq!(count(&["papers"], &["secret"]), Ok(0));
        exec_all(
            &runtime,
            &[
                "CREATE POLICY own ON papers USING (n = 1)",
                "ALTER TABLE papers ENABLE ROW LEVEL SECURITY",
            ],
        );
        assert_eq!(
            count(&["papers"], &["secret"]).unwrap_err(),
            count(&["papers"], &["nothing"])
                .unwrap_err()
                .replace("nothing", "secret")
        );
    }
    #[test]
    fn b344_masked_documents_stay_out_of_a_clients_search() {
        use crate::runtime::masking::tests::{as_user, setup_auth_runtime, setup_documents};
        for binary in [true, false] {
            let (runtime, _auth) = setup_auth_runtime();
            setup_documents(&runtime, binary);
            as_user("analyst", crate::auth::Role::Read, || {
                for word in ["alice", "4111", "Rio"] {
                    assert!(text(&runtime, word, None, 25).is_empty());
                }
            });
        }
    }
    #[test]
    fn b188_text_search_applies_row_policies_to_time_series_rows() {
        let runtime = RedDBRuntime::mem();
        exec_all(
            &runtime,
            &[
                "CREATE TIMESERIES readings",
                "INSERT INTO readings (metric, value, timestamp) VALUES ('needle', 1, 1000)",
                "INSERT INTO readings (metric, value, timestamp) VALUES ('hay', 1, 2000)",
            ],
        );
        let store = runtime.db().store();
        let point = UnifiedEntity::new(
            store.next_entity_id(),
            EntityKind::TimeSeriesPoint(Box::new(crate::storage::TimeSeriesPointKind {
                series: "imported".into(),
                metric: "needle".into(),
            })),
            EntityData::TimeSeries(Box::new(crate::storage::TimeSeriesData {
                metric: "needle".into(),
                timestamp_ns: 3000,
                value: 1.0,
                ..Default::default()
            })),
        );
        store.insert("readings", point).unwrap();
        let found = || text(&runtime, "needle", Some(&["readings"]), None::<usize>).len();
        assert_eq!(found(), 2);
        exec_all(
            &runtime,
            &[
                "CREATE POLICY visible_points ON POINTS OF readings USING (metric = 'needle')",
                "ALTER TABLE readings ENABLE ROW LEVEL SECURITY",
            ],
        );
        assert_eq!(found(), 2);
        exec_all(
            &runtime,
            &[
                "DROP POLICY visible_points ON readings",
                "CREATE POLICY visible_points ON POINTS OF readings USING (metric = 'hay')",
            ],
        );
        assert_eq!(found(), 0);
    }
}
