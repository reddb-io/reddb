use std::collections::BTreeMap;

#[path = "logical_helpers.rs"]
mod logical_helpers;

use crate::storage::RedDB;
use reddb_engine::query::runtime::aggregation::has_aggregate_projections;
use reddb_rql::ast::{
    Filter, FusionStrategy, JoinType, Projection, QueryExpr, TableQuery, VectorSource,
};
use reddb_rql::sql_lowering::{
    effective_graph_filter, effective_graph_projections, effective_join_filter,
    effective_join_projections, effective_path_filter, effective_path_projections,
    effective_vector_filter,
};

use super::{AccessPathDecision, CanonicalLogicalNode, CardinalityEstimate};
pub(crate) use logical_helpers::query_expr_kind;
use logical_helpers::*;

fn opt_to_string<T: ToString>(value: Option<T>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "none".to_string())
}

fn insert_access_details(details: &mut BTreeMap<String, String>, access: AccessPathDecision) {
    details.insert("access_path".to_string(), access.path.to_string());
    details.insert("access_path_reason".to_string(), access.reason);
    if let Some(warning) = access.warning {
        details.insert("lifecycle_warning".to_string(), warning);
    }
    if let Some(index_hint) = access.index_hint {
        details.insert("index_hint".to_string(), index_hint);
    }
}

fn make_plan_node(
    operator: &str,
    source: Option<String>,
    details: BTreeMap<String, String>,
    estimate: CardinalityEstimate,
    children: Vec<CanonicalLogicalNode>,
) -> CanonicalLogicalNode {
    CanonicalLogicalNode {
        operator: operator.to_string(),
        source,
        details,
        estimated_rows: estimate.rows,
        estimated_selectivity: estimate.selectivity,
        estimated_confidence: estimate.confidence,
        operator_cost: operator_cost_estimate(operator, estimate.rows),
        children,
    }
}

fn wrap_filter_and_projection(
    mut node: CanonicalLogicalNode,
    filter: Option<&Filter>,
    projections: &[Projection],
) -> CanonicalLogicalNode {
    if let Some(filter) = filter {
        node = wrap_unary_plan(
            "filter",
            btree_details([("predicate", filter_summary(filter))]),
            None,
            node,
        );
    }
    if has_explicit_projection(projections) {
        node = wrap_unary_plan(
            "projection",
            btree_details([("columns", projection_summary(projections))]),
            None,
            node,
        );
    }
    node
}

pub(super) fn logical_plan_node_with_catalog(db: &RedDB, expr: &QueryExpr) -> CanonicalLogicalNode {
    match expr {
        QueryExpr::Explain(explain) => logical_plan_node_with_catalog(db, &explain.inner),
        QueryExpr::Table(query) => reddb_engine::query::planning::build_table_plan_with_host(
            &NativeTablePlanningHost(db),
            query,
        ),
        QueryExpr::Graph(query) => {
            let mut details = BTreeMap::new();
            let access = graph_access_path_hint(db);
            let operator = access.path;
            let estimate = estimate_cardinality(expr);
            let effective_filter = effective_graph_filter(query);
            let effective_projections = effective_graph_projections(query);
            insert_access_details(&mut details, access);
            details.insert("nodes".to_string(), query.pattern.nodes.len().to_string());
            details.insert("edges".to_string(), query.pattern.edges.len().to_string());
            details.insert("filter".to_string(), effective_filter.is_some().to_string());
            details.insert(
                "return_count".to_string(),
                effective_projections.len().to_string(),
            );
            let node = make_plan_node(operator, None, details, estimate, Vec::new());
            wrap_filter_and_projection(node, effective_filter.as_ref(), &effective_projections)
        }
        QueryExpr::Join(query) => {
            let mut details = BTreeMap::new();
            let estimate = estimate_cardinality(expr);
            let effective_projections = effective_join_projections(query);
            let grouped = !query.group_by.is_empty();
            let aggregate = grouped
                || query.having.is_some()
                || has_aggregate_projections(&effective_projections);
            let effective_filter = effective_join_filter(query);
            let join_strategy = join_strategy_hint(query);
            let (left_field, right_field) = canonical_join_fields(query);
            let join_type = match query.join_type {
                JoinType::Inner => "inner",
                JoinType::LeftOuter => "left_outer",
                JoinType::RightOuter => "right_outer",
                JoinType::FullOuter => "full_outer",
                JoinType::Cross => "cross",
            };
            details.extend(btree_details([
                ("join_type", join_type.to_string()),
                ("left_field", field_ref_canonical_string(left_field)),
                ("right_field", field_ref_canonical_string(right_field)),
                (
                    "left_expr_kind",
                    query_expr_kind(query.left.as_ref()).to_string(),
                ),
                (
                    "right_expr_kind",
                    query_expr_kind(query.right.as_ref()).to_string(),
                ),
                ("join_strategy", join_strategy.to_string()),
                (
                    "join_strategy_reason",
                    join_strategy_reason(query).to_string(),
                ),
                ("filter", effective_filter.is_some().to_string()),
                ("order_by", query.order_by.len().to_string()),
                ("limit", opt_to_string(query.limit)),
                ("offset", opt_to_string(query.offset)),
                ("return_count", effective_projections.len().to_string()),
            ]));
            let mut node = make_plan_node(
                "join",
                None,
                details,
                estimate,
                vec![
                    logical_plan_node_with_catalog(db, query.left.as_ref()),
                    logical_plan_node_with_catalog(db, query.right.as_ref()),
                ],
            );
            if let Some(filter) = effective_filter.as_ref() {
                node = wrap_unary_plan(
                    "filter",
                    btree_details([("predicate", filter_summary(filter))]),
                    None,
                    node,
                );
            }
            if aggregate {
                node = wrap_unary_plan(
                    "join_aggregate",
                    btree_details([
                        ("columns", projection_summary(&effective_projections)),
                        (
                            "group_by",
                            query
                                .group_by
                                .iter()
                                .map(field_ref_canonical_string)
                                .collect::<Vec<_>>()
                                .join(", "),
                        ),
                        ("order_by", order_by_summary(&query.order_by)),
                        ("having", query.having.is_some().to_string()),
                    ]),
                    (!grouped).then(|| CardinalityEstimate::new(1.0, 1.0)),
                    node,
                );
            }
            if !grouped && (!query.order_by.is_empty() || requires_implicit_entity_sort_join(query))
            {
                node = wrap_unary_plan(
                    if uses_document_path_join_sort(query) {
                        "document_sort"
                    } else if requires_implicit_entity_sort_join(query) {
                        "entity_sort"
                    } else {
                        "sort"
                    },
                    btree_details([(
                        "keys",
                        if query.order_by.is_empty() && requires_implicit_entity_sort_join(query) {
                            "_score desc, _entity_id asc".to_string()
                        } else {
                            order_by_summary(&query.order_by)
                        },
                    )]),
                    None,
                    node,
                );
            }
            if query.offset.is_some() {
                let offset_estimate = offset_cardinality(
                    node.estimated_rows,
                    node.estimated_selectivity,
                    node.estimated_confidence,
                    query.offset,
                );
                node = wrap_unary_plan(
                    "offset",
                    btree_details([("offset", opt_to_string(query.offset))]),
                    Some(offset_estimate),
                    node,
                );
            }
            if query.limit.is_some() {
                let limit_estimate = limit_cardinality(
                    node.estimated_rows,
                    node.estimated_selectivity,
                    node.estimated_confidence,
                    query.limit,
                );
                node = wrap_unary_plan(
                    "limit",
                    btree_details([("limit", opt_to_string(query.limit))]),
                    Some(limit_estimate),
                    node,
                );
            }
            if !aggregate && has_explicit_projection(&effective_projections) {
                node = wrap_unary_plan(
                    "projection",
                    btree_details([("columns", projection_summary(&effective_projections))]),
                    None,
                    node,
                );
            }
            node
        }
        QueryExpr::Path(query) => {
            let mut details = BTreeMap::new();
            let access = graph_access_path_hint(db);
            let operator = access.path;
            let estimate = estimate_cardinality(expr);
            let effective_filter = effective_path_filter(query);
            let effective_projections = effective_path_projections(query);
            insert_access_details(&mut details, access);
            details.insert("max_length".to_string(), query.max_length.to_string());
            details.insert("via_count".to_string(), query.via.len().to_string());
            details.insert("filter".to_string(), effective_filter.is_some().to_string());
            details.insert(
                "return_count".to_string(),
                effective_projections.len().to_string(),
            );
            let node = make_plan_node(operator, None, details, estimate, Vec::new());
            wrap_filter_and_projection(node, effective_filter.as_ref(), &effective_projections)
        }
        QueryExpr::Vector(query) => {
            let mut details = BTreeMap::new();
            let access = vector_access_path_hint(db, query);
            let operator = access.path;
            let scan_estimate = base_collection_cardinality(db, query.collection.as_str());
            let effective_filter = effective_vector_filter(query);
            insert_access_details(&mut details, access);
            details.insert("k".to_string(), query.k.to_string());
            details.insert("filter".to_string(), effective_filter.is_some().to_string());
            details.insert(
                "metric".to_string(),
                query
                    .metric
                    .map(|metric| format!("{metric:?}"))
                    .unwrap_or_else(|| "default".to_string()),
            );
            details.insert("threshold".to_string(), opt_to_string(query.threshold));
            details.insert(
                "vector_source".to_string(),
                match &query.query_vector {
                    VectorSource::Literal(values) => format!("literal({})", values.len()),
                    VectorSource::Text(_) => "text".to_string(),
                    VectorSource::Reference {
                        collection,
                        vector_id,
                    } => format!("reference({collection}:{vector_id})"),
                    VectorSource::Subquery(_) => "subquery".to_string(),
                },
            );
            let mut children = Vec::new();
            if let VectorSource::Subquery(expr) = &query.query_vector {
                children.push(logical_plan_node_with_catalog(db, expr.as_ref()));
            }
            let mut node = make_plan_node(
                operator,
                Some(query.collection.clone()),
                details,
                scan_estimate,
                children,
            );
            if effective_filter.is_some() {
                let estimate = heuristic_selectivity(&node, 0.5, 0.75);
                node = wrap_unary_plan(
                    "metadata_filter",
                    btree_details([("predicate", "present".to_string())]),
                    Some(estimate),
                    node,
                );
            }
            if query.threshold.is_some() {
                let estimate = heuristic_selectivity(&node, 0.5, 0.8);
                node = wrap_unary_plan(
                    "similarity_threshold",
                    btree_details([("threshold", opt_to_string(query.threshold))]),
                    Some(estimate),
                    node,
                );
            }
            let topk_estimate = limit_cardinality(
                node.estimated_rows,
                node.estimated_selectivity,
                node.estimated_confidence,
                Some(query.k as u64),
            );
            node = wrap_unary_plan(
                "topk",
                btree_details([("k", query.k.to_string())]),
                Some(topk_estimate),
                node,
            );
            if query.include_vectors || query.include_metadata {
                node = wrap_unary_plan(
                    "projection",
                    btree_details([
                        ("include_vectors", query.include_vectors.to_string()),
                        ("include_metadata", query.include_metadata.to_string()),
                    ]),
                    None,
                    node,
                );
            }
            node
        }
        QueryExpr::Hybrid(query) => {
            let estimate = estimate_cardinality(expr);
            let fusion = match &query.fusion {
                FusionStrategy::Rerank { weight } => format!("rerank({weight})"),
                FusionStrategy::FilterThenSearch => "filter_then_search".to_string(),
                FusionStrategy::SearchThenFilter => "search_then_filter".to_string(),
                FusionStrategy::RRF { k } => format!("rrf({k})"),
                FusionStrategy::Intersection => "intersection".to_string(),
                FusionStrategy::Union {
                    structured_weight,
                    vector_weight,
                } => format!("union({structured_weight},{vector_weight})"),
            };
            let details = btree_details([
                ("fusion", fusion),
                ("limit", opt_to_string(query.limit)),
            ]);
            let node = make_plan_node(
                "hybrid_fusion",
                None,
                details,
                estimate.clone(),
                vec![
                    logical_plan_node_with_catalog(db, query.structured.as_ref()),
                    logical_plan_node_with_catalog(db, &QueryExpr::Vector(query.vector.clone())),
                ],
            );
            if is_universal_query_expr(query.structured.as_ref()) {
                let mut node = wrap_unary_plan(
                    "entity_search",
                    btree_details([
                        ("search_mode", "hybrid".to_string()),
                        ("universal", "true".to_string()),
                        ("ranking_mode", hybrid_ranking_mode(&query.fusion)),
                    ]),
                    Some(estimate),
                    node,
                );
                if let Some(limit) = query.limit {
                    let topk_estimate = limit_cardinality(
                        node.estimated_rows,
                        node.estimated_selectivity,
                        node.estimated_confidence,
                        Some(limit as u64),
                    );
                    node = wrap_unary_plan(
                        "entity_topk",
                        btree_details([
                            ("k", limit.to_string()),
                            ("ranking_mode", hybrid_ranking_mode(&query.fusion)),
                        ]),
                        Some(topk_estimate),
                        node,
                    );
                }
                node
            } else {
                node
            }
        }
        // DML/DDL statements produce a simple passthrough plan node
        _ => CanonicalLogicalNode {
            operator: "dml_ddl".to_string(),
            source: None,
            details: btree_details([("type", "dml_ddl".to_string())]),
            estimated_rows: 0.0,
            estimated_selectivity: 1.0,
            estimated_confidence: 1.0,
            operator_cost: 1.0,
            children: Vec::new(),
        },
    }
}

struct NativeTablePlanningHost<'a>(&'a RedDB);
impl reddb_engine::query::planning::TablePlanningHost for NativeTablePlanningHost<'_> {
    fn access_path(&self, query: &TableQuery) -> AccessPathDecision {
        table_access_path_hint(self.0, query)
    }
    fn scan_cardinality(
        &self,
        query: &TableQuery,
        access: &AccessPathDecision,
    ) -> CardinalityEstimate {
        if is_universal_entity_source(query.table.as_str()) {
            universal_entity_cardinality(self.0)
        } else if access.path == "document_path_index_seek" {
            document_index_cardinality(self.0, query.table.as_str())
        } else if access.path == "index_seek"
            && reddb_rql::sql_lowering::effective_table_filter(query).is_some()
        {
            // A seek yields the predicate's candidates, not the collection (#2895).
            table_filtered_cardinality(self.0, query)
        } else {
            base_collection_cardinality(self.0, query.table.as_str())
        }
    }
    fn uses_document_path_filter(&self, query: &TableQuery) -> bool {
        uses_document_path_filter(self.0, query)
    }
    fn filter_cardinality(&self, query: &TableQuery, document_path: bool) -> CardinalityEstimate {
        if document_path {
            document_filtered_cardinality(self.0, query)
        } else {
            table_filtered_cardinality(self.0, query)
        }
    }
    fn is_document_projection(&self, query: &TableQuery) -> bool {
        is_document_projection(self.0, query)
    }
}

/// The canonical table operators for a read whose rows are a known set of
/// index candidates (#3074). Execution follows only the operators, which are
/// the ones [`NativeTablePlanningHost`] yields for the same query; the
/// catalog-wide access path and statistics, which walk every resident entity,
/// are not consulted.
pub(super) fn table_plan_node_over_candidates(
    db: &RedDB,
    query: &TableQuery,
    candidates: usize,
) -> CanonicalLogicalNode {
    reddb_engine::query::planning::build_table_plan_with_host(
        &CandidateTablePlanningHost {
            db,
            rows: candidates as f64,
        },
        query,
    )
}

struct CandidateTablePlanningHost<'a> {
    db: &'a RedDB,
    rows: f64,
}
impl CandidateTablePlanningHost<'_> {
    fn estimate(&self) -> CardinalityEstimate {
        CardinalityEstimate {
            rows: self.rows,
            selectivity: 1.0,
            confidence: 1.0,
        }
    }
}
impl reddb_engine::query::planning::TablePlanningHost for CandidateTablePlanningHost<'_> {
    fn access_path(&self, _query: &TableQuery) -> AccessPathDecision {
        AccessPathDecision {
            path: "index_seek",
            index_hint: None,
            reason: "index candidates name the rows".to_string(),
            warning: None,
        }
    }
    fn scan_cardinality(
        &self,
        _query: &TableQuery,
        _access: &AccessPathDecision,
    ) -> CardinalityEstimate {
        self.estimate()
    }
    fn uses_document_path_filter(&self, query: &TableQuery) -> bool {
        uses_document_path_filter(self.db, query)
    }
    fn filter_cardinality(&self, _query: &TableQuery, _document_path: bool) -> CardinalityEstimate {
        self.estimate()
    }
    fn is_document_projection(&self, query: &TableQuery) -> bool {
        is_document_projection(self.db, query)
    }
}
