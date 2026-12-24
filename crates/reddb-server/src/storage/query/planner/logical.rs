use std::collections::BTreeMap;

#[path = "logical_helpers.rs"]
mod logical_helpers;

use crate::storage::query::is_universal_entity_source as is_universal_query_source;
use crate::storage::RedDB;
use reddb_engine::query::runtime::aggregation::has_aggregate_projections;
use reddb_rql::ast::{
    FieldRef, Filter, FusionStrategy, JoinQuery, JoinType, OrderByClause, Projection, QueryExpr,
    TableQuery, VectorSource,
};
use reddb_rql::sql_lowering::{
    effective_graph_filter, effective_graph_projections, effective_join_filter,
    effective_join_projections, effective_path_filter, effective_path_projections,
    effective_vector_filter,
};
use reddb_types::Value;

use super::{AccessPathDecision, CanonicalLogicalNode, CardinalityEstimate, CostEstimator};
use logical_helpers::*;

pub(super) fn logical_plan_node_with_catalog(db: &RedDB, expr: &QueryExpr) -> CanonicalLogicalNode {
    logical_plan_node(db, expr, false)
}

/// The plan to run: the operators of [`logical_plan_node_with_catalog`]. The
/// index and the row estimate that a table shows in `EXPLAIN` do not change how
/// it is read, and finding them takes snapshots of the whole catalog.
pub(super) fn logical_plan_node_to_run(db: &RedDB, expr: &QueryExpr) -> CanonicalLogicalNode {
    logical_plan_node(db, expr, true)
}

fn logical_plan_node(db: &RedDB, expr: &QueryExpr, to_run: bool) -> CanonicalLogicalNode {
    match expr {
        QueryExpr::Explain(explain) => logical_plan_node(db, &explain.inner, to_run),
        QueryExpr::Table(query) if to_run => {
            let rows = base_collection_cardinality(db, query.table.as_str()).rows;
            table_plan_node_over_candidates(db, query, rows as usize)
        }
        QueryExpr::Table(query) => reddb_engine::query::planning::build_table_plan_with_host(
            &NativeTablePlanningHost(db),
            query,
        ),
        QueryExpr::Graph(query) => {
            let mut details = BTreeMap::new();
            let access = graph_access_path_hint(db);
            let estimate = estimate_cardinality(expr);
            let effective_filter = effective_graph_filter(query);
            let effective_projections = effective_graph_projections(query);
            details.insert("access_path".to_string(), access.path.to_string());
            details.insert("access_path_reason".to_string(), access.reason);
            if let Some(warning) = access.warning {
                details.insert("lifecycle_warning".to_string(), warning);
            }
            if let Some(index_hint) = access.index_hint {
                details.insert("index_hint".to_string(), index_hint);
            }
            details.insert("nodes".to_string(), query.pattern.nodes.len().to_string());
            details.insert("edges".to_string(), query.pattern.edges.len().to_string());
            details.insert("filter".to_string(), effective_filter.is_some().to_string());
            details.insert(
                "return_count".to_string(),
                effective_projections.len().to_string(),
            );
            let mut node = CanonicalLogicalNode {
                operator: access.path.to_string(),
                source: None,
                details,
                estimated_rows: estimate.rows,
                estimated_selectivity: estimate.selectivity,
                estimated_confidence: estimate.confidence,
                operator_cost: operator_cost_estimate(access.path, estimate.rows),
                children: Vec::new(),
            };
            if let Some(filter) = &effective_filter {
                node = wrap_unary_plan(
                    "filter",
                    btree_details([("predicate", filter_summary(filter))]),
                    None,
                    node,
                );
            }
            if has_explicit_projection(&effective_projections) {
                node = wrap_unary_plan(
                    "projection",
                    btree_details([("columns", projection_summary(&effective_projections))]),
                    None,
                    node,
                );
            }
            node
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
            details.insert(
                "join_type".to_string(),
                match query.join_type {
                    JoinType::Inner => "inner",
                    JoinType::LeftOuter => "left_outer",
                    JoinType::RightOuter => "right_outer",
                    JoinType::FullOuter => "full_outer",
                    JoinType::Cross => "cross",
                }
                .to_string(),
            );
            details.insert(
                "left_field".to_string(),
                field_ref_canonical_string(left_field),
            );
            details.insert(
                "right_field".to_string(),
                field_ref_canonical_string(right_field),
            );
            details.insert(
                "left_expr_kind".to_string(),
                query_expr_kind(query.left.as_ref()).to_string(),
            );
            details.insert(
                "right_expr_kind".to_string(),
                query_expr_kind(query.right.as_ref()).to_string(),
            );
            details.insert("join_strategy".to_string(), join_strategy.to_string());
            details.insert(
                "join_strategy_reason".to_string(),
                join_strategy_reason(query).to_string(),
            );
            details.insert("filter".to_string(), effective_filter.is_some().to_string());
            details.insert("order_by".to_string(), query.order_by.len().to_string());
            details.insert(
                "limit".to_string(),
                query
                    .limit
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "none".to_string()),
            );
            details.insert(
                "offset".to_string(),
                query
                    .offset
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "none".to_string()),
            );
            details.insert(
                "return_count".to_string(),
                effective_projections.len().to_string(),
            );
            let mut node = CanonicalLogicalNode {
                operator: "join".to_string(),
                source: None,
                details,
                estimated_rows: estimate.rows,
                estimated_selectivity: estimate.selectivity,
                estimated_confidence: estimate.confidence,
                operator_cost: operator_cost_estimate("join", estimate.rows),
                children: vec![
                    logical_plan_node(db, query.left.as_ref(), to_run),
                    logical_plan_node(db, query.right.as_ref(), to_run),
                ],
            };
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
                    btree_details([(
                        "offset",
                        query
                            .offset
                            .map(|value| value.to_string())
                            .unwrap_or_else(|| "none".to_string()),
                    )]),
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
                    btree_details([(
                        "limit",
                        query
                            .limit
                            .map(|value| value.to_string())
                            .unwrap_or_else(|| "none".to_string()),
                    )]),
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
            let estimate = estimate_cardinality(expr);
            let effective_filter = effective_path_filter(query);
            let effective_projections = effective_path_projections(query);
            details.insert("access_path".to_string(), access.path.to_string());
            details.insert("access_path_reason".to_string(), access.reason);
            if let Some(warning) = access.warning {
                details.insert("lifecycle_warning".to_string(), warning);
            }
            if let Some(index_hint) = access.index_hint {
                details.insert("index_hint".to_string(), index_hint);
            }
            details.insert("max_length".to_string(), query.max_length.to_string());
            details.insert("via_count".to_string(), query.via.len().to_string());
            details.insert("filter".to_string(), effective_filter.is_some().to_string());
            details.insert(
                "return_count".to_string(),
                effective_projections.len().to_string(),
            );
            let mut node = CanonicalLogicalNode {
                operator: access.path.to_string(),
                source: None,
                details,
                estimated_rows: estimate.rows,
                estimated_selectivity: estimate.selectivity,
                estimated_confidence: estimate.confidence,
                operator_cost: operator_cost_estimate(access.path, estimate.rows),
                children: Vec::new(),
            };
            if let Some(filter) = &effective_filter {
                node = wrap_unary_plan(
                    "filter",
                    btree_details([("predicate", filter_summary(filter))]),
                    None,
                    node,
                );
            }
            if has_explicit_projection(&effective_projections) {
                node = wrap_unary_plan(
                    "projection",
                    btree_details([("columns", projection_summary(&effective_projections))]),
                    None,
                    node,
                );
            }
            node
        }
        QueryExpr::Vector(query) => {
            let mut details = BTreeMap::new();
            let access = vector_access_path_hint(db, query);
            let scan_estimate = base_collection_cardinality(db, query.collection.as_str());
            let effective_filter = effective_vector_filter(query);
            details.insert("access_path".to_string(), access.path.to_string());
            details.insert("access_path_reason".to_string(), access.reason);
            if let Some(warning) = access.warning {
                details.insert("lifecycle_warning".to_string(), warning);
            }
            if let Some(index_hint) = access.index_hint {
                details.insert("index_hint".to_string(), index_hint);
            }
            details.insert("k".to_string(), query.k.to_string());
            details.insert("filter".to_string(), effective_filter.is_some().to_string());
            details.insert(
                "metric".to_string(),
                query
                    .metric
                    .map(|metric| format!("{metric:?}"))
                    .unwrap_or_else(|| "default".to_string()),
            );
            details.insert(
                "threshold".to_string(),
                query
                    .threshold
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "none".to_string()),
            );
            details.insert(
                "vector_source".to_string(),
                match &query.query_vector {
                    VectorSource::Literal(values) => format!("literal({})", values.len()),
                    VectorSource::Text(_) => "text".to_string(),
                    VectorSource::Reference {
                        collection,
                        vector_id,
                    } => {
                        format!("reference({collection}:{vector_id})")
                    }
                    VectorSource::Subquery(_) => "subquery".to_string(),
                },
            );
            let mut children = Vec::new();
            if let VectorSource::Subquery(expr) = &query.query_vector {
                children.push(logical_plan_node_with_catalog(db, expr.as_ref()));
            }
            let mut node = CanonicalLogicalNode {
                operator: access.path.to_string(),
                source: Some(query.collection.clone()),
                details,
                estimated_rows: scan_estimate.rows,
                estimated_selectivity: scan_estimate.selectivity,
                estimated_confidence: scan_estimate.confidence,
                operator_cost: operator_cost_estimate(access.path, scan_estimate.rows),
                children,
            };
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
                    btree_details([(
                        "threshold",
                        query
                            .threshold
                            .map(|value| value.to_string())
                            .unwrap_or_else(|| "none".to_string()),
                    )]),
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
            let mut details = BTreeMap::new();
            let estimate = estimate_cardinality(expr);
            details.insert(
                "fusion".to_string(),
                match &query.fusion {
                    FusionStrategy::Rerank { weight } => format!("rerank({weight})"),
                    FusionStrategy::FilterThenSearch => "filter_then_search".to_string(),
                    FusionStrategy::SearchThenFilter => "search_then_filter".to_string(),
                    FusionStrategy::RRF { k } => format!("rrf({k})"),
                    FusionStrategy::Intersection => "intersection".to_string(),
                    FusionStrategy::Union {
                        structured_weight,
                        vector_weight,
                    } => format!("union({structured_weight},{vector_weight})"),
                },
            );
            details.insert(
                "limit".to_string(),
                query
                    .limit
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "none".to_string()),
            );
            let node = CanonicalLogicalNode {
                operator: "hybrid_fusion".to_string(),
                source: None,
                details,
                estimated_rows: estimate.rows,
                estimated_selectivity: estimate.selectivity,
                estimated_confidence: estimate.confidence,
                operator_cost: operator_cost_estimate("hybrid_fusion", estimate.rows),
                children: vec![
                    logical_plan_node_with_catalog(db, query.structured.as_ref()),
                    logical_plan_node_with_catalog(db, &QueryExpr::Vector(query.vector.clone())),
                ],
            };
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
        QueryExpr::Insert(_)
        | QueryExpr::Update(_)
        | QueryExpr::Delete(_)
        | QueryExpr::Function(_)
        | QueryExpr::CreateTable(_)
        | QueryExpr::CreateCollection(_)
        | QueryExpr::CreateVector(_)
        | QueryExpr::DropTable(_)
        | QueryExpr::DropGraph(_)
        | QueryExpr::DropVector(_)
        | QueryExpr::DropDocument(_)
        | QueryExpr::DropKv(_)
        | QueryExpr::DropCollection(_)
        | QueryExpr::Truncate(_)
        | QueryExpr::AlterTable(_)
        | QueryExpr::CreateVcsRef(_)
        | QueryExpr::DropVcsRef(_)
        | QueryExpr::ForkStore(_)
        | QueryExpr::PromoteFork(_)
        | QueryExpr::DropFork(_)
        | QueryExpr::VcsCommand(_)
        | QueryExpr::GraphCommand(_)
        | QueryExpr::SearchCommand(_)
        | QueryExpr::CreateIndex(_)
        | QueryExpr::DropIndex(_)
        | QueryExpr::ProbabilisticCommand(_)
        | QueryExpr::Ask(_)
        | QueryExpr::SetConfig { .. }
        | QueryExpr::ShowConfig { .. }
        | QueryExpr::Scrub { .. }
        | QueryExpr::SetSecret { .. }
        | QueryExpr::DeleteSecret { .. }
        | QueryExpr::SetKv { .. }
        | QueryExpr::DeleteKv { .. }
        | QueryExpr::ShowSecrets { .. }
        | QueryExpr::SetTenant(_)
        | QueryExpr::ShowTenant
        | QueryExpr::CreateTimeSeries(_)
        | QueryExpr::DropTimeSeries(_)
        | QueryExpr::CreateQueue(_)
        | QueryExpr::AlterQueue(_)
        | QueryExpr::DropQueue(_)
        | QueryExpr::QueueSelect(_)
        | QueryExpr::QueueCommand(_)
        | QueryExpr::KvCommand(_)
        | QueryExpr::ConfigCommand(_)
        | QueryExpr::CreateTree(_)
        | QueryExpr::DropTree(_)
        | QueryExpr::TreeCommand(_)
        | QueryExpr::ExplainAlter(_)
        | QueryExpr::TransactionControl(_)
        | QueryExpr::MaintenanceCommand(_)
        | QueryExpr::CreateSchema(_)
        | QueryExpr::DropSchema(_)
        | QueryExpr::CreateSequence(_)
        | QueryExpr::DropSequence(_)
        | QueryExpr::CopyFrom(_)
        | QueryExpr::CreateView(_)
        | QueryExpr::DropView(_)
        | QueryExpr::RefreshMaterializedView(_)
        | QueryExpr::CreatePolicy(_)
        | QueryExpr::DropPolicy(_)
        | QueryExpr::CreateServer(_)
        | QueryExpr::DropServer(_)
        | QueryExpr::CreateForeignTable(_)
        | QueryExpr::DropForeignTable(_)
        | QueryExpr::Grant(_)
        | QueryExpr::Revoke(_)
        | QueryExpr::AlterUser(_)
        | QueryExpr::CreateUser(_)
        | QueryExpr::CreateMetric(_)
        | QueryExpr::AlterMetric(_)
        | QueryExpr::CreateSlo(_)
        | QueryExpr::CreateIamPolicy { .. }
        | QueryExpr::DropIamPolicy { .. }
        | QueryExpr::AttachPolicy { .. }
        | QueryExpr::DetachPolicy { .. }
        | QueryExpr::ShowPolicies { .. }
        | QueryExpr::ShowEffectivePermissions { .. }
        | QueryExpr::RankOf(_)
        | QueryExpr::ApproxRankOf(_)
        | QueryExpr::RankRange(_)
        | QueryExpr::SimulatePolicy { .. }
        | QueryExpr::LintPolicy { .. }
        | QueryExpr::MigratePolicyMode { .. }
        | QueryExpr::CreateMigration(_)
        | QueryExpr::ApplyMigration(_)
        | QueryExpr::RollbackMigration(_)
        | QueryExpr::ExplainMigration(_)
        | QueryExpr::EventsBackfill(_)
        | QueryExpr::EventsBackfillStatus { .. } => {
            let mut details = BTreeMap::new();
            details.insert("type".to_string(), "dml_ddl".to_string());
            CanonicalLogicalNode {
                operator: "dml_ddl".to_string(),
                source: None,
                details,
                estimated_rows: 0.0,
                estimated_selectivity: 1.0,
                estimated_confidence: 1.0,
                operator_cost: 1.0,
                children: Vec::new(),
            }
        }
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
