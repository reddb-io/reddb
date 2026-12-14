use std::sync::Arc;

use crate::storage::query::is_universal_entity_source as is_universal_query_source;
use crate::storage::query::planner::stats_provider::CatalogStatsProvider;
use crate::storage::RedDB;
use reddb_rql::ast::{
    Expr, FieldRef, Filter, FusionStrategy, JoinQuery, Projection, QueryExpr, TableQuery,
};
use reddb_rql::sql_lowering::{effective_table_filter, effective_table_projections};

use super::{AccessPathDecision, CanonicalLogicalNode, CardinalityEstimate, CostEstimator};
pub(crate) use reddb_engine::query::planning::helpers::{
    btree_details, field_ref_uses_document_path, filter_summary, has_explicit_projection,
    limit_cardinality, offset_cardinality, operator_cost_estimate, order_by_summary,
    projection_summary, wrap_unary_plan,
};

pub(crate) fn estimate_cardinality(expr: &QueryExpr) -> CardinalityEstimate {
    CostEstimator::new().estimate_cardinality(expr)
}

pub(crate) fn base_collection_cardinality(db: &RedDB, collection: &str) -> CardinalityEstimate {
    // Cardinality needs the live counter, not a catalog cross-reference scan
    // that clones every entity in every collection. Both use the same counter.
    let rows = db
        .store()
        .get_collection(collection)
        .map(|manager| manager.count() as f64)
        .unwrap_or(1000.0);
    CardinalityEstimate {
        rows,
        selectivity: 1.0,
        confidence: 0.85,
    }
}

pub(crate) fn universal_entity_cardinality(db: &RedDB) -> CardinalityEstimate {
    CardinalityEstimate {
        rows: db.catalog_snapshot().total_entities as f64,
        selectivity: 1.0,
        confidence: 0.7,
    }
}

pub(crate) fn table_filtered_cardinality(db: &RedDB, query: &TableQuery) -> CardinalityEstimate {
    let provider = Arc::new(CatalogStatsProvider::from_db(db));
    let mut filtered = query.clone();
    filtered.limit = None;
    filtered.offset = None;
    CostEstimator::with_stats(provider).estimate_cardinality(&QueryExpr::Table(filtered))
}

pub(crate) fn document_index_cardinality(db: &RedDB, collection: &str) -> CardinalityEstimate {
    let base = base_collection_cardinality(db, collection);
    CardinalityEstimate {
        rows: (base.rows * 0.35).max(1.0),
        selectivity: (base.selectivity * 0.35).min(1.0),
        confidence: (base.confidence * 0.95).min(0.98),
    }
}

pub(crate) fn document_filtered_cardinality(db: &RedDB, query: &TableQuery) -> CardinalityEstimate {
    let provider = Arc::new(CatalogStatsProvider::from_db(db));
    let mut filtered = query.clone();
    filtered.limit = None;
    filtered.offset = None;
    let estimate =
        CostEstimator::with_stats(provider).estimate_cardinality(&QueryExpr::Table(filtered));
    CardinalityEstimate {
        rows: (estimate.rows * 0.5).max(1.0),
        selectivity: (estimate.selectivity * 0.5).min(1.0),
        confidence: (estimate.confidence * 0.95).min(0.98),
    }
}

pub(crate) fn heuristic_selectivity(
    node: &CanonicalLogicalNode,
    factor: f64,
    confidence_factor: f64,
) -> CardinalityEstimate {
    CardinalityEstimate {
        rows: (node.estimated_rows * factor).max(1.0),
        selectivity: node.estimated_selectivity * factor,
        confidence: node.estimated_confidence * confidence_factor,
    }
}

pub(crate) fn table_access_path_hint(db: &RedDB, query: &TableQuery) -> AccessPathDecision {
    let collection = query.table.as_str();
    let all_indexes = db.index_statuses();
    let mut indexes = all_indexes
        .clone()
        .into_iter()
        .filter(|status| {
            status.collection.as_deref() == Some(collection)
                && status.declared
                && status.operational
                && status.enabled
        })
        .collect::<Vec<_>>();
    indexes.sort_by(|left, right| left.kind.cmp(&right.kind).then(left.name.cmp(&right.name)));

    if effective_table_filter(query).is_some() && is_document_like_collection(db, collection) {
        if let Some(index) = indexes
            .iter()
            .find(|status| status.kind == "document.pathvalue")
        {
            return AccessPathDecision {
                path: "document_path_index_seek",
                index_hint: Some(index.name.clone()),
                reason: "document path/value index is declared, operational, and enabled"
                    .to_string(),
                warning: None,
            };
        }
    }

    if let Some(index) = indexes
        .iter()
        .find(|status| status.kind == "btree" || status.kind == "text.fulltext")
    {
        return AccessPathDecision {
            path: "index_seek",
            index_hint: Some(index.name.clone()),
            reason: "structured or lexical index is declared, operational, and enabled".to_string(),
            warning: None,
        };
    }

    let warning = all_indexes
        .into_iter()
        .find(|status| status.collection.as_deref() == Some(collection))
        .and_then(index_lifecycle_warning);

    AccessPathDecision {
        path: "table_scan",
        index_hint: None,
        reason: "no usable declared operational index was available".to_string(),
        warning,
    }
}

pub(crate) fn uses_document_path_filter(db: &RedDB, query: &TableQuery) -> bool {
    effective_table_filter(query)
        .as_ref()
        .is_some_and(|filter| filter_uses_document_path(filter, query))
        || (effective_table_filter(query).is_some()
            && !is_universal_entity_source(query.table.as_str())
            && is_document_like_collection(db, query.table.as_str())
            && db.index_statuses().into_iter().any(|status| {
                status.collection.as_deref() == Some(query.table.as_str())
                    && status.kind == "document.pathvalue"
                    && status.declared
                    && status.operational
                    && status.enabled
            }))
}

pub(crate) fn is_document_projection(db: &RedDB, query: &TableQuery) -> bool {
    let projections = effective_table_projections(query);
    has_explicit_projection(&projections)
        && (projections
            .iter()
            .any(|projection| projection_uses_document_path(projection, query))
            || (!is_universal_entity_source(query.table.as_str())
                && is_document_like_collection(db, query.table.as_str())))
}

pub(crate) fn uses_document_path_join_sort(query: &JoinQuery) -> bool {
    query
        .order_by
        .iter()
        .any(|clause| join_field_ref_uses_document_path(&clause.field, query))
}

pub(crate) fn requires_implicit_entity_sort_join(query: &JoinQuery) -> bool {
    let left_universal = match query.left.as_ref() {
        QueryExpr::Table(left) => is_universal_query_source(left.table.as_str()),
        _ => false,
    };
    let right_universal = match query.right.as_ref() {
        QueryExpr::Table(right) => is_universal_query_source(right.table.as_str()),
        _ => false,
    };
    (left_universal || right_universal)
        && query.order_by.is_empty()
        && (query.limit.is_some() || query.offset.is_some())
}

pub(crate) fn filter_uses_document_path(filter: &Filter, query: &TableQuery) -> bool {
    match filter {
        Filter::Compare { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => field_ref_uses_document_path(field, query),
        Filter::CompareFields { left, right, .. } => {
            field_ref_uses_document_path(left, query) || field_ref_uses_document_path(right, query)
        }
        Filter::CompareExpr { lhs, rhs, .. } => {
            // Walk both operand Expr trees for a column reference that
            // actually traverses a document path (dotted name or a
            // foreign-table qualifier). A predicate that touches only
            // flat columns and scalars — e.g. the auto tenant-iso
            // policy `col = CURRENT_TENANT()` — must NOT be routed to
            // the document-path filter, whose per-row evaluator gates
            // on `runtime_record_has_document_capability` and so drops
            // every plain table row before the predicate runs.
            expr_uses_document_path(lhs, query) || expr_uses_document_path(rhs, query)
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            filter_uses_document_path(left, query) || filter_uses_document_path(right, query)
        }
        Filter::Not(inner) => filter_uses_document_path(inner, query),
    }
}

pub(crate) fn projection_uses_document_path(projection: &Projection, query: &TableQuery) -> bool {
    match projection {
        Projection::Column(name) | Projection::Alias(name, _) => {
            name.split_once('.').is_some_and(|(head, tail)| {
                tail.contains('.') || (head != query.table && query.alias.as_deref() != Some(head))
            })
        }
        Projection::Field(field, _) => field_ref_uses_document_path(field, query),
        Projection::Expression(filter, _) => filter_uses_document_path(filter, query),
        Projection::Function(_, _) | Projection::All => false,
        Projection::Window { .. } => false,
    }
}

/// Does any column reference inside this expression traverse a document
/// path (a dotted column name or a foreign-table qualifier)? Used to
/// decide whether a `Filter::CompareExpr` predicate needs the
/// document-path filter executor. Flat-column / scalar predicates
/// return `false` so they take the regular filter path. Opaque
/// sub-expressions the planner can't introspect cheaply (correlated
/// subqueries, window calls) stay conservative and return `true`.
pub(crate) fn expr_uses_document_path(expr: &Expr, query: &TableQuery) -> bool {
    match expr {
        Expr::Literal { .. } | Expr::Parameter { .. } => false,
        Expr::Column { field, .. } => field_ref_uses_document_path(field, query),
        Expr::BinaryOp { lhs, rhs, .. } => {
            expr_uses_document_path(lhs, query) || expr_uses_document_path(rhs, query)
        }
        Expr::UnaryOp { operand, .. } => expr_uses_document_path(operand, query),
        Expr::Cast { inner, .. } => expr_uses_document_path(inner, query),
        Expr::FunctionCall { args, .. } => args.iter().any(|a| expr_uses_document_path(a, query)),
        Expr::Case {
            branches, else_, ..
        } => {
            branches.iter().any(|(cond, val)| {
                expr_uses_document_path(cond, query) || expr_uses_document_path(val, query)
            }) || else_
                .as_ref()
                .is_some_and(|e| expr_uses_document_path(e, query))
        }
        Expr::IsNull { operand, .. } => expr_uses_document_path(operand, query),
        Expr::InList { target, values, .. } => {
            expr_uses_document_path(target, query)
                || values.iter().any(|v| expr_uses_document_path(v, query))
        }
        Expr::Between {
            target, low, high, ..
        } => {
            expr_uses_document_path(target, query)
                || expr_uses_document_path(low, query)
                || expr_uses_document_path(high, query)
        }
        // Can't cheaply prove these are document-path-free — stay
        // conservative and route to the document-path filter.
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => true,
    }
}

pub(crate) fn join_field_ref_uses_document_path(field: &FieldRef, query: &JoinQuery) -> bool {
    match field {
        FieldRef::TableColumn { table, column } => {
            column.contains('.')
                || (!table.is_empty() && !join_query_exposes_field_table(query, table))
        }
        _ => false,
    }
}

pub(crate) fn join_query_exposes_field_table(query: &JoinQuery, table: &str) -> bool {
    join_expr_exposes_field_table(query.left.as_ref(), table)
        || join_expr_exposes_field_table(query.right.as_ref(), table)
}

pub(crate) fn join_expr_exposes_field_table(expr: &QueryExpr, table: &str) -> bool {
    match expr {
        QueryExpr::Table(query) => {
            query.table == table
                || query.alias.as_deref() == Some(table)
                || (is_universal_entity_source(query.table.as_str())
                    && is_universal_entity_source(table))
        }
        QueryExpr::Graph(query) => query.alias.as_deref() == Some(table) || table == "graph",
        QueryExpr::Path(query) => query.alias.as_deref() == Some(table) || table == "path",
        QueryExpr::Vector(query) => query.alias.as_deref() == Some(table) || table == "vector",
        QueryExpr::Hybrid(query) => query.alias.as_deref() == Some(table) || table == "hybrid",
        QueryExpr::Join(query) => join_query_exposes_field_table(query, table),
        QueryExpr::Explain(query) => join_expr_exposes_field_table(&query.inner, table),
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
        | QueryExpr::CreateMetric(_)
        | QueryExpr::AlterMetric(_)
        | QueryExpr::CreateSlo(_)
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
        | QueryExpr::EventsBackfillStatus { .. } => false,
    }
}

pub(crate) fn is_document_like_collection(db: &RedDB, collection: &str) -> bool {
    // The catalog takes a declared model over the one it infers by walking
    // every resident entity of every collection: read the declaration first.
    if db
        .store()
        .list_collections()
        .iter()
        .any(|name| name == collection)
    {
        if let Some(contract) = db.collection_contract_arc(collection) {
            return matches!(
                contract.declared_model,
                crate::catalog::CollectionModel::Document | crate::catalog::CollectionModel::Mixed
            );
        }
    }
    db.catalog_model_snapshot()
        .collections
        .into_iter()
        .find(|descriptor| descriptor.name == collection)
        .map(|descriptor| {
            matches!(
                descriptor.model,
                crate::catalog::CollectionModel::Document | crate::catalog::CollectionModel::Mixed
            )
        })
        .unwrap_or(false)
}

pub(crate) fn is_universal_entity_source(table: &str) -> bool {
    is_universal_query_source(table)
}

pub(crate) fn is_universal_query_expr(expr: &QueryExpr) -> bool {
    match expr {
        QueryExpr::Table(query) => is_universal_entity_source(query.table.as_str()),
        QueryExpr::Join(query) => is_universal_query_expr(query.left.as_ref()),
        QueryExpr::Hybrid(query) => is_universal_query_expr(query.structured.as_ref()),
        _ => false,
    }
}

pub(crate) fn hybrid_ranking_mode(fusion: &FusionStrategy) -> String {
    match fusion {
        FusionStrategy::Rerank { .. } => "rerank".to_string(),
        FusionStrategy::FilterThenSearch => "filter_then_search".to_string(),
        FusionStrategy::SearchThenFilter => "search_then_filter".to_string(),
        FusionStrategy::RRF { .. } => "rrf".to_string(),
        FusionStrategy::Intersection => "intersection".to_string(),
        FusionStrategy::Union { .. } => "union".to_string(),
    }
}

pub(crate) fn vector_access_path_hint(
    db: &RedDB,
    query: &reddb_rql::ast::VectorQuery,
) -> AccessPathDecision {
    let collection = query.collection.as_str();
    if query.mode == reddb_rql::ast::VectorSearchMode::Exact {
        return AccessPathDecision {
            path: "vector_exact_scan",
            index_hint: None,
            reason: "MODE EXACT evaluates eligible vectors at full precision".to_string(),
            warning: None,
        };
    }
    let all_indexes = db.index_statuses();
    let indexes = all_indexes
        .clone()
        .into_iter()
        .filter(|status| {
            status.collection.as_deref() == Some(collection)
                && status.declared
                && status.operational
                && status.enabled
        })
        .collect::<Vec<_>>();

    // Planning must not materialize TurboQuant state or start a rebuild worker.
    // Match the durable routing prerequisites checked by `turbo_state`.
    let turbo_available = crate::runtime::vector_turbo_kind::is_turbo(&db.store(), collection)
        && db
            .collection_contract(collection)
            .is_some_and(|contract| contract.vector_dimension.is_some());
    if turbo_available {
        return AccessPathDecision {
            path: "vector_turbo_search",
            index_hint: indexes
                .iter()
                .find(|index| index.kind == "vector.turbo")
                .map(|index| index.name.clone()),
            reason: "runtime uses TurboQuant candidates followed by exact reranking".to_string(),
            warning: None,
        };
    }
    let unused_ann = indexes
        .iter()
        .any(|index| matches!(index.kind.as_str(), "vector.hnsw" | "vector.inverted"));

    AccessPathDecision {
        path: "vector_exact_scan",
        index_hint: None,
        reason: if unused_ann {
            "runtime VECTOR SEARCH uses exact scan; the registered HNSW/IVF index is not used by this route"
        } else {
            "runtime VECTOR SEARCH uses exact scan; no TurboQuant runtime is available"
        }.to_string(),
        warning: all_indexes
            .into_iter()
            .find(|status| status.collection.as_deref() == Some(collection))
            .and_then(index_lifecycle_warning),
    }
}

pub(crate) fn graph_access_path_hint(db: &RedDB) -> AccessPathDecision {
    if let Some(index) = db.index_statuses().into_iter().find(|status| {
        status.kind == "graph.adjacency" && status.declared && status.operational && status.enabled
    }) {
        return AccessPathDecision {
            path: "graph_adjacency_expand",
            index_hint: Some(index.name),
            reason: "graph adjacency index is declared, operational, and enabled".to_string(),
            warning: None,
        };
    }

    AccessPathDecision {
        path: "graph_scan",
        index_hint: None,
        reason: "no usable graph adjacency index was available".to_string(),
        warning: db
            .index_statuses()
            .into_iter()
            .find(|status| status.kind == "graph.adjacency")
            .and_then(index_lifecycle_warning),
    }
}

pub(crate) fn index_lifecycle_warning(
    status: crate::catalog::CatalogIndexStatus,
) -> Option<String> {
    match status.lifecycle_state.as_str() {
        "disabled" => Some(format!("index {} is disabled", status.name)),
        "stale" => Some(format!("index {} is stale", status.name)),
        "failed" => Some(format!("index {} is failed", status.name)),
        "building" => Some(format!("index {} is still building", status.name)),
        "declared" => Some(format!(
            "index {} is declared but not operational",
            status.name
        )),
        "orphaned-operational" => Some(format!(
            "index {} is operational without matching declaration",
            status.name
        )),
        _ => None,
    }
}

pub(crate) fn join_strategy_hint(query: &JoinQuery) -> &'static str {
    match (&*query.left, &*query.right) {
        (QueryExpr::Table(_), QueryExpr::Table(_)) => "indexed_nested_loop",
        (QueryExpr::Table(_) | QueryExpr::Vector(_), QueryExpr::Graph(_) | QueryExpr::Path(_)) => {
            "graph_lookup_join"
        }
        _ => "nested_loop",
    }
}

pub(crate) fn join_strategy_reason(query: &JoinQuery) -> &'static str {
    match (&*query.left, &*query.right) {
        (QueryExpr::Table(_), QueryExpr::Table(_)) => {
            "both sides are structured sources, so the planner prefers the indexed nested-loop family"
        }
        (QueryExpr::Table(_) | QueryExpr::Vector(_), QueryExpr::Graph(_) | QueryExpr::Path(_)) => {
            "the right side expands graph/path state, so the planner keeps a graph lookup join shape"
        }
        _ => {
            "the current canonical runtime only supports the nested-loop family for this join expression pair"
        }
    }
}

pub(super) fn canonical_join_fields(query: &JoinQuery) -> (&FieldRef, &FieldRef) {
    let left = &query.on.left_field;
    let right = &query.on.right_field;
    if let (
        QueryExpr::Table(source),
        FieldRef::TableColumn { table: first, .. },
        FieldRef::TableColumn { table: second, .. },
    ) = (query.right.as_ref(), left, right)
    {
        let right_name = source.alias.as_deref().unwrap_or(&source.table);
        // Equality is symmetric. The plan's keys must follow its input order, even
        // when an earlier join produces the entire left input.
        if first == right_name
            && second != right_name
            && join_expr_exposes_field_table(query.left.as_ref(), second)
        {
            return (right, left);
        }
    }
    (left, right)
}

pub(crate) fn field_ref_canonical_string(field: &FieldRef) -> String {
    match field {
        FieldRef::TableColumn { table, column } => format!("table:{table}.{column}"),
        FieldRef::NodeProperty { alias, property } => format!("node:{alias}.{property}"),
        FieldRef::EdgeProperty { alias, property } => format!("edge:{alias}.{property}"),
        FieldRef::NodeId { alias } => format!("node_id:{alias}"),
    }
}

pub(crate) fn query_expr_kind(expr: &QueryExpr) -> &'static str {
    match expr {
        QueryExpr::Table(_) => "table",
        QueryExpr::Graph(_) => "graph",
        QueryExpr::Join(_) => "join",
        QueryExpr::Path(_) => "path",
        QueryExpr::Vector(_) => "vector",
        QueryExpr::Hybrid(_) => "hybrid",
        QueryExpr::Insert(_) => "insert",
        QueryExpr::Update(_) => "update",
        QueryExpr::Delete(_) => "delete",
        QueryExpr::Function(_) => "function",
        QueryExpr::CreateTable(_) => "create_table",
        QueryExpr::CreateCollection(_) => "create_collection",
        QueryExpr::CreateVector(_) => "create_vector",
        QueryExpr::DropTable(_) => "drop_table",
        QueryExpr::DropGraph(_) => "drop_graph",
        QueryExpr::DropVector(_) => "drop_vector",
        QueryExpr::DropDocument(_) => "drop_document",
        QueryExpr::DropKv(_) => "drop_kv",
        QueryExpr::DropCollection(_) => "drop_collection",
        QueryExpr::Truncate(_) => "truncate",
        QueryExpr::AlterTable(_) => "alter_table",
        QueryExpr::CreateVcsRef(_) => "create_vcs_ref",
        QueryExpr::DropVcsRef(_) => "drop_vcs_ref",
        QueryExpr::ForkStore(_) => "fork_store",
        QueryExpr::PromoteFork(_) => "promote_fork",
        QueryExpr::DropFork(_) => "drop_fork",
        QueryExpr::VcsCommand(_) => "vcs_command",
        QueryExpr::GraphCommand(_) => "graph_command",
        QueryExpr::SearchCommand(_) => "search_command",
        QueryExpr::CreateIndex(_) => "create_index",
        QueryExpr::DropIndex(_) => "drop_index",
        QueryExpr::ProbabilisticCommand(_) => "probabilistic_command",
        QueryExpr::Ask(_) => "ask",
        QueryExpr::SetConfig { .. } => "set_config",
        QueryExpr::ShowConfig { .. } => "show_config",
        QueryExpr::Scrub { .. } => "scrub",
        QueryExpr::SetSecret { .. } => "set_secret",
        QueryExpr::DeleteSecret { .. } => "delete_secret",
        QueryExpr::SetKv { .. } => "set_kv",
        QueryExpr::DeleteKv { .. } => "delete_kv",
        QueryExpr::ShowSecrets { .. } => "show_secrets",
        QueryExpr::SetTenant(_) => "set_tenant",
        QueryExpr::ShowTenant => "show_tenant",
        QueryExpr::CreateTimeSeries(_) => "create_timeseries",
        QueryExpr::CreateMetric(_) => "create_metric",
        QueryExpr::AlterMetric(_) => "alter_metric",
        QueryExpr::CreateSlo(_) => "create_slo",
        QueryExpr::DropTimeSeries(_) => "drop_timeseries",
        QueryExpr::CreateQueue(_) => "create_queue",
        QueryExpr::AlterQueue(_) => "alter_queue",
        QueryExpr::DropQueue(_) => "drop_queue",
        QueryExpr::QueueSelect(_) => "queue_select",
        QueryExpr::QueueCommand(_) => "queue_command",
        QueryExpr::KvCommand(_) => "kv_command",
        QueryExpr::ConfigCommand(_) => "config_command",
        QueryExpr::CreateTree(_) => "create_tree",
        QueryExpr::DropTree(_) => "drop_tree",
        QueryExpr::TreeCommand(_) => "tree_command",
        QueryExpr::ExplainAlter(_) => "explain_alter",
        QueryExpr::TransactionControl(_) => "transaction_control",
        QueryExpr::MaintenanceCommand(_) => "maintenance_command",
        QueryExpr::CreateSchema(_) => "create_schema",
        QueryExpr::DropSchema(_) => "drop_schema",
        QueryExpr::CreateSequence(_) => "create_sequence",
        QueryExpr::DropSequence(_) => "drop_sequence",
        QueryExpr::CopyFrom(_) => "copy_from",
        QueryExpr::CreateView(_) => "create_view",
        QueryExpr::DropView(_) => "drop_view",
        QueryExpr::RefreshMaterializedView(_) => "refresh_materialized_view",
        QueryExpr::CreatePolicy(_) => "create_policy",
        QueryExpr::DropPolicy(_) => "drop_policy",
        QueryExpr::CreateServer(_) => "create_server",
        QueryExpr::DropServer(_) => "drop_server",
        QueryExpr::CreateForeignTable(_) => "create_foreign_table",
        QueryExpr::DropForeignTable(_) => "drop_foreign_table",
        QueryExpr::Grant(_) => "grant",
        QueryExpr::Revoke(_) => "revoke",
        QueryExpr::AlterUser(_) => "alter_user",
        QueryExpr::CreateUser(_) => "create_user",
        QueryExpr::CreateIamPolicy { .. } => "create_iam_policy",
        QueryExpr::DropIamPolicy { .. } => "drop_iam_policy",
        QueryExpr::AttachPolicy { .. } => "attach_policy",
        QueryExpr::DetachPolicy { .. } => "detach_policy",
        QueryExpr::ShowPolicies { .. } => "show_policies",
        QueryExpr::ShowEffectivePermissions { .. } => "show_effective_permissions",
        QueryExpr::RankOf(_) => "rank_of",
        QueryExpr::ApproxRankOf(_) => "approx_rank_of",
        QueryExpr::RankRange(_) => "rank_range",
        QueryExpr::SimulatePolicy { .. } => "simulate_policy",
        QueryExpr::LintPolicy { .. } => "lint_policy",
        QueryExpr::MigratePolicyMode { .. } => "migrate_policy_mode",
        QueryExpr::CreateMigration(_) => "create_migration",
        QueryExpr::ApplyMigration(_) => "apply_migration",
        QueryExpr::RollbackMigration(_) => "rollback_migration",
        QueryExpr::ExplainMigration(_) => "explain_migration",
        QueryExpr::Explain(_) => "explain",
        QueryExpr::EventsBackfill(_) => "events_backfill",
        QueryExpr::EventsBackfillStatus { .. } => "events_backfill_status",
    }
}

#[cfg(test)]
mod tests {
    use crate::storage::query::planner::QueryPlanner;
    use reddb_rql::ast::{Projection, QueryExpr, TableQuery};

    fn make_simple_query() -> QueryExpr {
        QueryExpr::Table(TableQuery {
            table: "hosts".to_string(),
            source: None,
            alias: None,
            select_items: Vec::new(),
            columns: vec![Projection::All],
            where_expr: None,
            filter: None,
            group_by_exprs: Vec::new(),
            group_by: Vec::new(),
            having_expr: None,
            having: None,
            order_by: vec![],
            limit: None,
            limit_param: None,
            offset: None,
            offset_param: None,
            expand: None,
            as_of: None,
            sessionize: None,
            distinct: false,
            distinct_on: Vec::new(),
            grouping_sets: Vec::new(),
        })
    }

    #[test]
    fn test_planner_creates_plan() {
        let mut planner = QueryPlanner::new();
        let query = make_simple_query();
        let plan = planner.plan(query);
        assert!(plan.cost.total > 0.0);
    }

    #[test]
    fn test_planner_caches_plans() {
        let mut planner = QueryPlanner::new();
        let query = make_simple_query();

        // First call - cache miss
        let _ = planner.plan(query.clone());
        assert_eq!(planner.cache_stats().misses, 1);
        assert_eq!(planner.cache_stats().hits, 0);

        // Second call - cache hit
        let _ = planner.plan(query);
        assert_eq!(planner.cache_stats().hits, 1);
    }

    #[test]
    fn test_cache_invalidation() {
        let mut planner = QueryPlanner::new();
        let query = make_simple_query();

        let _ = planner.plan(query.clone());
        assert_eq!(planner.cache_stats().size, 1);

        planner.clear_cache();
        assert_eq!(planner.cache_stats().size, 0);
    }

    // ── Regression: a flat CompareExpr predicate must NOT be classified
    // as document-path. The tenant-iso RLS auto-policy is
    // `col = CURRENT_TENANT()` (a CompareExpr); when it was blanket-
    // routed to the document-path filter, that executor's
    // `runtime_record_has_document_capability` gate dropped every plain
    // table row, so `WITHIN TENANT … SELECT …` returned 0 rows.
    use super::{expr_uses_document_path, filter_uses_document_path};
    use reddb_rql::ast::{CompareOp, Expr, FieldRef, Filter, Span};

    fn table_query(table: &str) -> TableQuery {
        match make_simple_query() {
            QueryExpr::Table(mut tq) => {
                tq.table = table.to_string();
                tq
            }
            _ => unreachable!(),
        }
    }

    fn col(table: &str, column: &str) -> Expr {
        Expr::Column {
            field: FieldRef::TableColumn {
                table: table.to_string(),
                column: column.to_string(),
            },
            span: Span::synthetic(),
        }
    }

    fn call(name: &str) -> Expr {
        Expr::FunctionCall {
            name: name.to_string(),
            args: Vec::new(),
            span: Span::synthetic(),
        }
    }

    #[test]
    fn tenant_iso_compareexpr_is_not_document_path() {
        let q = table_query("orders");
        let policy = Filter::CompareExpr {
            lhs: col("orders", "client_id"),
            op: CompareOp::Eq,
            rhs: call("CURRENT_TENANT"),
        };
        assert!(
            !filter_uses_document_path(&policy, &q),
            "flat `col = CURRENT_TENANT()` must take the regular filter path"
        );
    }

    #[test]
    fn dotted_column_compareexpr_is_document_path() {
        let q = table_query("orders");
        let f = Filter::CompareExpr {
            lhs: col("orders", "meta.region"),
            op: CompareOp::Eq,
            rhs: Expr::lit(reddb_types::Value::text("eu")),
        };
        assert!(expr_uses_document_path(&col("orders", "meta.region"), &q));
        assert!(filter_uses_document_path(&f, &q));
    }

    #[test]
    fn foreign_qualifier_compareexpr_is_document_path() {
        let q = table_query("orders");
        // A qualifier that is neither the table nor its alias resolves
        // as a document/cross-table path.
        let f = Filter::CompareExpr {
            lhs: col("customers", "tier"),
            op: CompareOp::Eq,
            rhs: Expr::lit(reddb_types::Value::text("gold")),
        };
        assert!(filter_uses_document_path(&f, &q));
    }

    #[test]
    fn declared_models_classify_collections_as_the_catalog_does() {
        use crate::catalog::CollectionModel;
        let runtime = crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory())
            .expect("in-memory runtime");
        for sql in [
            "CREATE TABLE plain_rows (id INTEGER, name TEXT)",
            "INSERT INTO plain_rows (id, name) VALUES (1, 'a')",
            "CREATE DOCUMENT loose_docs",
            r#"INSERT INTO loose_docs DOCUMENT VALUES ({"name":"a"})"#,
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let db = runtime.db();
        let catalog = db.catalog_model_snapshot();
        for name in ["plain_rows", "loose_docs", "absent"] {
            let expected = catalog
                .collections
                .iter()
                .find(|descriptor| descriptor.name == name)
                .is_some_and(|descriptor| {
                    matches!(
                        descriptor.model,
                        CollectionModel::Document | CollectionModel::Mixed
                    )
                });
            assert_eq!(
                super::is_document_like_collection(&db, name),
                expected,
                "{name}"
            );
        }
        assert!(super::is_document_like_collection(&db, "loose_docs"));
    }
}
