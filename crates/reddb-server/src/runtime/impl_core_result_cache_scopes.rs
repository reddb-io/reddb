use super::graph_tvf::is_graph_tvf_name;
use super::*;

/// Stands for the universal source while collecting. No collection can have
/// this name, and it never leaves this module.
const UNIVERSAL_SOURCE_MARK: &str = "\0universal";

/// Stands for every collection in a result cache scope, for statements that do
/// not name all they read, such as `MATCH`. No collection can have this name.
pub(super) const ANY_COLLECTION: &str = "\0any";

fn cache_scope_insert(scopes: &mut HashSet<String>, name: &str) {
    if name.is_empty() || name.starts_with("__subq_") {
        return;
    }
    if is_universal_query_source(name) {
        scopes.insert(UNIVERSAL_SOURCE_MARK.to_string());
        return;
    }
    scopes.insert(name.to_string());
}

fn collect_table_source_scopes(scopes: &mut HashSet<String>, query: &TableQuery) {
    // The rows come with graph neighbors and cross-references.
    if query.expand.is_some() {
        scopes.insert(ANY_COLLECTION.to_string());
    }
    match query.source.as_ref() {
        Some(reddb_rql::ast::TableSource::Name(name)) => cache_scope_insert(scopes, name),
        Some(reddb_rql::ast::TableSource::Subquery(subquery)) => {
            collect_query_expr_result_cache_scopes(scopes, subquery);
        }
        Some(reddb_rql::ast::TableSource::SetOperation { left, right, .. }) => {
            collect_query_expr_result_cache_scopes(scopes, left);
            collect_query_expr_result_cache_scopes(scopes, right);
        }
        // Graph-collection TVFs (e.g. `louvain(g)`) read the graph store
        // read-only. The result is cached (issue #802), and any write
        // invalidates it: the active graph spans every collection, not only
        // the one named in the first argument, and what other functions read
        // is not known here.
        Some(reddb_rql::ast::TableSource::Function { name, args, .. }) => {
            scopes.insert(ANY_COLLECTION.to_string());
            if is_graph_tvf_name(name) || name.eq_ignore_ascii_case("directed_path_edges") {
                if let Some(graph) = args.first() {
                    cache_scope_insert(scopes, graph);
                }
            }
        }
        // The inline-graph form reads ordinary tables/docs through its
        // `nodes`/`edges` subqueries, so its result cache must be scoped to
        // those source collections — mutating any of them invalidates the
        // cached result (issue #799).
        Some(reddb_rql::ast::TableSource::InlineGraphFunction { nodes, edges, .. }) => {
            collect_query_expr_result_cache_scopes(scopes, nodes);
            collect_query_expr_result_cache_scopes(scopes, edges);
        }
        Some(reddb_rql::ast::TableSource::Recursive { anchor, term, .. }) => {
            collect_query_expr_result_cache_scopes(scopes, anchor);
            collect_query_expr_result_cache_scopes(scopes, term);
        }
        Some(
            reddb_rql::ast::TableSource::Values { .. } | reddb_rql::ast::TableSource::Unnest { .. },
        ) => {}
        // `SELECT 1` parses to the universal source but reads nothing.
        None if super::query_exec::table_query_is_storage_free(query) => {}
        None => cache_scope_insert(scopes, &query.table),
    }
}

fn collect_vector_source_scopes(
    scopes: &mut HashSet<String>,
    source: &reddb_rql::ast::VectorSource,
) {
    match source {
        reddb_rql::ast::VectorSource::Reference { collection, .. } => {
            cache_scope_insert(scopes, collection);
        }
        reddb_rql::ast::VectorSource::Subquery(subquery) => {
            collect_query_expr_result_cache_scopes(scopes, subquery);
        }
        reddb_rql::ast::VectorSource::Literal(_) | reddb_rql::ast::VectorSource::Text(_) => {}
    }
}

fn collect_path_selector_scopes(
    scopes: &mut HashSet<String>,
    selector: &reddb_rql::ast::NodeSelector,
) {
    if let reddb_rql::ast::NodeSelector::ByRow { table, .. } = selector {
        cache_scope_insert(scopes, table);
    }
}

fn collect_query_expr_result_cache_scopes(scopes: &mut HashSet<String>, expr: &QueryExpr) {
    match expr {
        QueryExpr::Table(query) => {
            collect_table_source_scopes(scopes, query);
            for item in &query.select_items {
                if let reddb_rql::ast::SelectItem::Expr { expr, .. } = item {
                    reddb_engine::query::parameters::visit_expr(expr, &mut |expr| {
                        if let reddb_rql::ast::Expr::Subquery { query, .. } = expr {
                            collect_query_expr_result_cache_scopes(scopes, &query.query);
                        }
                    });
                }
            }
            super::having_exists::visit_table_exists(query, |inner| {
                collect_query_expr_result_cache_scopes(scopes, inner);
            });
        }
        QueryExpr::Join(query) => {
            collect_query_expr_result_cache_scopes(scopes, &query.left);
            collect_query_expr_result_cache_scopes(scopes, &query.right);
        }
        QueryExpr::Path(query) => {
            scopes.insert(ANY_COLLECTION.to_string());
            collect_path_selector_scopes(scopes, &query.from);
            collect_path_selector_scopes(scopes, &query.to);
        }
        QueryExpr::Vector(query) => {
            cache_scope_insert(scopes, &query.collection);
            collect_vector_source_scopes(scopes, &query.query_vector);
        }
        QueryExpr::Hybrid(query) => {
            collect_query_expr_result_cache_scopes(scopes, &query.structured);
            cache_scope_insert(scopes, &query.vector.collection);
            collect_vector_source_scopes(scopes, &query.vector.query_vector);
        }
        QueryExpr::Insert(query) => cache_scope_insert(scopes, &query.table),
        QueryExpr::Update(query) => cache_scope_insert(scopes, &query.table),
        QueryExpr::Delete(query) => cache_scope_insert(scopes, &query.table),
        QueryExpr::CreateTable(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::CreateCollection(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::CreateVector(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::DropTable(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::DropGraph(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::DropVector(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::DropDocument(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::DropKv(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::DropCollection(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::Truncate(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::AlterTable(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::CreateVcsRef(_) | QueryExpr::DropVcsRef(_) => {
            cache_scope_insert(scopes, crate::application::vcs_collections::REFS)
        }
        QueryExpr::CreateIndex(query) => cache_scope_insert(scopes, &query.table),
        QueryExpr::DropIndex(query) => cache_scope_insert(scopes, &query.table),
        QueryExpr::CreateTimeSeries(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::CreateMetric(query) => cache_scope_insert(scopes, &query.path),
        QueryExpr::AlterMetric(query) => cache_scope_insert(scopes, &query.path),
        QueryExpr::CreateSlo(query) => cache_scope_insert(scopes, &query.path),
        QueryExpr::DropTimeSeries(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::CreateQueue(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::AlterQueue(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::DropQueue(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::CreateStream(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::AlterStream(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::DropStream(query) => cache_scope_insert(scopes, &query.name),
        QueryExpr::StreamCommand(query) => match query {
            reddb_rql::ast::StreamCommand::Append { stream, .. }
            | reddb_rql::ast::StreamCommand::AppendBatch { stream, .. }
            | reddb_rql::ast::StreamCommand::Read { stream, .. }
            | reddb_rql::ast::StreamCommand::CommitOffset { stream, .. }
            | reddb_rql::ast::StreamCommand::GetOffset { stream, .. }
            | reddb_rql::ast::StreamCommand::Seek { stream, .. }
            | reddb_rql::ast::StreamCommand::GroupCreate { stream, .. }
            | reddb_rql::ast::StreamCommand::GroupDrop { stream, .. }
            | reddb_rql::ast::StreamCommand::Trim { stream, .. }
            | reddb_rql::ast::StreamCommand::Len { stream, .. } => {
                cache_scope_insert(scopes, stream)
            }
        },
        QueryExpr::QueueSelect(query) => cache_scope_insert(scopes, &query.queue),
        QueryExpr::QueueCommand(query) => match query {
            QueueCommand::Push { queue, .. }
            | QueueCommand::PushBatch { queue, .. }
            | QueueCommand::Pop { queue, .. }
            | QueueCommand::Peek { queue, .. }
            | QueueCommand::Len { queue }
            | QueueCommand::Purge { queue }
            | QueueCommand::GroupCreate { queue, .. }
            | QueueCommand::GroupSeek { queue, .. }
            | QueueCommand::GroupRead { queue, .. }
            | QueueCommand::Pending { queue, .. }
            | QueueCommand::Claim { queue, .. }
            | QueueCommand::Ack { queue, .. }
            | QueueCommand::AckBatch { queue, .. }
            | QueueCommand::Extend { queue, .. }
            | QueueCommand::Nack { queue, .. } => cache_scope_insert(scopes, queue),
            QueueCommand::Move {
                source,
                destination,
                ..
            } => {
                cache_scope_insert(scopes, source);
                cache_scope_insert(scopes, destination);
            }
        },
        QueryExpr::EventsBackfill(query) => {
            cache_scope_insert(scopes, &query.collection);
            cache_scope_insert(scopes, &query.target_queue);
        }
        QueryExpr::CreateTree(query) => cache_scope_insert(scopes, &query.collection),
        QueryExpr::DropTree(query) => cache_scope_insert(scopes, &query.collection),
        QueryExpr::TreeCommand(query) => match query {
            TreeCommand::Insert { collection, .. }
            | TreeCommand::Move { collection, .. }
            | TreeCommand::Delete { collection, .. }
            | TreeCommand::Validate { collection, .. }
            | TreeCommand::Rebalance { collection, .. } => cache_scope_insert(scopes, collection),
        },
        QueryExpr::SearchCommand(query) => match query {
            SearchCommand::Similar { collection, .. }
            | SearchCommand::Hybrid { collection, .. }
            | SearchCommand::SpatialRadius { collection, .. }
            | SearchCommand::SpatialBbox { collection, .. }
            | SearchCommand::SpatialWithinPolygon { collection, .. }
            | SearchCommand::SpatialNearest { collection, .. } => {
                cache_scope_insert(scopes, collection);
            }
            SearchCommand::Text { collection, .. }
            | SearchCommand::Multimodal { collection, .. }
            | SearchCommand::Index { collection, .. } => {
                cache_scope_insert(scopes, collection.as_deref().unwrap_or(ANY_COLLECTION));
            }
            // Follows references out of the collection it names.
            SearchCommand::Context { collection, .. } => {
                scopes.insert(ANY_COLLECTION.to_string());
                if let Some(collection) = collection.as_deref() {
                    cache_scope_insert(scopes, collection);
                }
            }
        },
        QueryExpr::Ask(query) => {
            if let Some(collection) = query.collection.as_deref() {
                cache_scope_insert(scopes, collection);
            }
        }
        QueryExpr::ExplainAlter(query) => cache_scope_insert(scopes, &query.target.name),
        QueryExpr::MaintenanceCommand(cmd) => match cmd {
            reddb_rql::ast::MaintenanceCommand::Vacuum { target, .. }
            | reddb_rql::ast::MaintenanceCommand::Analyze { target } => {
                if let Some(t) = target {
                    cache_scope_insert(scopes, t);
                }
            }
        },
        QueryExpr::CopyFrom(cmd) => cache_scope_insert(scopes, &cmd.table),
        QueryExpr::CreateView(cmd) => {
            cache_scope_insert(scopes, &cmd.name);
            // Invalidating the view should also invalidate its dependencies.
            collect_query_expr_result_cache_scopes(scopes, &cmd.query);
        }
        QueryExpr::DropView(cmd) => cache_scope_insert(scopes, &cmd.name),
        QueryExpr::RefreshMaterializedView(cmd) => cache_scope_insert(scopes, &cmd.name),
        QueryExpr::CreatePolicy(cmd) => cache_scope_insert(scopes, &cmd.table),
        QueryExpr::DropPolicy(cmd) => cache_scope_insert(scopes, &cmd.table),
        QueryExpr::CreateServer(_) | QueryExpr::DropServer(_) => {}
        QueryExpr::CreateForeignTable(cmd) => cache_scope_insert(scopes, &cmd.name),
        QueryExpr::DropForeignTable(cmd) => cache_scope_insert(scopes, &cmd.name),
        QueryExpr::Graph(_) | QueryExpr::GraphCommand(_) => {
            scopes.insert(ANY_COLLECTION.to_string());
        }
        QueryExpr::ProbabilisticCommand(_)
        | QueryExpr::SetConfig { .. }
        | QueryExpr::ShowConfig { .. }
        | QueryExpr::SetSecret { .. }
        | QueryExpr::DeleteSecret { .. }
        | QueryExpr::ShowSecrets { .. }
        | QueryExpr::SetKv { .. }
        | QueryExpr::DeleteKv { .. }
        | QueryExpr::SetTenant(_)
        | QueryExpr::ShowTenant
        | QueryExpr::TransactionControl(_)
        | QueryExpr::CreateSchema(_)
        | QueryExpr::DropSchema(_)
        | QueryExpr::CreateSequence(_)
        | QueryExpr::DropSequence(_)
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
        | QueryExpr::EventsBackfillStatus { .. } => {}
        QueryExpr::KvCommand(cmd) => {
            use reddb_rql::ast::KvCommand;
            match cmd {
                KvCommand::Put { collection, .. }
                | KvCommand::InvalidateTags { collection, .. }
                | KvCommand::Get { collection, .. }
                | KvCommand::Reveal { collection, .. }
                | KvCommand::Rotate { collection, .. }
                | KvCommand::History { collection, .. }
                | KvCommand::List { collection, .. }
                | KvCommand::Purge { collection, .. }
                | KvCommand::Watch { collection, .. }
                | KvCommand::Delete { collection, .. }
                | KvCommand::Incr { collection, .. }
                | KvCommand::Cas { collection, .. } => cache_scope_insert(scopes, collection),
            }
        }
        QueryExpr::ConfigCommand(cmd) => {
            use reddb_rql::ast::ConfigCommand;
            match cmd {
                ConfigCommand::Put { collection, .. }
                | ConfigCommand::Get { collection, .. }
                | ConfigCommand::Resolve { collection, .. }
                | ConfigCommand::Rotate { collection, .. }
                | ConfigCommand::Delete { collection, .. }
                | ConfigCommand::History { collection, .. }
                | ConfigCommand::List { collection, .. }
                | ConfigCommand::Watch { collection, .. }
                | ConfigCommand::InvalidVolatileOperation { collection, .. } => {
                    cache_scope_insert(scopes, collection)
                }
            }
        }
        _ => {}
    }
}

/// Collect every concrete table reference inside a `QueryExpr`.
///
/// Used by view bookkeeping (dependency tracking for materialised
/// invalidation) and any other rewriter that needs to know the base
/// tables a query pulls from. Does not descend into projections/filters;
/// only the `FROM` side.
pub(crate) fn collect_table_refs(expr: &QueryExpr) -> Vec<String> {
    let mut scopes = HashSet::new();
    collect_query_expr_result_cache_scopes(&mut scopes, expr);
    scopes.remove(UNIVERSAL_SOURCE_MARK);
    scopes.remove(ANY_COLLECTION);
    scopes.into_iter().collect()
}

/// Whether the plan of a statement would show numbers of rows that the caller
/// can't read.
pub(super) fn plan_counts_hidden_rows(runtime: &RedDBRuntime, expr: &QueryExpr) -> bool {
    let scopes = query_expr_result_cache_scopes(expr);
    if scopes.contains(ANY_COLLECTION) {
        return !runtime.caller_is_platform_admin()
            && !runtime.inner.rls_enabled_tables.read().is_empty();
    }
    scopes
        .iter()
        .any(|table| super::rls_injection::caller_reads_a_part(runtime, table))
}

/// Whether the statement reads the universal source (`FROM any`), directly,
/// in a join or in a subquery.
pub(super) fn reads_universal_source(expr: &QueryExpr) -> bool {
    let mut scopes = HashSet::new();
    collect_query_expr_result_cache_scopes(&mut scopes, expr);
    if scopes.contains(UNIVERSAL_SOURCE_MARK) {
        return true;
    }
    // Predicates and projections are not cache scopes.
    let mut nested = Vec::new();
    super::authz::privilege::collect_nested_reads(expr, &mut nested);
    nested.iter().any(|table| is_universal_query_source(table))
}

/// Every collection whose writes can change the statement's result.
pub(super) fn query_expr_result_cache_scopes(expr: &QueryExpr) -> HashSet<String> {
    let mut scopes = HashSet::new();
    collect_query_expr_result_cache_scopes(&mut scopes, expr);
    // Subqueries in WHERE, HAVING, GROUP BY and ORDER BY.
    let mut nested = Vec::new();
    super::authz::privilege::collect_nested_reads(expr, &mut nested);
    for table in &nested {
        cache_scope_insert(&mut scopes, table);
    }
    // What a statement without a scope reads is not known here, unless it is
    // one such as `SELECT 1`.
    let reads_nothing = matches!(expr, QueryExpr::Table(query)
        if super::query_exec::table_query_is_storage_free(query));
    if scopes.remove(UNIVERSAL_SOURCE_MARK) || (scopes.is_empty() && !reads_nothing) {
        scopes.insert(ANY_COLLECTION.to_string());
    }
    scopes
}
