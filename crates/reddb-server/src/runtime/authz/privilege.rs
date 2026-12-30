//! Query privilege gate extracted from `impl_core` (issue #1622, PRD
//! #1619): [`RedDBRuntime::check_query_privilege`] and the per-domain
//! privilege gates it dispatches to. Behaviour-preserving move; the free
//! IAM/policy-column helpers these consume live in [`super::policy_columns`].
use super::super::execution_context::{
    caller_account, current_auth_identity, current_auth_principal, current_tenant, StatementCaller,
};
use super::super::spatial_read::spatial_target;
use super::super::*;
use super::policy_columns::*;

/// What the caller's IAM policies say about one collection.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CollectionVerdict {
    Allowed,
    /// No statement covers the access.
    Unstated,
    /// A statement denies it; no other grant can override that.
    Denied,
}

/// The config entry a keyed read targets, for the `config:read` grant.
fn config_entry_resource(collection: &str, key: &str) -> crate::auth::policies::ResourceRef {
    crate::auth::policies::ResourceRef::new("config", format!("{collection}.{key}"))
}

/// Evaluate `action` on a collection under both names a policy may use for
/// it, `collection:<name>` and `table:<name>`, plus an optional
/// model-specific grant. A denial under any of them wins. The statement works
/// for `tenant`.
fn collection_verdict(
    auth_store: &crate::auth::store::AuthStore,
    principal: &crate::auth::UserId,
    role: crate::auth::Role,
    tenant: Option<&str>,
    action: &str,
    collection: &str,
    also: Option<(&str, crate::auth::policies::ResourceRef)>,
) -> CollectionVerdict {
    use crate::auth::policies::{evaluate, Decision, Policy, ResourceRef};

    let in_tenant = |resource: ResourceRef| match tenant {
        Some(tenant) => resource.with_tenant(tenant),
        None => resource,
    };
    let context = runtime_iam_context(role, principal, tenant);
    let policies = auth_store.effective_policies(principal);
    let policies: Vec<&Policy> = policies.iter().map(AsRef::as_ref).collect();
    let table = legacy_resource_to_iam(
        &crate::auth::privileges::Resource::table_from_name(collection),
        tenant,
    );
    let mut decisions = vec![
        evaluate(&policies, action, &table, &context),
        evaluate(
            &policies,
            action,
            &in_tenant(ResourceRef::new("collection", collection)),
            &context,
        ),
    ];
    if let Some((action, resource)) = also {
        decisions.push(evaluate(&policies, action, &in_tenant(resource), &context));
    }
    if decisions
        .iter()
        .any(|decision| matches!(decision, Decision::Deny { .. }))
    {
        CollectionVerdict::Denied
    } else if decisions
        .iter()
        .any(|decision| matches!(decision, Decision::Allow { .. } | Decision::AdminBypass))
        || auth_store.check_policy_authz_with_role(principal, action, &table, &context, role)
    {
        CollectionVerdict::Allowed
    } else {
        CollectionVerdict::Unstated
    }
}

/// Whether a policy denies `action` under the other name of the same
/// collection. SQL asks for `table:<name>` grants and the HTTP API for
/// `collection:<name>`; a denial written for either applies to both.
pub(crate) fn denied_under_other_name(
    auth_store: &crate::auth::store::AuthStore,
    principal: &crate::auth::UserId,
    role: crate::auth::Role,
    action: &str,
    resource: &crate::auth::policies::ResourceRef,
) -> bool {
    use crate::auth::policies::{evaluate, Decision, Policy};

    let other_kind = match resource.kind.as_str() {
        "table" => "collection",
        "collection" => "table",
        _ => return false,
    };
    let mut other = resource.clone();
    other.kind = other_kind.to_string();
    let policies = auth_store.effective_policies(principal);
    let policies: Vec<&Policy> = policies.iter().map(AsRef::as_ref).collect();
    let context = runtime_iam_context(role, principal, resource.tenant.as_deref());
    matches!(
        evaluate(&policies, action, &other, &context),
        Decision::Deny { .. }
    )
}

/// The part of a refused change that says who can make it.
pub(crate) const ASK_ADMINISTRATOR: &str =
    "; an administrator without a tenant can change it, or allow you to";

/// Whether a principal may read entry `key` of `collection` through the
/// `KV(collection, key)` function: the same rule as `KV GET` and, for a
/// CONFIG collection, `GET CONFIG`.
pub(in crate::runtime) fn keyed_read_permitted(
    auth_store: &crate::auth::store::AuthStore,
    (account, role, tenant): &StatementCaller,
    collection: &str,
    key: &str,
    is_config: bool,
) -> bool {
    if crate::runtime::execution_context::VisitorInsert::active() {
        return false;
    }
    if auth_store.iam_authorization_enabled() {
        let also = is_config.then(|| ("config:read", config_entry_resource(collection, key)));
        let tenant = tenant.as_deref();
        collection_verdict(
            auth_store, account, *role, tenant, "select", collection, also,
        ) == CollectionVerdict::Allowed
    } else {
        let ctx = crate::auth::privileges::AuthzContext::of(account, *role);
        auth_store.role_opens_table(&ctx, collection)
    }
}

/// Collect every table a statement reads *below* its top level: FROM
/// subqueries and derived tables, join children, `IN (SELECT …)` and scalar
/// subqueries in projections and predicates, the structured half of a
/// hybrid search, and vector sources. The top-level table is the caller's
/// business; synthetic subquery wrappers (`__subq_N`) and the source-free
/// scalar table (`any`) name no real table and are skipped.
pub(in crate::runtime) fn collect_nested_read_tables(
    expr: &reddb_rql::ast::QueryExpr,
    out: &mut Vec<String>,
) {
    collect_nested_reads(expr, out);
    out.retain(|table| table != "any");
}

/// [`collect_nested_read_tables`] that also reports reads of the universal
/// source under its canonical name, `any`.
pub(in crate::runtime) fn collect_nested_reads(
    expr: &reddb_rql::ast::QueryExpr,
    out: &mut Vec<String>,
) {
    use reddb_rql::ast::{
        DeleteQuery, Expr, HybridQuery, InsertQuery, JoinQuery, OnConflictAction, QueryExpr,
        SelectItem, TableQuery, TableSource, UpdateQuery, VectorQuery, VectorSource,
    };

    fn push_table(name: &str, out: &mut Vec<String>) {
        if name.is_empty() || name.starts_with("__subq_") {
            return;
        }
        if !out.iter().any(|seen| seen == name) {
            out.push(name.to_string());
        }
    }

    // A nested statement counts in full: its own table plus whatever it
    // nests. Only the outermost statement's table is excluded.
    fn walk_nested(expr: &QueryExpr, out: &mut Vec<String>) {
        match expr {
            QueryExpr::Table(t)
                if t.source.is_none()
                    && !super::super::query_exec::table_query_is_storage_free(t) =>
            {
                push_table(&t.table, out)
            }
            QueryExpr::Insert(i) => push_table(&i.table, out),
            QueryExpr::Update(u) => push_table(&u.table, out),
            QueryExpr::Delete(d) => push_table(&d.table, out),
            _ => {}
        }
        collect_nested_reads(expr, out);
    }

    fn collect_vector_subquery(query: &VectorQuery, out: &mut Vec<String>) {
        let VectorQuery {
            query_vector,
            // The collection is the caller's business.
            collection: _,
            mode: _,
            alias: _,
            k: _,
            filter: _,
            metric: _,
            include_vectors: _,
            include_metadata: _,
            threshold: _,
        } = query;
        if let VectorSource::Subquery(inner) = query_vector {
            walk_nested(inner, out);
        }
    }

    fn collect_all<'e>(exprs: impl IntoIterator<Item = &'e Expr>, out: &mut Vec<String>) {
        for expr in exprs {
            collect_expr_subqueries(expr, out);
        }
    }

    fn selected(item: &SelectItem) -> Option<&Expr> {
        match item {
            SelectItem::Expr { expr, alias: _ } => Some(expr),
            SelectItem::Wildcard => None,
        }
    }

    // Every part of a statement has its name here, without `..`. One that is
    // added later doesn't compile until somebody decides about it: a subquery
    // in a part that is left out runs without a check of its table.
    match expr {
        QueryExpr::Table(TableQuery {
            source,
            select_items,
            where_expr,
            filter,
            group_by_exprs,
            having_expr,
            having,
            order_by,
            distinct_on,
            grouping_sets,
            // The caller's business.
            table: _,
            // Names, numbers and constants.
            alias: _,
            group_by: _,
            limit: _,
            limit_param: _,
            offset: _,
            offset_param: _,
            expand: _,
            as_of: _,
            sessionize: _,
            distinct: _,
            // An older form of `select_items`. No subquery of it runs.
            columns: _,
        }) => {
            match source {
                Some(TableSource::Subquery(inner)) => walk_nested(inner, out),
                Some(TableSource::SetOperation { left, right, .. }) => {
                    walk_nested(left, out);
                    walk_nested(right, out);
                }
                Some(TableSource::InlineGraphFunction { nodes, edges, .. }) => {
                    walk_nested(nodes, out);
                    walk_nested(edges, out);
                }
                Some(TableSource::Recursive {
                    name, anchor, term, ..
                }) => {
                    walk_nested(anchor, out);
                    let mut term_tables = Vec::new();
                    walk_nested(term, &mut term_tables);
                    for table in term_tables {
                        if table != *name {
                            push_table(&table, out);
                        }
                    }
                }
                Some(TableSource::Name(name)) => push_table(name, out),
                Some(TableSource::Function { name, args, .. })
                    if name.eq_ignore_ascii_case("directed_path_edges") =>
                {
                    if let Some(graph) = args.first() {
                        push_table(graph, out);
                    }
                }
                Some(TableSource::Unnest { array, .. }) => collect_expr_subqueries(array, out),
                Some(TableSource::Values { columns: _, rows }) => {
                    collect_all(rows.iter().flatten(), out)
                }
                Some(TableSource::Function { .. }) | None => {}
            }
            collect_all(select_items.iter().filter_map(selected), out);
            for (condition, older_form) in [(where_expr, filter), (having_expr, having)] {
                match (condition, older_form) {
                    (Some(condition), _) => collect_expr_subqueries(condition, out),
                    (None, Some(older)) => collect_expr_subqueries(
                        &reddb_rql::sql_lowering::filter_to_expr(older),
                        out,
                    ),
                    (None, None) => {}
                }
            }
            collect_all(group_by_exprs, out);
            collect_all(distinct_on, out);
            collect_all(grouping_sets.iter().flatten(), out);
            collect_all(order_by.iter().filter_map(|key| key.expr.as_ref()), out);
        }
        QueryExpr::Join(JoinQuery {
            left,
            right,
            filter,
            having,
            order_by,
            return_items,
            // Names, numbers and constants.
            join_type: _,
            lateral: _,
            using_columns: _,
            on: _,
            group_by: _,
            limit: _,
            limit_param: _,
            offset: _,
            offset_param: _,
            // An older form of `return_items`. No subquery of it runs.
            return_: _,
        }) => {
            walk_nested(left, out);
            walk_nested(right, out);
            collect_all(return_items.iter().filter_map(selected), out);
            if let Some(filter) = filter {
                collect_expr_subqueries(&reddb_rql::sql_lowering::filter_to_expr(filter), out);
            }
            collect_all(having, out);
            collect_all(order_by.iter().filter_map(|key| key.expr.as_ref()), out);
        }
        QueryExpr::Hybrid(HybridQuery {
            structured,
            vector,
            alias: _,
            fusion: _,
            limit: _,
        }) => {
            walk_nested(structured, out);
            collect_vector_subquery(vector, out);
        }
        QueryExpr::Vector(vector) => collect_vector_subquery(vector, out),
        QueryExpr::Insert(InsertQuery {
            source,
            on_conflict,
            // The table is the caller's business.
            table: _,
            // `VALUES` refuses a subquery, and a batch can have very many.
            value_exprs: _,
            values: _,
            entity_type: _,
            columns: _,
            returning: _,
            ttl_ms: _,
            expires_at_ms: _,
            with_metadata: _,
            auto_embed: _,
            suppress_events: _,
            keyword_names: _,
        }) => {
            if let Some(source) = source {
                walk_nested(source, out);
            }
            if let Some(OnConflictAction::DoUpdate {
                assignments,
                predicate,
            }) = on_conflict.as_ref().map(|clause| &clause.action)
            {
                collect_all(assignments.iter().map(|(_, value)| value), out);
                collect_all(predicate, out);
            }
        }
        QueryExpr::Update(UpdateQuery {
            source,
            assignment_exprs,
            where_expr,
            order_by,
            // The table is the caller's business.
            table: _,
            // Other forms of the parts above.
            assignments: _,
            filter: _,
            target: _,
            compound_assignment_ops: _,
            ttl_ms: _,
            expires_at_ms: _,
            with_metadata: _,
            returning: _,
            claim_limit: _,
            claim_exact: _,
            limit: _,
            suppress_events: _,
            keyword_names: _,
        }) => {
            if let Some(source) = source {
                push_table(&source.table, out);
                if let Some(insert) = &source.merge_insert {
                    collect_all(&insert.values, out);
                }
            }
            collect_all(assignment_exprs.iter().map(|(_, value)| value), out);
            collect_all(where_expr, out);
            collect_all(order_by.iter().filter_map(|key| key.expr.as_ref()), out);
        }
        QueryExpr::Delete(DeleteQuery {
            source,
            where_expr,
            // The table is the caller's business.
            table: _,
            // Another form of `where_expr`.
            filter: _,
            returning: _,
            suppress_events: _,
            keyword_names: _,
        }) => {
            if let Some(source) = source {
                push_table(&source.table, out);
            }
            collect_all(where_expr, out);
        }
        QueryExpr::Explain(e) => collect_nested_reads(&e.inner, out),
        _ => {}
    }
}

fn collect_expr_subqueries(expr: &reddb_rql::ast::Expr, out: &mut Vec<String>) {
    use reddb_rql::ast::Expr;
    match expr {
        Expr::Subquery { query, .. } => {
            let inner: &reddb_rql::ast::QueryExpr = &query.query;
            if let reddb_rql::ast::QueryExpr::Table(t) = inner {
                if t.source.is_none()
                    && !super::super::query_exec::table_query_is_storage_free(t)
                    && !t.table.starts_with("__subq_")
                    && !out.iter().any(|seen| seen == &t.table)
                {
                    out.push(t.table.clone());
                }
            }
            collect_nested_reads(inner, out);
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            collect_expr_subqueries(lhs, out);
            collect_expr_subqueries(rhs, out);
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
            collect_expr_subqueries(operand, out);
        }
        Expr::Cast { inner, .. } => collect_expr_subqueries(inner, out),
        Expr::FunctionCall { args, .. } => {
            for arg in args {
                collect_expr_subqueries(arg, out);
            }
        }
        Expr::WindowFunctionCall { args, window, .. } => {
            let sorted = window.order_by.iter().map(|key| &key.expr);
            for part in args.iter().chain(&window.partition_by).chain(sorted) {
                collect_expr_subqueries(part, out);
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (when, then) in branches {
                collect_expr_subqueries(when, out);
                collect_expr_subqueries(then, out);
            }
            if let Some(e) = else_ {
                collect_expr_subqueries(e, out);
            }
        }
        Expr::InList { target, values, .. } => {
            collect_expr_subqueries(target, out);
            for v in values {
                collect_expr_subqueries(v, out);
            }
        }
        Expr::Between {
            target, low, high, ..
        } => {
            collect_expr_subqueries(target, out);
            collect_expr_subqueries(low, out);
            collect_expr_subqueries(high, out);
        }
        Expr::Literal { .. } | Expr::Column { .. } | Expr::Parameter { .. } => {}
    }
}

/// The callers of the statement gate put `permission denied: ` before its
/// answer.
fn gate_reason(error: RedDBError) -> String {
    let message = match error {
        RedDBError::Query(message) => message,
        other => other.to_string(),
    };
    match message.strip_prefix("permission denied: ") {
        Some(reason) => reason.to_string(),
        None => message,
    }
}

struct ColumnGate {
    auth_store: std::sync::Arc<crate::auth::store::AuthStore>,
    principal: crate::auth::UserId,
    role: crate::auth::Role,
    /// The tenant that the statement works for.
    tenant: Option<String>,
    /// A CONFIG collection: `config:read` can be denied per entry.
    config: bool,
    /// Columns already decided. Rows of one collection repeat their names.
    decided: std::cell::RefCell<HashMap<std::sync::Arc<str>, bool>>,
}

/// The current caller's view of one collection inside a read of the universal
/// source. See [`RedDBRuntime::universal_collection_reader`].
pub(in crate::runtime) struct UniversalCollectionReader {
    runtime: RedDBRuntime,
    collection: String,
    /// Column names for rows stored without their own.
    schema: Option<std::sync::Arc<Vec<String>>>,
    row_policies: bool,
    /// `None` when no column policy can apply to the caller.
    columns: Option<ColumnGate>,
    /// A column denied by a pattern, at any depth of a document.
    denied: Option<super::denied_columns::DeniedColumns>,
}

impl UniversalCollectionReader {
    /// Row policies and tenant isolation, by the predicate a direct read of
    /// the collection gets. No admitting policy, or a predicate that cannot
    /// be evaluated on this entity, hides it.
    ///
    /// Names the row's columns first: policies and masks go by name. A row
    /// that stays unnamed is hidden when any of them applies.
    pub(in crate::runtime) fn admits_entity(
        &self,
        entity: &mut crate::storage::unified::entity::UnifiedEntity,
    ) -> bool {
        if let crate::storage::unified::entity::EntityData::Row(row) = &mut entity.data {
            if row.named.is_none() && row.schema.is_none() && !row.columns.is_empty() {
                row.schema.clone_from(&self.schema);
                if row
                    .schema
                    .as_ref()
                    .is_none_or(|schema| schema.len() < row.columns.len())
                    && (self.row_policies
                        || self.columns.is_some()
                        || crate::runtime::masking::active_table_has_masking(&self.collection))
                {
                    return false;
                }
            }
        }
        if let Some(denied) = &self.denied {
            if denied.check_entity(entity, None).is_err() {
                return false;
            }
        }
        if !self.row_policies {
            return true;
        }
        let kind = crate::runtime::rls_injection::entity_policy_target_kind(
            &self.runtime,
            &self.collection,
            entity,
        );
        crate::runtime::rls_injection::admitted(
            crate::runtime::rls_injection::rls_policy_filter_for_kind(
                &self.runtime,
                &self.collection,
                reddb_rql::ast::PolicyAction::Select,
                kind,
            ),
        )
        .is_some_and(|filter| {
            crate::runtime::query_exec::evaluate_entity_filter_with_db(
                Some(&self.runtime.inner.db.snapshot()),
                entity,
                &filter,
                &self.collection,
                &self.collection,
            )
        })
    }

    /// Whether every field of the row is one the caller may select. Rows of a
    /// flexible collection carry fields its contract does not declare, and an
    /// entry of a CONFIG collection can be denied by its key.
    pub(in crate::runtime) fn admits_columns(&self, record: &UnifiedRecord) -> bool {
        use crate::auth::policies::Decision;

        let Some(gate) = &self.columns else {
            return true;
        };
        if gate.config {
            let readable = match record.get("key") {
                Some(reddb_types::Value::Text(key)) => {
                    collection_verdict(
                        &gate.auth_store,
                        &gate.principal,
                        gate.role,
                        gate.tenant.as_deref(),
                        "select",
                        &self.collection,
                        Some(("config:read", config_entry_resource(&self.collection, key))),
                    ) == CollectionVerdict::Allowed
                }
                _ => false,
            };
            if !readable {
                return false;
            }
        }
        let mut decided = gate.decided.borrow_mut();
        record.column_names().into_iter().all(|column| {
            if let Some(allowed) = decided.get(&column) {
                return *allowed;
            }
            let request = crate::auth::ColumnAccessRequest::select(
                self.collection.clone(),
                [column.to_string()],
            );
            let context = runtime_iam_context(gate.role, &gate.principal, gate.tenant.as_deref());
            let outcome =
                gate.auth_store
                    .check_column_projection_authz(&gate.principal, &request, &context);
            let allowed = !outcome
                .columns
                .iter()
                .any(|column| matches!(column.raw_decision, Decision::Deny { .. }));
            decided.insert(column, allowed);
            allowed
        })
    }
}

thread_local! {
    /// The collection whose dumped row [`RedDBRuntime::import_dump_row`] is
    /// writing on this thread, and whether the dump tells when the row expires.
    static DUMP_IMPORT: std::cell::RefCell<Option<(String, bool)>> =
        const { std::cell::RefCell::new(None) };
}

/// The internal catalogs (`red`, `red.*`, `__red_schema_*`) decide what the
/// server runs and for whom. A request never writes them, whatever its
/// policies and role: the server's own paths write to the store. Reading what
/// they store takes an administrator. A caller with no identity is the server
/// or its embedder.
fn check_system_catalog_access(collection: &str, write: bool) -> Result<(), String> {
    if !crate::runtime::impl_ddl::is_system_schema_name(collection) {
        return Ok(());
    }
    if write {
        let trusted = current_auth_identity().is_none()
            && !crate::runtime::execution_context::anonymous_request_active();
        return if trusted {
            Ok(())
        } else {
            Err(crate::runtime::red_schema::READ_ONLY_ERROR.into())
        };
    }
    // They describe every tenant.
    if caller_is_platform_admin() {
        return Ok(());
    }
    Err(format!(
        "permission denied: system collection `{collection}` can only be read by a platform administrator"
    ))
}

/// Lists that the server stores and that hold the names of other collections.
const NAME_LISTS: [&str; 4] = [
    "red.index.registry",
    "red.queue.meta",
    "red.stream.meta",
    "red.timeseries.meta",
];
/// The statistics of `ANALYZE`: values of every column.
pub(in crate::runtime) const VALUE_LIST: &str = "red.query.stats_catalog";
/// The metrics and the tags of all time series.
const SERIES_LISTS: [&str; 2] = ["red.timeseries.series", "red.timeseries.tag_index"];

/// Refuse `what` to a request without a login on a server whose login is on.
/// The server and its embedder have no login either and may do anything.
fn check_login(what: &str) -> RedDBResult<()> {
    if crate::runtime::execution_context::anonymous_request_active() {
        return Err(RedDBError::Query(format!(
            "permission denied: a request without a login cannot {what}; log in first"
        )));
    }
    Ok(())
}

/// A user without a tenant needs a right to name one, and row policies would
/// trust the name.
fn check_named_scope_without_login() -> RedDBResult<()> {
    check_login("name a tenant, user or role")
}

/// The tenant of the caller's credential. `SET TENANT` does not change it.
fn credential_tenant() -> Option<String> {
    current_auth_principal().map_or_else(current_tenant, |user| user.tenant)
}

/// Whether the caller belongs to a tenant.
pub(in crate::runtime) fn caller_has_tenant() -> bool {
    credential_tenant().is_some()
}

/// Whether the caller belongs to a tenant and `collection` has no certain
/// record that this tenant created it.
pub(in crate::runtime) fn not_created_by_own_tenant(
    db: &crate::storage::RedDB,
    collection: &str,
) -> bool {
    credential_tenant().is_some_and(|tenant| {
        crate::runtime::red_schema::collection_creator(db, collection).flatten() != Some(tenant)
    })
}

/// Whose answers `SEMANTIC_CACHE_GET` and `SEMANTIC_CACHE_PUT` work with: one
/// user's, in one tenant and one namespace.
pub(in crate::runtime) fn semantic_cache_scope(namespace: &reddb_types::Value) -> String {
    let tenant = current_tenant();
    let user = current_auth_identity().map(|(user, _)| user);
    let principal = current_auth_principal();
    // A new user with the name of a deleted one has another stamp.
    let account = crate::runtime::execution_context::statement_runtime()
        .and_then(|runtime| runtime.auth_store())
        .and_then(|users| users.credential_account_stamp(principal.as_ref()?));
    // The debug form quotes each part, so no part can imitate the next one.
    format!(
        "{:?}",
        (principal, tenant, user, account, namespace.display_string())
    )
}

/// Whether the caller may see the data of every tenant: an administrator
/// without a tenant, or the server or its embedder, which carry no identity.
pub(in crate::runtime) fn caller_is_platform_admin() -> bool {
    match current_auth_identity() {
        Some((_, role)) => role.can_admin() && credential_tenant().is_none(),
        None => !crate::runtime::execution_context::anonymous_request_active(),
    }
}

/// The collections a statement changes, and the ones it makes the server write
/// to later (event and dead-letter queues, foreign keys). `red.config` and
/// `red.vault` have commands of their own, with their own gates, and sketch
/// commands do not write to a collection.
fn statement_write_targets(expr: &reddb_rql::ast::QueryExpr) -> Vec<&str> {
    use reddb_rql::ast::{
        AlterOperation, ConfigCommand, KvCommand, QueryExpr, QueueCommand, TreeCommand,
    };

    match expr {
        QueryExpr::Insert(q) => vec![&q.table],
        QueryExpr::Update(q) => vec![&q.table],
        QueryExpr::Delete(q) => vec![&q.table],
        QueryExpr::CopyFrom(q) => vec![&q.table],
        QueryExpr::CreateIndex(q) => vec![&q.table],
        QueryExpr::DropIndex(q) => vec![&q.table],
        QueryExpr::CreatePolicy(q) => vec![&q.table],
        QueryExpr::DropPolicy(q) => vec![&q.table],
        QueryExpr::CreateTree(q) => vec![&q.collection],
        QueryExpr::DropTree(q) => vec![&q.collection],
        QueryExpr::CreateView(q) => vec![&q.name],
        QueryExpr::DropView(q) => vec![&q.name],
        QueryExpr::CreateForeignTable(q) => vec![&q.name],
        QueryExpr::EventsBackfill(q) => vec![&q.target_queue],
        QueryExpr::KvCommand(
            KvCommand::Put { collection, .. }
            | KvCommand::InvalidateTags { collection, .. }
            | KvCommand::Rotate { collection, .. }
            | KvCommand::Purge { collection, .. }
            | KvCommand::Delete { collection, .. }
            | KvCommand::Incr { collection, .. }
            | KvCommand::Cas { collection, .. },
        ) if collection != "red.vault" => vec![collection],
        QueryExpr::ConfigCommand(
            ConfigCommand::Put { collection, .. }
            | ConfigCommand::Rotate { collection, .. }
            | ConfigCommand::Delete { collection, .. },
        ) if !crate::runtime::impl_kv::is_red_config_name(collection) => vec![collection],
        // Reading a message locks it, so only these three change nothing.
        QueryExpr::QueueCommand(q) => match q {
            QueueCommand::Peek { .. } | QueueCommand::Len { .. } | QueueCommand::Pending { .. } => {
                Vec::new()
            }
            QueueCommand::Move {
                source,
                destination,
                ..
            } => vec![source, destination],
            QueueCommand::Push { queue, .. }
            | QueueCommand::PushBatch { queue, .. }
            | QueueCommand::Pop { queue, .. }
            | QueueCommand::Purge { queue }
            | QueueCommand::GroupCreate { queue, .. }
            | QueueCommand::GroupSeek { queue, .. }
            | QueueCommand::GroupRead { queue, .. }
            | QueueCommand::Claim { queue, .. }
            | QueueCommand::Ack { queue, .. }
            | QueueCommand::AckBatch { queue, .. }
            | QueueCommand::Extend { queue, .. }
            | QueueCommand::Nack { queue, .. } => vec![queue],
        },
        QueryExpr::TreeCommand(
            TreeCommand::Insert { collection, .. }
            | TreeCommand::Move { collection, .. }
            | TreeCommand::Delete { collection, .. }
            | TreeCommand::Rebalance { collection, .. },
        ) => vec![collection],
        QueryExpr::CreateQueue(q) => q.dlq.iter().chain([&q.name]).map(String::as_str).collect(),
        QueryExpr::AlterQueue(q) => q.dlq.iter().chain([&q.name]).map(String::as_str).collect(),
        QueryExpr::CreateStream(s) => vec![s.name.as_str()],
        QueryExpr::AlterStream(s) => vec![s.name.as_str()],
        QueryExpr::StreamCommand(cmd) => match cmd {
            reddb_rql::ast::StreamCommand::Read {
                group: None,
                auto_commit: false,
                ..
            }
            | reddb_rql::ast::StreamCommand::GetOffset { .. }
            | reddb_rql::ast::StreamCommand::Len { .. } => Vec::new(),
            reddb_rql::ast::StreamCommand::Append { stream, .. }
            | reddb_rql::ast::StreamCommand::AppendBatch { stream, .. }
            | reddb_rql::ast::StreamCommand::Read { stream, .. }
            | reddb_rql::ast::StreamCommand::CommitOffset { stream, .. }
            | reddb_rql::ast::StreamCommand::Seek { stream, .. }
            | reddb_rql::ast::StreamCommand::GroupCreate { stream, .. }
            | reddb_rql::ast::StreamCommand::GroupDrop { stream, .. }
            | reddb_rql::ast::StreamCommand::Trim { stream, .. } => vec![stream.as_str()],
        },
        QueryExpr::CreateTable(q) => q
            .subscriptions
            .iter()
            .map(|subscription| &subscription.target_queue)
            .chain(
                q.foreign_keys
                    .iter()
                    .filter_map(|key| key.ref_table.as_ref()),
            )
            .chain([&q.name])
            .map(String::as_str)
            .collect(),
        QueryExpr::AlterTable(q) => q
            .operations
            .iter()
            .filter_map(|operation| match operation {
                AlterOperation::EnableEvents(descriptor)
                | AlterOperation::AddSubscription { descriptor, .. } => {
                    Some(&descriptor.target_queue)
                }
                AlterOperation::AttachPartition { child, .. }
                | AlterOperation::DetachPartition { child } => Some(child),
                _ => None,
            })
            .chain([&q.name])
            .map(String::as_str)
            .collect(),
        _ => Vec::new(),
    }
}

/// Work that reaches beyond one tenant: files of the host, the whole store,
/// or the rows of every tenant. Only an administrator without a tenant may do
/// it. The checks per statement ask for the administrator role, which the
/// administrator of a tenant has too.
fn reaches_beyond_a_tenant(expr: &reddb_rql::ast::QueryExpr) -> bool {
    use reddb_rql::ast::QueryExpr as Q;
    matches!(
        expr,
        Q::CopyFrom { .. }
            | Q::CreateServer { .. }
            | Q::DropServer { .. }
            | Q::CreateSchema { .. }
            | Q::DropSchema { .. }
            | Q::ApplyMigration { .. }
            | Q::RollbackMigration { .. }
            | Q::Scrub { .. }
            | Q::MaintenanceCommand { .. }
            | Q::EventsBackfill { .. }
            | Q::ForkStore { .. }
            | Q::PromoteFork { .. }
            | Q::DropFork { .. }
            | Q::VcsCommand { .. }
            | Q::CreateVcsRef { .. }
            | Q::DropVcsRef { .. }
    )
}

/// Whether a user joins or leaves a group. Access policies of the whole server
/// hold for a group, so this can give a right or end a ban.
fn changes_a_group(expr: &reddb_rql::ast::QueryExpr) -> bool {
    use reddb_rql::ast::{AlterUserAttribute, QueryExpr};
    matches!(expr, QueryExpr::AlterUser(user) if user.attributes.iter().any(|attribute| matches!(
        attribute,
        AlterUserAttribute::AddGroup(_) | AlterUserAttribute::DropGroup(_)
    )))
}

/// Whether one of `policies` allows `action` on a collection with rows of every
/// tenant. A policy that a tenant owns, or that counts only within the caller's
/// tenant, doesn't reach that far.
fn allowed_for_every_tenant(
    policies: &[std::sync::Arc<crate::auth::policies::Policy>],
    action: &str,
    resource: &crate::auth::policies::ResourceRef,
    context: &crate::auth::policies::EvalContext,
) -> bool {
    use crate::auth::policies::{evaluate, Decision, Policy};
    let policies: Vec<Policy> = policies
        .iter()
        .filter(|policy| policy.tenant.is_none())
        .map(|policy| {
            let mut policy = Policy::clone(policy);
            policy.statements.retain(|statement| {
                let condition = statement.condition.as_ref();
                condition.and_then(|condition| condition.tenant_match) != Some(true)
            });
            policy
        })
        .collect();
    matches!(
        evaluate(
            &policies.iter().collect::<Vec<_>>(),
            action,
            resource,
            context
        ),
        Decision::Allow { .. } | Decision::AdminBypass
    )
}

/// What a statement does to a collection, for the callers that
/// [`RedDBRuntime::check_guarded_change`] limits.
#[derive(Clone, Copy, PartialEq)]
pub(in crate::runtime) enum Change {
    /// Adds columns, or adds or drops an index or a tree. It neither shows nor
    /// removes a row, but a unique index can refuse the rows of others.
    Extends,
    /// Drops, empties or alters the collection.
    Alters,
    /// Turns row security or tenancy on or off. That can be stored for a name
    /// before its collection exists.
    Restricts,
    /// Adds or drops a row policy.
    RowPolicy,
}

/// The collection that a statement only extends, and the action that an access
/// policy names for it. For [`changed_collections`] these are no changes.
fn extended_collection(expr: &reddb_rql::ast::QueryExpr) -> Option<(&'static str, &str)> {
    use reddb_rql::ast::QueryExpr;
    match expr {
        QueryExpr::CreateIndex(q) => Some(("create", &q.table)),
        QueryExpr::DropIndex(q) => Some(("drop", &q.table)),
        QueryExpr::CreateTree(q) => Some(("create", &q.collection)),
        QueryExpr::AlterTable(q) => Some(("alter", &q.name)),
        _ => None,
    }
}

/// Work for which the checks per statement ask a user for a role or a policy.
/// A request without a login has neither, so nothing would refuse it.
fn needs_a_login(expr: &reddb_rql::ast::QueryExpr) -> bool {
    use reddb_rql::ast::QueryExpr as Q;
    use reddb_rql::stored_function::FunctionCommand;
    reaches_beyond_a_tenant(expr)
        // A function runs with the rights of whoever calls it.
        || matches!(expr, Q::Function(command) if matches!(
            command.as_ref(),
            FunctionCommand::Create { .. } | FunctionCommand::Drop { .. }
        ))
        || matches!(
            expr,
            Q::Grant { .. }
                | Q::Revoke { .. }
                | Q::CreateUser { .. }
                | Q::AlterUser { .. }
                | Q::CreateIamPolicy { .. }
                | Q::DropIamPolicy { .. }
                | Q::AttachPolicy { .. }
                | Q::DetachPolicy { .. }
                | Q::ShowPolicies { .. }
                | Q::ShowEffectivePermissions { .. }
                | Q::SimulatePolicy { .. }
                | Q::LintPolicy { .. }
                | Q::MigratePolicyMode { .. }
                | Q::SetSecret { .. }
                | Q::DeleteSecret { .. }
                | Q::ShowSecrets { .. }
                // It reads files of a server that an administrator set up.
                | Q::CreateForeignTable { .. }
                // An administrator runs it later.
                | Q::CreateMigration { .. }
                | Q::ExplainMigration { .. }
        )
}

/// The collections that a statement changes beyond their rows, and the action
/// that an access policy names for it. A new index and new columns are left
/// out: they neither show nor remove a row.
fn changed_collections(expr: &reddb_rql::ast::QueryExpr) -> Option<(&'static str, Vec<&str>)> {
    use reddb_rql::ast::{AlterOperation, QueryExpr};
    Some(match expr {
        QueryExpr::DropTable(q) => ("drop", vec![q.name.as_str()]),
        QueryExpr::DropGraph(q) => ("drop", vec![q.name.as_str()]),
        QueryExpr::DropVector(q) => ("drop", vec![q.name.as_str()]),
        QueryExpr::DropDocument(q) => ("drop", vec![q.name.as_str()]),
        QueryExpr::DropKv(q) => ("drop", vec![q.name.as_str()]),
        QueryExpr::DropCollection(q) => ("drop", vec![q.name.as_str()]),
        QueryExpr::DropTimeSeries(q) => ("drop", vec![q.name.as_str()]),
        QueryExpr::DropQueue(q) => ("drop", vec![q.name.as_str()]),
        QueryExpr::DropStream(s) => ("drop", vec![s.name.as_str()]),
        QueryExpr::AlterStream(s) => ("alter", vec![s.name.as_str()]),
        QueryExpr::DropView(q) => ("drop", vec![q.name.as_str()]),
        QueryExpr::DropTree(q) => ("drop", vec![q.collection.as_str()]),
        QueryExpr::DropPolicy(q) => ("drop", vec![q.table.as_str()]),
        QueryExpr::CreatePolicy(q) => ("create", vec![q.table.as_str()]),
        QueryExpr::CreateView(q) => ("create", vec![q.name.as_str()]),
        QueryExpr::Truncate(q) => ("truncate", vec![q.name.as_str()]),
        QueryExpr::AlterQueue(q) => ("alter", vec![q.name.as_str()]),
        QueryExpr::AlterTable(q)
            if !q
                .operations
                .iter()
                .all(|operation| matches!(operation, AlterOperation::AddColumn(_))) =>
        {
            let partitions = q.operations.iter().filter_map(|operation| match operation {
                AlterOperation::AttachPartition { child, .. }
                | AlterOperation::DetachPartition { child } => Some(child.as_str()),
                _ => None,
            });
            ("alter", partitions.chain([q.name.as_str()]).collect())
        }
        _ => return None,
    })
}

/// The materialized views among `names`, or among all of them, that the
/// current caller may not use, and why. A view stores the rows its owner may
/// read. One owned by a tenant therefore stays with that tenant and the
/// platform admins, whatever the policies of another tenant allow.
pub(in crate::runtime) fn refused_views(
    store: &crate::storage::unified::UnifiedStore,
    names: Option<&[&str]>,
) -> RedDBResult<Vec<(String, String)>> {
    if caller_is_platform_admin() {
        return Ok(Vec::new());
    }
    let tenant = credential_tenant();
    let views = crate::runtime::continuous_materialized_view::view_ownership(store, names)?;
    Ok(views
        .into_iter()
        .filter_map(|view| {
            let reason = if view.tenant.is_some() && view.tenant != tenant {
                "belongs to another tenant"
            } else if !view.owned && tenant.is_some() {
                // Nobody can tell which tenant's rows it holds.
                "has no recorded owner; a platform administrator can recreate it with CREATE OR REPLACE MATERIALIZED VIEW"
            } else {
                return None;
            };
            let reason = format!(
                "permission denied: materialized view `{}` {reason}",
                view.name
            );
            Some((view.name, reason))
        })
        .collect())
}

/// Role-tier gate for statements that have no finer-grained resource:
/// `role` must be at least `needed`.
fn require_role_tier(
    username: &str,
    role: crate::auth::Role,
    needed: crate::auth::Role,
    statement: &str,
) -> Result<(), String> {
    if role >= needed {
        Ok(())
    } else {
        Err(format!(
            "principal=`{username}` role=`{role:?}` cannot issue {statement} (requires {needed:?})"
        ))
    }
}

/// Statements whose rights are checked, in part or in whole, only while they
/// run: [`RedDBRuntime::check_query_privilege`] lets some of them pass that are
/// refused later. Their plans say nothing about how they run.
fn checked_while_it_runs(expr: &reddb_rql::ast::QueryExpr) -> bool {
    use reddb_rql::ast::QueryExpr;
    match expr {
        QueryExpr::Explain(explain) => checked_while_it_runs(&explain.inner),
        QueryExpr::SetConfig { .. }
        | QueryExpr::ShowConfig { .. }
        | QueryExpr::SetSecret { .. }
        | QueryExpr::DeleteSecret { .. }
        | QueryExpr::ShowSecrets { .. }
        | QueryExpr::SetKv { .. }
        | QueryExpr::DeleteKv { .. }
        | QueryExpr::SetTenant { .. }
        | QueryExpr::CopyFrom { .. }
        | QueryExpr::VcsCommand { .. }
        | QueryExpr::KvCommand { .. }
        | QueryExpr::ConfigCommand { .. } => true,
        _ => false,
    }
}

/// Human label for the statement families the tier gate names in its
/// denial message.
fn statement_family(expr: &reddb_rql::ast::QueryExpr) -> &'static str {
    use reddb_rql::ast::QueryExpr;
    match expr {
        QueryExpr::Scrub { .. } => "SCRUB",
        QueryExpr::MaintenanceCommand { .. } => "a maintenance command",
        QueryExpr::EventsBackfill { .. } => "EVENTS BACKFILL",
        QueryExpr::ForkStore { .. } => "FORK STORE",
        QueryExpr::PromoteFork { .. } => "PROMOTE FORK",
        QueryExpr::DropFork { .. } => "DROP FORK",
        QueryExpr::ShowSecrets { .. } => "SHOW SECRETS",
        QueryExpr::CreateVcsRef { .. } => "CREATE REF",
        QueryExpr::DropVcsRef { .. } => "DROP REF",
        _ => "this statement",
    }
}

impl RedDBRuntime {
    /// The checks every row insert passes before it touches storage: the
    /// instance accepts writes, the caller may insert, the table is not waiting
    /// for a repair, and a ledger only takes rows that SQL sealed. Each function
    /// that stores client rows must call this itself, because fast paths skip
    /// the general executor.
    pub(crate) fn admit_row_insert(&self, collection: &str) -> RedDBResult<()> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, collection)?;
        self.check_legacy_uuid_writable(collection)?;
        if crate::runtime::execution_context::SqlInsertScope::covers(collection) {
            return Ok(());
        }
        let db = self.db();
        if crate::runtime::blockchain_kind::try_is_chain_for_db(&db, collection)?
            || crate::runtime::signed_writes_kind::try_is_signed(&db.store(), collection)?
        {
            return Err(RedDBError::InvalidOperation(format!(
                "collection '{collection}' is a ledger or needs signed rows; use SQL INSERT, which seals and verifies each row"
            )));
        }
        Ok(())
    }

    /// Refuse a caller who may not insert into `collection`, or whose row sets a
    /// column which a policy denies them for INSERT. SQL checks both before it
    /// runs; this is for rows that arrive another way. Call it with the columns
    /// the caller sent, before defaults and the tenant column are filled in, and
    /// before looking for double keys: the refusal must not tell whether a key
    /// exists.
    pub(crate) fn check_insert_columns<'a>(
        &self,
        collection: &str,
        columns: impl Iterator<Item = &'a str>,
    ) -> RedDBResult<()> {
        if crate::runtime::execution_context::SqlInsertScope::covers(collection) {
            return Ok(());
        }
        if current_auth_identity().is_some() {
            self.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, collection)?;
        }
        // `admit_row_insert` decides about the table itself.
        self.refuse_denied_columns("insert", collection, || {
            let columns: std::collections::BTreeSet<&str> = columns.collect();
            columns.into_iter().map(str::to_string).collect()
        })
    }

    /// The same for the columns that a patch by row id names. The caller has
    /// already been checked for the table.
    pub(in crate::runtime) fn check_update_columns(
        &self,
        collection: &str,
        columns: &std::collections::BTreeSet<String>,
    ) -> RedDBResult<()> {
        self.refuse_denied_columns("update", collection, || columns.iter().cloned().collect())
    }

    fn refuse_denied_columns(
        &self,
        action: &str,
        collection: &str,
        columns: impl FnOnce() -> Vec<String>,
    ) -> RedDBResult<()> {
        let Some((username, outcome)) = self.write_column_outcome(action, collection, columns)
        else {
            return Ok(());
        };
        match outcome.columns.iter().find(|column| {
            matches!(
                column.raw_decision,
                crate::auth::policies::Decision::Deny { .. }
            )
        }) {
            Some(denied) => Err(RedDBError::Query(format!(
                "principal=`{username}` action=`{action}` resource=`{}:{}` denied by IAM policy",
                denied.resource.kind, denied.resource.name
            ))),
            None => Ok(()),
        }
    }

    /// What the caller's policies say about writing `columns`. `None` when no
    /// policy applies: no login, or a server without policies.
    pub(in crate::runtime) fn write_column_outcome(
        &self,
        action: &str,
        table: &str,
        columns: impl FnOnce() -> Vec<String>,
    ) -> Option<(String, crate::auth::ColumnPolicyOutcome)> {
        let auth_store = self.inner.auth_store.read().clone()?;
        if !auth_store.iam_authorization_enabled() {
            return None;
        }
        let (username, role) = current_auth_identity()?;
        let principal = caller_account(&username);
        let request = crate::auth::ColumnAccessRequest {
            action: action.to_string(),
            schema: None,
            table: table.to_string(),
            columns: columns(),
        };
        let ctx = runtime_iam_context(role, &principal, current_tenant().as_deref());
        let outcome = auth_store.check_column_projection_authz(&principal, &request, &ctx);
        Some((username, outcome))
    }

    pub(crate) fn check_collection_privilege(
        &self,
        action: reddb_rql::ast::PolicyAction,
        collection: &str,
    ) -> RedDBResult<()> {
        // The retired `red_config` must never resolve to red.config through
        // an API, for any caller.
        if crate::runtime::impl_kv::is_retired_config_alias(collection) {
            return Err(crate::runtime::impl_kv::retired_config_alias_error());
        }
        let collection =
            reddb_engine::storage::system_collection_names::canonical_or_self(collection);
        if crate::runtime::execution_context::VisitorInsert::active()
            && (action != reddb_rql::ast::PolicyAction::Insert
                || !crate::runtime::execution_context::VisitorInsert::permits(collection))
        {
            return Err(RedDBError::Query(
                "visitor operation denied by IAM policy".into(),
            ));
        }
        // red.config has its own rules and messages below.
        if !crate::runtime::impl_kv::is_red_config_name(collection) {
            check_system_catalog_access(collection, action != reddb_rql::ast::PolicyAction::Select)
                .map_err(RedDBError::Query)?;
            self.check_stored_lists(collection)
                .map_err(RedDBError::Query)?;
        }
        self.check_view_tenant(&[collection])
            .map_err(RedDBError::Query)?;
        self.check_masked_views(&[collection])
            .map_err(|reason| RedDBError::Query(format!("permission denied: {reason}")))?;
        let Some((username, role)) = current_auth_identity() else {
            // An anonymous request on a server with auth enabled never
            // reaches red.config through the generic surfaces.
            if crate::runtime::execution_context::anonymous_request_active()
                && crate::runtime::impl_kv::is_red_config_name(collection)
            {
                return Err(RedDBError::Query(
                    "permission denied: an anonymous caller cannot access system collection `red.config`; authenticate first".into(),
                ));
            }
            return Ok(());
        };
        // red.config is a system collection: generic entity, row, scan and
        // SQL access would bypass the config gate (admin-only namespaces,
        // login-protection bounds, redaction). It names the collections of
        // every tenant, so only a platform administrator reads it; nobody
        // writes it here (SET CONFIG and the config API are the way in).
        if crate::runtime::impl_kv::is_red_config_name(collection) {
            return match action {
                reddb_rql::ast::PolicyAction::Select if caller_is_platform_admin() => Ok(()),
                reddb_rql::ast::PolicyAction::Select => Err(RedDBError::Query(format!(
                    "permission denied: principal=`{username}` cannot read system collection `red.config`; use SHOW CONFIG or the /config API"
                ))),
                _ => Err(RedDBError::Query(format!(
                    "permission denied: principal=`{username}` cannot write system collection `red.config`; use SET CONFIG or the /config API"
                ))),
            };
        }
        let (action_name, allowed_by_role) = match action {
            reddb_rql::ast::PolicyAction::Select => ("select", role.can_read()),
            reddb_rql::ast::PolicyAction::Insert => ("insert", role.can_write()),
            reddb_rql::ast::PolicyAction::Update => ("update", role.can_write()),
            reddb_rql::ast::PolicyAction::Delete => ("delete", role.can_write()),
        };
        if !allowed_by_role {
            return Err(RedDBError::Query(format!(
                "principal=`{username}` role=`{role:?}` cannot {action_name} collection `{collection}`"
            )));
        }

        self.check_collection_iam_privilege(action_name, collection, &username, role)?;
        if action == reddb_rql::ast::PolicyAction::Select {
            self.check_config_entries(&[collection])
                .map_err(RedDBError::Query)?;
        }
        Ok(())
    }

    /// Refuse the lists that hold names or values out of other collections to a
    /// caller who may not read all of those.
    pub(in crate::runtime) fn check_stored_lists(&self, name: &str) -> Result<(), String> {
        let name = reddb_engine::storage::system_collection_names::canonical_or_self(name);
        let is_name = |list: &&str| list.eq_ignore_ascii_case(name);
        let mut lists = NAME_LISTS.iter().chain(&SERIES_LISTS).chain([&VALUE_LIST]);
        if lists.any(&is_name) && self.closed_stored_lists().iter().any(is_name) {
            return Err(format!(
                "permission denied: `{name}` shows names or values of many collections, and you may not read all of them"
            ));
        }
        Ok(())
    }

    /// The lists that [`Self::check_stored_lists`] refuses to the caller.
    pub(in crate::runtime) fn closed_stored_lists(&self) -> Vec<&'static str> {
        if current_auth_identity().is_none() {
            return Vec::new();
        }
        let db = self.inner.db.snapshot();
        let is_series = |name: &str| {
            db.collection_contract_arc(name).is_some_and(|contract| {
                matches!(
                    contract.declared_model,
                    crate::catalog::CollectionModel::TimeSeries(_)
                )
            })
        };
        let (mut names, mut values, mut series) = (false, false, false);
        for collection in &db.store().list_collections() {
            if crate::runtime::impl_ddl::is_system_schema_name(collection) {
                continue;
            }
            let closed = self
                .check_collection_privilege(reddb_rql::ast::PolicyAction::Select, collection)
                .is_err();
            let part = closed
                || crate::runtime::rls_injection::rls_is_enabled(self, collection)
                || self.masking_plan_for_caller(collection).is_some()
                || self.denied_columns(collection).is_some();
            names |= closed;
            values |= part;
            series |= part && !series && is_series(collection);
            if names && series {
                break;
            }
        }
        let mut lists = Vec::new();
        if names {
            lists.extend(NAME_LISTS);
        }
        if values {
            lists.push(VALUE_LIST);
        }
        if series {
            lists.extend(SERIES_LISTS);
        }
        lists
    }

    /// `GET`, `LIST` and `HISTORY CONFIG` apply `config:read` entry by entry.
    /// Any other read takes a CONFIG collection as a whole, so a single denied
    /// entry refuses it.
    fn check_config_entries(&self, collections: &[&str]) -> Result<(), String> {
        use crate::auth::policies::{evaluate, ActionPattern, Decision, Effect, Policy};

        let auth_store = self.inner.auth_store.read().clone();
        let (Some(auth_store), Some((username, role))) = (auth_store, current_auth_identity())
        else {
            return Ok(());
        };
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }
        let tenant = current_tenant();
        let principal = caller_account(&username);
        let policies = auth_store.effective_policies(&principal);
        let policies: Vec<&Policy> = policies.iter().map(AsRef::as_ref).collect();
        let denies_reads = policies
            .iter()
            .flat_map(|policy| &policy.statements)
            .filter(|statement| statement.effect == Effect::Deny)
            .flat_map(|statement| &statement.actions)
            .any(|action| match action {
                ActionPattern::Wildcard => true,
                ActionPattern::Exact(action) => action == "config:read",
                ActionPattern::Prefix(prefix) => prefix == "config",
            });
        if !denies_reads {
            return Ok(());
        }
        let context = runtime_iam_context(role, &principal, tenant.as_deref());
        let db = self.inner.db.snapshot();
        for collection in collections {
            if crate::runtime::impl_kv::is_red_config_name(collection)
                || db
                    .collection_contract_arc(collection)
                    .is_none_or(|contract| {
                        contract.declared_model != crate::catalog::CollectionModel::CONFIG
                    })
            {
                continue;
            }
            let Some(manager) = db.store().get_collection(collection) else {
                continue;
            };
            let mut keys = std::collections::HashSet::new();
            let mut denied = false;
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    let key = match &entity.data {
                        crate::storage::EntityData::Row(row) => match row.get_field("key") {
                            Some(reddb_types::Value::Text(key)) => Some(key.to_string()),
                            _ => None,
                        },
                        _ => None,
                    };
                    // An entry that cannot be named cannot be cleared either.
                    denied = key.is_none_or(|key| {
                        if keys.contains(&key) {
                            return false;
                        }
                        let mut entry = config_entry_resource(collection, &key);
                        if let Some(tenant) = &tenant {
                            entry = entry.with_tenant(tenant.clone());
                        }
                        keys.insert(key);
                        matches!(
                            evaluate(&policies, "config:read", &entry, &context),
                            Decision::Deny { .. }
                        )
                    });
                    !denied
                })
                .map_err(|error| error.to_string())?;
            if denied {
                return Err(format!(
                    "principal=`{username}` action=`config:read` resource=`config:{collection}.*` denied by IAM policy for at least one entry; LIST CONFIG {collection} returns the permitted ones"
                ));
            }
        }
        Ok(())
    }

    fn check_view_tenant(&self, names: &[&str]) -> Result<(), String> {
        if self.authentication_enabled().is_none() {
            return Ok(());
        }
        // `CREATE OR REPLACE` changes the definition under this lock.
        let _views = self.inner.views.hold();
        refused_views(self.inner.db.snapshot().store().as_ref(), Some(names))
            .map_err(|error| error.to_string())?
            .into_iter()
            .next()
            .map_or(Ok(()), |(_, reason)| Err(reason))
    }

    /// Gate one keyed or probabilistic command on its collection. With
    /// `require_grant` the caller needs a grant; without it only a denial
    /// refuses, because the command's own path asks for the grant.
    fn check_keyed_privilege(
        &self,
        auth_store: &crate::auth::store::AuthStore,
        ctx: &crate::auth::privileges::AuthzContext<'_>,
        action: crate::auth::privileges::Action,
        collection: &str,
        also: Option<(&str, crate::auth::policies::ResourceRef)>,
        require_grant: bool,
    ) -> Result<(), String> {
        let resource = crate::auth::privileges::Resource::table_from_name(collection);
        if !auth_store.iam_authorization_enabled() {
            return auth_store
                .check_grant(ctx, action, &resource)
                .map_err(|error| error.to_string());
        }
        let action = legacy_action_to_iam(action);
        match collection_verdict(
            auth_store,
            &caller_account(ctx.principal),
            ctx.effective_role,
            current_tenant().as_deref(),
            action,
            collection,
            also,
        ) {
            CollectionVerdict::Allowed => Ok(()),
            CollectionVerdict::Unstated if !require_grant => Ok(()),
            _ => Err(format!(
                "principal=`{}` action=`{action}` resource=`collection:{collection}` denied by IAM policy",
                ctx.principal
            )),
        }
    }

    /// Authorize a graph call that did not come from a statement exactly as
    /// the equivalent `GRAPH` statement.
    pub(crate) fn authorize_graph_command(
        &self,
        command: reddb_rql::ast::GraphCommand,
    ) -> RedDBResult<()> {
        self.check_query_privilege(&reddb_rql::ast::QueryExpr::GraphCommand(command))
            .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))
    }

    /// [`Self::authorize_graph_command`] for calls that walk the graph. Only
    /// the kind of command decides, not its arguments.
    pub(crate) fn authorize_graph_traversal(&self) -> RedDBResult<()> {
        self.authorize_graph_command(reddb_rql::ast::GraphCommand::Neighborhood {
            source: String::new(),
            depth: 0,
            direction: String::new(),
            edge_labels: None,
        })
    }

    /// Keep only the collections whose nodes and edges the caller may read in
    /// a graph. A graph spans every collection, so a `graph:*` privilege
    /// admits the caller to all of them except those a policy denies by name.
    /// Without that privilege each collection needs its own `select`.
    pub(in crate::runtime) fn retain_graph_readable(&self, collections: &mut Vec<String>) {
        use crate::auth::privileges::{Action, AuthzContext, Resource};

        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return;
        };
        let Some((username, role)) = current_auth_identity() else {
            return;
        };
        let tenant = current_tenant();
        let principal = caller_account(&username);
        if !auth_store.iam_authorization_enabled() {
            let ctx = AuthzContext::of(&principal, role);
            collections.retain(|name| {
                auth_store
                    .check_grant(&ctx, Action::Select, &Resource::table_from_name(name))
                    .is_ok()
            });
            return;
        }
        let whole_graph = ["graph:read", "graph:traverse", "graph:algorithm:run"]
            .into_iter()
            .any(|action| {
                self.check_graph_op_privilege(
                    &auth_store,
                    &principal,
                    role,
                    tenant.as_deref(),
                    action,
                )
                .is_ok()
            });
        collections.retain(|name| {
            let graph = crate::auth::policies::ResourceRef::new("graph", name.as_str());
            match collection_verdict(
                &auth_store,
                &principal,
                role,
                tenant.as_deref(),
                "select",
                name,
                Some(("select", graph)),
            ) {
                CollectionVerdict::Allowed => true,
                CollectionVerdict::Unstated => whole_graph,
                CollectionVerdict::Denied => false,
            }
        });
    }

    /// Whether the statement fills a materialized view from the universal
    /// source, directly or through other views.
    fn materializes_universal_source(&self, expr: &reddb_rql::ast::QueryExpr) -> bool {
        use crate::runtime::impl_core_result_cache_scopes::{
            collect_table_refs, reads_universal_source,
        };
        use reddb_rql::ast::QueryExpr;

        let views = self.inner.views.read();
        let mut pending: Vec<&QueryExpr> = Vec::new();
        match expr {
            QueryExpr::CreateView(view) if view.materialized => pending.push(&view.query),
            QueryExpr::RefreshMaterializedView(refresh) => {
                pending.extend(views.get(&refresh.name).map(|view| view.query.as_ref()))
            }
            _ => return false,
        }
        let mut seen = HashSet::new();
        while let Some(query) = pending.pop() {
            if reads_universal_source(query) {
                return true;
            }
            let mut tables = collect_table_refs(query);
            collect_nested_read_tables(query, &mut tables);
            for table in tables {
                if let Some(view) = views.get(&table) {
                    if seen.insert(table) {
                        pending.push(view.query.as_ref());
                    }
                }
            }
        }
        false
    }

    /// How the current caller may read `collection` through the universal
    /// source (`FROM any`), or `None` when `SELECT * FROM <collection>` would
    /// be refused. Anything that cannot be decided is refused.
    pub(in crate::runtime) fn universal_collection_reader(
        &self,
        collection: &str,
    ) -> Option<UniversalCollectionReader> {
        use reddb_rql::ast::{QueryExpr, TableQuery};

        if crate::runtime::execution_context::system_collections_hidden_from_current_caller()
            && crate::runtime::impl_ddl::is_system_schema_name(collection)
        {
            return None;
        }
        // The gate of the statement that names the collection: the vault
        // rule, table and column policies or table grants, system names.
        let db = self.inner.db.snapshot();
        let model = db
            .collection_contract_arc(collection)
            .map(|contract| contract.declared_model);
        let direct = QueryExpr::Table(TableQuery::new(collection));
        if model == Some(crate::catalog::CollectionModel::VAULT)
            || self.check_query_privilege(&direct).is_err()
        {
            return None;
        }
        let mut columns = None;
        let auth_store = self.inner.auth_store.read().clone();
        if let (Some(auth_store), Some((username, role))) = (auth_store, current_auth_identity()) {
            if auth_store.iam_authorization_enabled() {
                let tenant = current_tenant();
                let principal = caller_account(&username);
                let verdict = collection_verdict(
                    &auth_store,
                    &principal,
                    role,
                    tenant.as_deref(),
                    "select",
                    collection,
                    None,
                );
                if verdict != CollectionVerdict::Allowed {
                    return None;
                }
                columns = Some(ColumnGate {
                    auth_store,
                    principal,
                    role,
                    tenant,
                    config: model == Some(crate::catalog::CollectionModel::CONFIG),
                    decided: Default::default(),
                });
            }
        }
        // Each row is a whole row. With a pattern, only some rows are left out.
        let denied = self.check_whole_rows(collection).ok()?;
        // Before the scan. A policy that fails hides the whole collection.
        if let Err(error) =
            self.prepare_row_policies(collection, &[reddb_rql::ast::PolicyAction::Select])
        {
            tracing::error!(%error, collection, "row policy could not be checked");
            return None;
        }
        Some(UniversalCollectionReader {
            runtime: self.clone(),
            collection: collection.to_string(),
            schema: db
                .store()
                .get_collection(collection)
                .and_then(|manager| manager.column_schema()),
            row_policies: crate::runtime::rls_injection::rls_is_enabled(self, collection),
            columns,
            denied,
        })
    }

    #[inline(never)]
    fn check_collection_iam_privilege(
        &self,
        action_name: &str,
        collection: &str,
        username: &str,
        role: crate::auth::Role,
    ) -> RedDBResult<()> {
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }

        let tenant = current_tenant();
        let principal = caller_account(username);
        let mut resource = crate::auth::policies::ResourceRef::new("collection", collection);
        if let Some(tenant) = tenant.as_deref() {
            resource = resource.with_tenant(tenant);
        }
        let context = runtime_iam_context(role, &principal, tenant.as_deref());
        let policies = auth_store.effective_policies(&principal);
        let policy_refs: Vec<&crate::auth::policies::Policy> =
            policies.iter().map(AsRef::as_ref).collect();
        let mut decisions = vec![crate::auth::policies::evaluate(
            &policy_refs,
            action_name,
            &resource,
            &context,
        )];
        let is_table = self
            .db()
            .collection_contract_arc(collection)
            .is_some_and(|contract| {
                contract.declared_model == crate::catalog::CollectionModel::TABLE
            });
        let mut table = crate::auth::policies::ResourceRef::new("table", collection);
        if let Some(tenant) = tenant.as_deref() {
            table = table.with_tenant(tenant);
        }
        let table_decision =
            crate::auth::policies::evaluate(&policy_refs, action_name, &table, &context);
        // A `table:` grant covers table collections only, but a `table:`
        // denial names the collection whatever its model.
        if is_table || matches!(table_decision, crate::auth::policies::Decision::Deny { .. }) {
            decisions.push(table_decision);
        }
        if decisions
            .iter()
            .any(|decision| matches!(decision, crate::auth::policies::Decision::Deny { .. }))
        {
            return Err(RedDBError::Query(format!(
                "principal=`{principal}` action=`{action_name}` resource=`collection:{collection}` denied by IAM policy"
            )));
        }
        if decisions.iter().any(|decision| {
            matches!(
                decision,
                crate::auth::policies::Decision::Allow { .. }
                    | crate::auth::policies::Decision::AdminBypass
            )
        }) || auth_store.check_policy_authz_with_role(
            &principal,
            action_name,
            &resource,
            &context,
            role,
        ) {
            Ok(())
        } else {
            Err(RedDBError::Query(format!(
                "principal=`{principal}` action=`{action_name}` resource=`collection:{collection}` denied by IAM policy"
            )))
        }
    }

    pub(in crate::runtime) fn validate_vault_table_access(
        &self,
        expr: &reddb_rql::ast::QueryExpr,
    ) -> RedDBResult<()> {
        use reddb_rql::ast::QueryExpr;
        let mut tables = Vec::new();
        collect_nested_read_tables(expr, &mut tables);
        if matches!(
            expr,
            QueryExpr::Table(_)
                | QueryExpr::Join(_)
                | QueryExpr::Hybrid(_)
                | QueryExpr::Vector(_)
                | QueryExpr::Graph(_)
                | QueryExpr::Path(_)
                | QueryExpr::Insert(_)
                | QueryExpr::Update(_)
                | QueryExpr::Delete(_)
        ) {
            tables.extend(crate::runtime::impl_core::collect_table_refs(expr));
        }
        if tables.iter().any(|table| {
            self.inner
                .db
                .snapshot()
                .collection_contract_arc(table)
                .is_some_and(|contract| {
                    contract.declared_model == crate::catalog::CollectionModel::VAULT
                })
        }) {
            return Err(RedDBError::Query(
                "access vault entries through $secrets or VAULT commands".into(),
            ));
        }
        Ok(())
    }

    /// Whether [`Self::import_dump_row`] is writing to `table` on this thread.
    pub(crate) fn importing_dump(&self, table: &str) -> bool {
        DUMP_IMPORT.with(|slot| slot.borrow().as_ref().is_some_and(|row| row.0 == table))
    }

    /// Whether that row brings its own expiry time, which can also be "never".
    /// The default time to live of `table` doesn't apply to it then.
    pub(crate) fn importing_own_expiry(&self, table: &str) -> bool {
        DUMP_IMPORT.with(|slot| {
            slot.borrow()
                .as_ref()
                .is_some_and(|row| row.0 == table && row.1)
        })
    }

    /// Write one row of an offline dump, system collections included. This is
    /// for `red restore`, which owns the database file. No request path may
    /// call it, and it refuses to act for a caller of the server.
    ///
    /// The row keeps the values that the server fills in for new ones: identity
    /// columns and `timestamps = true`. Foreign keys aren't checked here,
    /// because a parent can come later: [`Self::check_imported_references`].
    /// With `own_expiry`, a row without an expiry time never expires.
    /// It also keeps a vector of another length than its `VECTOR(n)`.
    pub fn import_dump_row(
        &self,
        row: reddb_rql::ast::InsertQuery,
        own_expiry: bool,
    ) -> RedDBResult<crate::runtime::RuntimeQueryResult> {
        struct Reset(Option<(String, bool)>);
        impl Drop for Reset {
            fn drop(&mut self) {
                DUMP_IMPORT.with(|slot| *slot.borrow_mut() = self.0.take());
            }
        }

        if current_auth_identity().is_some()
            || crate::runtime::execution_context::anonymous_request_active()
        {
            return Err(RedDBError::Query(
                "permission denied: only an offline restore can import dumped rows".into(),
            ));
        }
        let _reset =
            Reset(DUMP_IMPORT.with(|slot| slot.replace(Some((row.table.clone(), own_expiry)))));
        self.execute_query_expr(reddb_rql::ast::QueryExpr::Insert(row))
    }

    /// Shared by the embedded tree adapter and the native server handlers.
    pub(crate) fn authorize_statement(&self, expr: &reddb_rql::ast::QueryExpr) -> RedDBResult<()> {
        self.check_query_privilege(expr)
            .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))
    }

    /// Check that the current caller may run `expr`.
    pub(crate) fn check_query_privilege(
        &self,
        expr: &reddb_rql::ast::QueryExpr,
    ) -> Result<(), String> {
        self.check_statement_privilege(expr)?;
        // Last, so a caller without the privilege learns nothing about masks.
        self.check_masked_columns(expr)
    }

    /// Check that the current caller may see the plan of `expr`: whoever may
    /// not run a statement may not see its plan either.
    pub(crate) fn check_plan_privilege(
        &self,
        expr: &reddb_rql::ast::QueryExpr,
    ) -> Result<(), String> {
        self.check_query_privilege(expr)?;
        if checked_while_it_runs(expr) && !caller_is_platform_admin() {
            return Err(
                "only an administrator without a tenant can see the plan of this statement".into(),
            );
        }
        Ok(())
    }

    /// Refuse what the role of the caller does not decide: administrator work
    /// without a login or beyond the caller's tenant, and a change to a
    /// collection with row policies or tenancy. The policies are all that
    /// protects its rows from the other users who may write to it.
    fn check_administrator_statement(
        &self,
        auth_store: &crate::auth::store::AuthStore,
        expr: &reddb_rql::ast::QueryExpr,
    ) -> Result<(), String> {
        if caller_is_platform_admin() {
            return Ok(());
        }
        let identity = current_auth_identity();
        if identity.is_none() && needs_a_login(expr) {
            return Err("this needs a login".into());
        }
        if credential_tenant().is_some() && reaches_beyond_a_tenant(expr) {
            return Err(
                "this reaches beyond one tenant; only an administrator without a tenant can do it"
                    .into(),
            );
        }
        if credential_tenant().is_some() && changes_a_group(expr) {
            return Err(
                "groups belong to the whole server; only an administrator without a tenant can change who is in them"
                    .into(),
            );
        }
        use reddb_rql::ast::{AlterOperation, QueryExpr};
        let Some((action, collections)) = changed_collections(expr) else {
            return match extended_collection(expr) {
                Some((action, name)) => {
                    self.check_guarded_change(auth_store, action, &[name], Change::Extends)
                }
                None => Ok(()),
            };
        };
        let change = match expr {
            QueryExpr::CreatePolicy(_) | QueryExpr::DropPolicy(_) => Change::RowPolicy,
            QueryExpr::AlterTable(q)
                if q.operations.iter().any(|operation| {
                    matches!(
                        operation,
                        AlterOperation::EnableRowLevelSecurity
                            | AlterOperation::DisableRowLevelSecurity
                            | AlterOperation::EnableTenancy { .. }
                            | AlterOperation::DisableTenancy
                    )
                }) =>
            {
                Change::Restricts
            }
            _ => Change::Alters,
        };
        self.check_guarded_change(auth_store, action, &collections, change)
    }

    /// Refuse `action` on a collection with row policies or tenancy to everyone
    /// but an administrator without a tenant and a user whose access policy
    /// allows it. The same holds for a user of a tenant and every collection
    /// without a certain record that this tenant created it: one of another
    /// tenant or of the server, or one from before RedDB stored such a record.
    /// It needs a policy that counts for every tenant. The refusal is the same
    /// for all of them, so that it doesn't tell which of these it is.
    pub(in crate::runtime) fn check_guarded_change(
        &self,
        auth_store: &crate::auth::store::AuthStore,
        action: &str,
        collections: &[&str],
        change: Change,
    ) -> Result<(), String> {
        if caller_is_platform_admin() {
            return Ok(());
        }
        let identity = current_auth_identity();
        let own_tenant = credential_tenant();
        let db = self.db();
        for &name in collections {
            // Up to v1.62.26 only the definition of a materialized view named
            // the tenant that made it.
            let owner_of_view = || {
                let store = db.store();
                let views = crate::runtime::continuous_materialized_view::view_ownership(
                    store.as_ref(),
                    Some(&[name]),
                );
                views.ok()?.into_iter().find_map(|view| view.tenant)
            };
            let owner = own_tenant.as_ref().and_then(|_| {
                crate::runtime::red_schema::collection_creator(&db, name)
                    .or_else(|| owner_of_view().map(Some))
            });
            let recorded = owner.is_some();
            let shared = own_tenant.is_some() && owner.flatten() != own_tenant;
            let restricted = self.is_rls_enabled(name);
            // `CREATE VIEW` and `DROP TABLE IF EXISTS` can name what isn't there.
            let exists = || {
                db.store().get_collection(name).is_some()
                    || db.collection_contract_arc(name).is_some()
            };
            let checked = match change {
                Change::Extends => shared && (restricted || recorded),
                Change::Alters => restricted || shared && exists(),
                Change::Restricts => restricted || shared,
                // Also before row security is on: a policy that is there
                // already counts from the moment an administrator turns it on.
                Change::RowPolicy => true,
            };
            if !checked {
                continue;
            }
            // The role alone is not enough here, also where it still counts for
            // callers without an access policy.
            let allowed = auth_store.iam_authorization_enabled()
                && identity.as_ref().is_some_and(|(username, role)| {
                    let tenant = current_tenant();
                    let mut resource =
                        crate::auth::policies::ResourceRef::new("collection", name.to_string());
                    if let Some(tenant) = &tenant {
                        resource = resource.with_tenant(tenant.clone());
                    }
                    let user = caller_account(username);
                    let context = runtime_iam_context(*role, &user, tenant.as_deref());
                    auth_store.check_policy_authz(&user, action, &resource, &context)
                        && (!shared
                            || allowed_for_every_tenant(
                                &auth_store.effective_policies(&user),
                                action,
                                &resource,
                                &context,
                            ))
                });
            if !allowed {
                let reason = if restricted {
                    format!("`{name}` has row policies or tenancy")
                } else if shared {
                    format!("`{name}` has no record that your tenant created it")
                } else {
                    "a row policy decides who sees which rows".to_string()
                };
                let reach = if shared { " for every tenant" } else { "" };
                return Err(format!(
                    "{reason}{ASK_ADMINISTRATOR} with an access policy for `{action}` on `collection:{name}`{reach}"
                ));
            }
        }
        Ok(())
    }

    /// Project a `QueryExpr` to the (action, resource) pair the
    /// privilege engine cares about. Returns `Ok(())` for statements
    /// that don't touch user data (transaction control, SHOW, SET, etc.).
    fn check_statement_privilege(&self, expr: &reddb_rql::ast::QueryExpr) -> Result<(), String> {
        use crate::auth::privileges::{Action, AuthzContext, Resource};
        use reddb_rql::ast::{
            ConfigCommand, KvCommand, ProbabilisticCommand, QueryExpr, TreeCommand,
        };

        // No auth store wired (embedded mode / fresh DB / tests) → bypass.
        // The bootstrap path itself goes through `execute_query` so this
        // is the only sensible default; once auth is wired, the gate
        // becomes active.
        let auth_store = self.inner.auth_store.read().clone();
        let identity = current_auth_identity();
        // Every table the statement reads, subqueries and joins included:
        // the retired `red_config` is refused for any caller, and the
        // red.config system collection to anyone but a platform administrator.
        let table_refs = super::super::impl_core_result_cache_scopes::collect_table_refs(expr);
        if table_refs
            .iter()
            .any(|table| crate::runtime::impl_kv::is_retired_config_alias(table))
        {
            return Err(crate::runtime::impl_kv::retired_config_alias_error().to_string());
        }
        // Keyed `GET`/`LIST`/`PUT CONFIG red.config` is the config surface
        // itself: it has its own gate (`config:read`/`config:write`, the
        // admin-only namespaces and redaction), so only table reads of
        // red.config are refused here.
        let config_surface = matches!(expr, QueryExpr::ConfigCommand(_));
        // The same for `VAULT` commands: each one checks the `vault:*`
        // capability of the keys it names.
        let vault_surface = matches!(
            expr,
            QueryExpr::KvCommand(
                KvCommand::Reveal { .. }
                    | KvCommand::History { .. }
                    | KvCommand::Rotate { .. }
                    | KvCommand::Purge { .. }
                    | KvCommand::Put {
                        model: crate::catalog::CollectionModel::VAULT,
                        ..
                    }
                    | KvCommand::Delete {
                        model: crate::catalog::CollectionModel::VAULT,
                        ..
                    }
                    | KvCommand::Get {
                        model: crate::catalog::CollectionModel::VAULT,
                        ..
                    }
                    | KvCommand::List {
                        model: crate::catalog::CollectionModel::VAULT,
                        ..
                    }
                    | KvCommand::Watch {
                        model: crate::catalog::CollectionModel::VAULT,
                        ..
                    }
            )
        );
        if auth_store.is_some()
            && !config_surface
            && !caller_is_platform_admin()
            && table_refs
                .iter()
                .any(|table| crate::runtime::impl_kv::is_red_config_name(table))
        {
            let caller = match identity.as_ref() {
                Some((username, role)) => format!("principal=`{username}` role=`{role:?}`"),
                None => "an anonymous caller".to_string(),
            };
            return Err(format!(
                "permission denied: {caller} cannot read system collection `red.config`; use SHOW CONFIG or the /config API"
            ));
        }
        // By the parsed name, so quoting it makes no difference. No caller at
        // all writes a system collection with a statement; only the engine
        // expires its rows and `red restore` imports them with one.
        if statement_write_targets(expr).into_iter().any(|name| {
            crate::runtime::impl_ddl::is_system_schema_name(name)
                && !crate::runtime::retention_sweeper::is_retention_delete(name)
                && !self.importing_dump(name)
        }) {
            return Err(crate::runtime::red_schema::READ_ONLY_ERROR.into());
        }
        if auth_store.is_some() && !config_surface {
            let mut read = Vec::new();
            collect_nested_read_tables(expr, &mut read);
            for table in table_refs.iter().chain(&read) {
                // In a statement, the documented views have their own rules,
                // even where a stored collection has the same name.
                if !(crate::runtime::impl_kv::is_red_config_name(table)
                    || crate::runtime::red_schema::is_virtual_table(table)
                    || (vault_surface && table == "red.vault"))
                {
                    check_system_catalog_access(table, false)?;
                    self.check_stored_lists(table)?;
                }
            }
            let names: Vec<&str> = table_refs
                .iter()
                .chain(&read)
                .map(String::as_str)
                .chain(statement_write_targets(expr))
                .collect();
            self.check_view_tenant(&names)?;
            // Statements that read the collection they name.
            let own_reads = match expr {
                QueryExpr::Table(_)
                | QueryExpr::Join(_)
                | QueryExpr::Path(_)
                | QueryExpr::Vector(_)
                | QueryExpr::Hybrid(_)
                | QueryExpr::SearchCommand(_)
                | QueryExpr::Ask(_)
                | QueryExpr::CreateView(_)
                | QueryExpr::Update(_)
                | QueryExpr::Delete(_) => true,
                QueryExpr::Insert(insert) => insert.returning.is_some(),
                _ => false,
            };
            let reads: Vec<&str> = own_reads
                .then_some(&table_refs)
                .into_iter()
                .flatten()
                .chain(&read)
                .map(String::as_str)
                .collect();
            self.check_config_entries(&reads)?;
        }
        if crate::runtime::execution_context::VisitorInsert::active()
            && (identity.is_none()
                || !auth_store
                    .as_ref()
                    .is_some_and(|s| s.iam_authorization_enabled())
                || !matches!(expr, QueryExpr::Insert(q)
                    if crate::runtime::execution_context::VisitorInsert::permits(&q.table)
                    && q.returning.is_none()))
        {
            return Err("visitor operation denied by IAM policy".into());
        }
        if let Some(auth_store) = &auth_store {
            self.check_administrator_statement(auth_store, expr)?;
        }
        // A materialized view stores one result for all its readers, and the
        // scheduler refreshes it with no caller. The universal source depends
        // on the caller, so it cannot be stored, whoever asks.
        if auth_store.as_ref().is_some_and(|store| store.is_enabled())
            && self.materializes_universal_source(expr)
        {
            return Err(
                "a materialized view cannot read the universal source while authentication is enabled; name its collections"
                    .into(),
            );
        }
        // Resolve principal + role from the thread-local identity.
        // Anonymous (no identity) is allowed to read the bootstrap path
        // only when auth_store says so; we treat missing identity as
        // platform-admin-equivalent here so embedded test harnesses
        // continue to work without setting an identity.
        let (Some(auth_store), Some((username, role))) = (auth_store, identity) else {
            return Ok(());
        };
        let tenant = current_tenant();

        let principal_id = caller_account(&username);
        let ctx = AuthzContext::of(&principal_id, role);
        // A name without a tenant means a user of the tenant that the
        // statement works for, and that can be another person.
        let is_caller = |user: &reddb_rql::ast::PolicyUserRef| {
            user.username == principal_id.username
                && user.tenant.as_deref().or(tenant.as_deref()) == principal_id.tenant.as_deref()
        };

        // Map QueryExpr → (Action, Resource).
        let (action, resource) = match expr {
            QueryExpr::Function(command) => {
                use reddb_rql::stored_function::FunctionCommand;
                match command.as_ref() {
                    FunctionCommand::Call { name, .. } => {
                        let (schema, name) = match name.split_once('.') {
                            Some((schema, name)) => (Some(schema.to_string()), name.to_string()),
                            None => (None, name.clone()),
                        };
                        (Action::Execute, Resource::Function { schema, name })
                    }
                    FunctionCommand::Show { .. } => return Ok(()),
                    FunctionCommand::Create {
                        definition,
                        replace,
                    } => {
                        return self.check_ddl_object_privilege(
                            &auth_store,
                            &principal_id,
                            role,
                            tenant.as_deref(),
                            &username,
                            if *replace { "alter" } else { "create" },
                            "function",
                            &definition.name,
                            crate::auth::Role::Write,
                        )
                    }
                    FunctionCommand::Drop { name, .. } => {
                        return self.check_ddl_object_privilege(
                            &auth_store,
                            &principal_id,
                            role,
                            tenant.as_deref(),
                            &username,
                            "drop",
                            "function",
                            name,
                            crate::auth::Role::Write,
                        )
                    }
                }
            }
            QueryExpr::Table(t) if super::super::query_exec::table_query_is_storage_free(t) => {
                return Ok(())
            }
            QueryExpr::Table(t) => {
                let table = match &t.source {
                    Some(reddb_rql::ast::TableSource::Function { name, args, .. })
                        if name.eq_ignore_ascii_case("directed_path_edges") =>
                    {
                        args.first().unwrap_or(&t.table)
                    }
                    _ => &t.table,
                };
                (Action::Select, Resource::table_from_name(table))
            }
            QueryExpr::RankOf(_) | QueryExpr::ApproxRankOf(_) | QueryExpr::RankRange(_) => {
                (Action::Select, Resource::Database)
            }
            QueryExpr::QueueSelect(q) => {
                return self.check_queue_op_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "queue:peek",
                    &q.queue,
                );
            }
            QueryExpr::QueueCommand(cmd) => {
                use reddb_rql::ast::QueueCommand;
                let (queue, action_verb) = match cmd {
                    QueueCommand::Push { queue, .. } | QueueCommand::PushBatch { queue, .. } => {
                        (queue.as_str(), "queue:enqueue")
                    }
                    QueueCommand::Pop { queue, .. }
                    | QueueCommand::GroupRead { queue, .. }
                    | QueueCommand::Claim { queue, .. } => (queue.as_str(), "queue:read"),
                    QueueCommand::Peek { queue, .. }
                    | QueueCommand::Len { queue }
                    | QueueCommand::Pending { queue, .. } => (queue.as_str(), "queue:peek"),
                    QueueCommand::Ack { queue, .. }
                    | QueueCommand::AckBatch { queue, .. }
                    | QueueCommand::Extend { queue, .. }
                    | QueueCommand::GroupSeek { queue, .. } => (queue.as_str(), "queue:ack"),
                    QueueCommand::Nack {
                        queue, delay_ms, ..
                    } => {
                        // Per-failure retry overrides re-shape retry
                        // behaviour for everyone draining the queue and
                        // gate on the dedicated `queue:retry` verb so
                        // operators can grant base NACK without granting
                        // the override capability.
                        let verb = if delay_ms.is_some() {
                            "queue:retry"
                        } else {
                            "queue:nack"
                        };
                        (queue.as_str(), verb)
                    }
                    QueueCommand::Purge { queue } => (queue.as_str(), "queue:purge"),
                    // `GroupCreate` is part of the consumer-setup
                    // surface — read-side, never destructive.
                    QueueCommand::GroupCreate { queue, .. } => (queue.as_str(), "queue:read"),
                    QueueCommand::Move { source, .. } => (source.as_str(), "queue:dlq:move"),
                };
                // The messages also arrive somewhere, as with a push.
                if let QueueCommand::Move { destination, .. } = cmd {
                    self.check_queue_op_privilege(
                        &auth_store,
                        &principal_id,
                        role,
                        tenant.as_deref(),
                        "queue:enqueue",
                        destination,
                    )?;
                }
                return self.check_queue_op_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    action_verb,
                    queue,
                );
            }
            QueryExpr::StreamCommand(cmd) => {
                use reddb_rql::ast::StreamCommand;
                let (stream, required_role, action_verb) = match cmd {
                    StreamCommand::Read {
                        stream,
                        group: None,
                        auto_commit: false,
                        ..
                    }
                    | StreamCommand::GetOffset { stream, .. }
                    | StreamCommand::Len { stream, .. } => {
                        (stream.as_str(), crate::auth::Role::Read, "select")
                    }
                    StreamCommand::Append { stream, .. }
                    | StreamCommand::AppendBatch { stream, .. }
                    | StreamCommand::Read { stream, .. }
                    | StreamCommand::CommitOffset { stream, .. }
                    | StreamCommand::Seek { stream, .. }
                    | StreamCommand::GroupCreate { stream, .. }
                    | StreamCommand::GroupDrop { stream, .. } => {
                        (stream.as_str(), crate::auth::Role::Write, "insert")
                    }
                    StreamCommand::Trim { stream, .. } => {
                        (stream.as_str(), crate::auth::Role::Write, "delete")
                    }
                };
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    action_verb,
                    "collection",
                    stream,
                    required_role,
                );
            }
            QueryExpr::Graph(g) => {
                // MATCH … RETURN is the explorer's pattern-traversal
                // surface — gate on `graph:traverse` (#757).
                self.check_graph_op_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "graph:traverse",
                )?;
                if auth_store.iam_authorization_enabled() {
                    self.check_graph_property_projection_privilege(
                        &auth_store,
                        &principal_id,
                        role,
                        tenant.as_deref(),
                        g,
                    )?;
                    return Ok(());
                }
                return Ok(());
            }
            QueryExpr::Path(_) => {
                // PATH FROM … TO … is a path-traversal query — gates
                // on `graph:traverse` like neighborhood/shortest-path
                // (#757).
                return self.check_graph_op_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "graph:traverse",
                );
            }
            QueryExpr::GraphCommand(cmd) => {
                use reddb_rql::ast::GraphCommand;
                let action_verb = match cmd {
                    // Metadata / property reads.
                    GraphCommand::Properties { .. } => "graph:read",
                    // Traversal / pattern-walk surface.
                    GraphCommand::Neighborhood { .. }
                    | GraphCommand::Traverse { .. }
                    | GraphCommand::ShortestPath { .. } => "graph:traverse",
                    // Analytics algorithms — expensive enough that Red
                    // UI needs to gate the runner independently of
                    // ordinary traversal.
                    GraphCommand::Centrality { .. }
                    | GraphCommand::Community { .. }
                    | GraphCommand::Components { .. }
                    | GraphCommand::Cycles { .. }
                    | GraphCommand::Clustering
                    | GraphCommand::TopologicalSort => "graph:algorithm:run",
                };
                return self.check_graph_op_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    action_verb,
                );
            }
            QueryExpr::Vector(v) => {
                if auth_store.iam_authorization_enabled() {
                    self.check_vector_op_privilege(
                        &auth_store,
                        &principal_id,
                        role,
                        tenant.as_deref(),
                        "vector:search",
                        &v.collection,
                    )?;
                    self.check_table_like_column_projection_privilege(
                        &auth_store,
                        &principal_id,
                        role,
                        tenant.as_deref(),
                        &v.collection,
                        &["content".to_string()],
                    )?;
                    return Ok(());
                }
                return Ok(());
            }
            QueryExpr::SearchCommand(cmd) => {
                use reddb_rql::ast::SearchCommand;
                if let Some((collection, column)) = spatial_target(cmd) {
                    // The search asks again. Here it also refuses the plan.
                    self.check_spatial_search(collection, column)
                        .map_err(gate_reason)?;
                    return match auth_store.iam_authorization_enabled() {
                        true => Ok(()),
                        false => auth_store
                            .check_grant(
                                &ctx,
                                Action::Select,
                                &Resource::table_from_name(collection),
                            )
                            .map_err(|error| error.to_string()),
                    };
                }
                if auth_store.iam_authorization_enabled() {
                    // `SEARCH SIMILAR [..] COLLECTION <c>` and `SEARCH
                    // HYBRID ... COLLECTION <c>` are the same UI
                    // affordances as `VECTOR SEARCH` / hybrid joins —
                    // Red UI must see the same `vector:search` envelope
                    // so a single toolbar grant is sufficient.
                    let collection = match cmd {
                        SearchCommand::Similar { collection, .. }
                        | SearchCommand::Hybrid { collection, .. } => Some(collection.as_str()),
                        _ => None,
                    };
                    if let Some(c) = collection {
                        self.check_vector_op_privilege(
                            &auth_store,
                            &principal_id,
                            role,
                            tenant.as_deref(),
                            "vector:search",
                            c,
                        )?;
                        return Ok(());
                    }
                }
                return Ok(());
            }
            QueryExpr::Hybrid(h) => {
                // The structured half is an arbitrary statement — a table
                // read, a join, another hybrid — and needs its own gate in
                // every enforcement mode; the vector half is checked below.
                self.check_query_privilege(&h.structured)?;
                if auth_store.iam_authorization_enabled() {
                    // The vector half of a hybrid search is gated under
                    // the same `vector:search` verb as a standalone
                    // VECTOR SEARCH — Red UI's hybrid-search toolbar
                    // must surface the same UI-safe denial envelope
                    // when the principal lacks the grant. The
                    // structured half is dispatched to its own gate via
                    // the inner query during execution.
                    self.check_vector_op_privilege(
                        &auth_store,
                        &principal_id,
                        role,
                        tenant.as_deref(),
                        "vector:search",
                        &h.vector.collection,
                    )?;
                    return Ok(());
                }
                return Ok(());
            }
            QueryExpr::Insert(i) => {
                self.check_upsert_privilege(i, auth_store.iam_authorization_enabled())?;
                (Action::Insert, Resource::table_from_name(&i.table))
            }
            QueryExpr::Update(u) => (Action::Update, Resource::table_from_name(&u.table)),
            QueryExpr::Delete(d) => (Action::Delete, Resource::table_from_name(&d.table)),
            // Joins inherit the read privilege from any constituent
            // table — for now we emit a single Select on the database
            // (admins bypass; non-admins need a Database/Schema grant).
            QueryExpr::Join(_) => (Action::Select, Resource::Database),
            // GRANT / REVOKE / USER DDL are authority statements;
            // require Admin (the helper methods enforce).
            QueryExpr::Grant(_)
            | QueryExpr::Revoke(_)
            | QueryExpr::AlterUser(_)
            | QueryExpr::CreateUser(_) => {
                return if role == crate::auth::Role::Admin {
                    Ok(())
                } else {
                    Err(format!(
                        "principal=`{}` role=`{:?}` cannot issue ACL/auth DDL",
                        username, role
                    ))
                };
            }
            QueryExpr::CreateIamPolicy { id, .. } => {
                return self.check_policy_management_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "policy:put",
                    "policy",
                    id,
                );
            }
            QueryExpr::DropIamPolicy { id } => {
                return self.check_policy_management_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "policy:drop",
                    "policy",
                    id,
                );
            }
            QueryExpr::AttachPolicy { policy_id, .. } => {
                return self.check_policy_management_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "policy:attach",
                    "policy",
                    policy_id,
                );
            }
            QueryExpr::DetachPolicy { policy_id, .. } => {
                return self.check_policy_management_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "policy:detach",
                    "policy",
                    policy_id,
                );
            }
            // A principal may always inspect its own effective set; anything
            // wider (every policy, or another principal's set — including one
            // in another tenant, since the target tenant comes from the
            // statement text) is policy management.
            QueryExpr::ShowPolicies { filter } => {
                // Admins inspect policies as part of managing them; the
                // explicit-allow requirement below is for everyone else.
                if role == crate::auth::Role::Admin {
                    return Ok(());
                }
                let self_only = matches!(
                    filter,
                    Some(reddb_rql::ast::PolicyPrincipalRef::User(user)) if is_caller(user)
                );
                if self_only {
                    return Ok(());
                }
                return self.check_policy_management_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "policy:simulate",
                    "policy",
                    "*",
                );
            }
            QueryExpr::ShowEffectivePermissions { user, .. } => {
                // Admins inspect policies as part of managing them; the
                // explicit-allow requirement below is for everyone else.
                if role == crate::auth::Role::Admin {
                    return Ok(());
                }
                if is_caller(user) {
                    return Ok(());
                }
                return self.check_policy_management_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "policy:simulate",
                    "policy",
                    "*",
                );
            }
            QueryExpr::SimulatePolicy { .. } => {
                return self.check_policy_management_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "policy:simulate",
                    "policy",
                    "*",
                );
            }
            QueryExpr::LintPolicy { .. } => {
                // Linting is a read-only inspection — gate it like
                // simulate (policy management role).
                return self.check_policy_management_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    "policy:simulate",
                    "policy",
                    "*",
                );
            }
            QueryExpr::MigratePolicyMode { dry_run, .. } => {
                // DRY RUN is a pre-flight inspection (policy:simulate).
                // The actual mode flip is a privileged mutation under
                // the policy:put action (it persists a new enforcement
                // mode to the vault KV through `set_enforcement_mode`).
                let action = if *dry_run {
                    "policy:simulate"
                } else {
                    "policy:put"
                };
                return self.check_policy_management_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    action,
                    "policy",
                    "*",
                );
            }
            // DROP and TRUNCATE — Write-role gate + per-collection IAM policy
            // when IAM mode is active. Other DDL stays role-only for now.
            QueryExpr::DropTable(q) => {
                return self.check_ddl_collection_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    &q.name,
                );
            }
            QueryExpr::DropGraph(q) => {
                return self.check_ddl_collection_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    &q.name,
                );
            }
            QueryExpr::DropVector(q) => {
                return self.check_ddl_collection_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    &q.name,
                );
            }
            QueryExpr::DropDocument(q) => {
                return self.check_ddl_collection_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    &q.name,
                );
            }
            QueryExpr::DropKv(q) => {
                return self.check_ddl_collection_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    &q.name,
                );
            }
            QueryExpr::DropCollection(q) => {
                return self.check_ddl_collection_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    &q.name,
                );
            }
            QueryExpr::Truncate(q) => {
                return self.check_ddl_collection_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "truncate",
                    &q.name,
                );
            }
            // Remaining DDL (#753) — hybrid policy-aware gate. Specific
            // create/alter/drop verbs gate operations with a clear
            // per-collection target so Red UI can author fine-grained
            // policies (`create on collection:users`). Namespace-level
            // and grouped DDL fall back to broader `schema:admin` /
            // `schema:write` verbs against a `schema:<name>` resource.
            // All branches share the [`check_ddl_object_privilege`]
            // helper so allows / denies produce the same structured
            // "principal=… action=… resource=<kind>:<name> denied by
            // IAM policy" reason the Red UI security read contracts
            // (#740) already render.
            QueryExpr::CreateTable(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateCollection(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateVector(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::AlterTable(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "alter",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateIndex(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.table,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::DropIndex(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    "collection",
                    &q.table,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateSchema(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "schema:admin",
                    "schema",
                    &q.name,
                    crate::auth::Role::Admin,
                );
            }
            QueryExpr::DropSchema(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "schema:admin",
                    "schema",
                    &q.name,
                    crate::auth::Role::Admin,
                );
            }
            QueryExpr::CreateSequence(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::DropSequence(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateView(q) => {
                // Its rows are stored for every reader of the view, so the
                // creator needs the rights to read them. Refreshes check the
                // owner's rights again.
                if q.materialized {
                    let body = self
                        .rewrite_view_refs((*q.query).clone())
                        .map_err(|error| error.to_string())?;
                    self.check_query_privilege(&body)?;
                }
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::DropView(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::RefreshMaterializedView(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "alter",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreatePolicy(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.table,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::DropPolicy(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    "collection",
                    &q.table,
                    crate::auth::Role::Write,
                );
            }
            // A server opens a directory of the host, which no tenant owns.
            QueryExpr::CreateServer(_) | QueryExpr::DropServer(_)
                if !caller_is_platform_admin() =>
            {
                return Err(format!(
                    "principal=`{username}` role=`{role:?}` cannot create or drop a foreign server: only a platform administrator can"
                ));
            }
            QueryExpr::CreateServer(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "schema:admin",
                    "schema",
                    &q.name,
                    crate::auth::Role::Admin,
                );
            }
            QueryExpr::DropServer(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "schema:admin",
                    "schema",
                    &q.name,
                    crate::auth::Role::Admin,
                );
            }
            QueryExpr::CreateForeignTable(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "schema:write",
                    "schema",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::DropForeignTable(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "schema:write",
                    "schema",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateTimeSeries(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateMetric(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.path,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::AlterMetric(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "alter",
                    "collection",
                    &q.path,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateSlo(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.path,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::DropTimeSeries(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateQueue(q) => {
                // `IF NOT EXISTS` changes nothing on a queue that is there.
                let exists = self.db().store().get_collection(&q.name).is_some();
                if let Some(dlq) = q.dlq.as_ref().filter(|_| !exists) {
                    self.check_dead_letter_queue(
                        &auth_store,
                        &principal_id,
                        role,
                        tenant.as_deref(),
                        &username,
                        dlq,
                    )?;
                }
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::AlterQueue(q) => {
                if let Some(dlq) = &q.dlq {
                    self.check_dead_letter_queue(
                        &auth_store,
                        &principal_id,
                        role,
                        tenant.as_deref(),
                        &username,
                        dlq,
                    )?;
                }
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "alter",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::DropQueue(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    "collection",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateStream(s) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &s.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::AlterStream(s) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "alter",
                    "collection",
                    &s.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::DropStream(s) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    "collection",
                    &s.name,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::CreateTree(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "create",
                    "collection",
                    &q.collection,
                    crate::auth::Role::Write,
                );
            }
            QueryExpr::DropTree(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "drop",
                    "collection",
                    &q.collection,
                    crate::auth::Role::Write,
                );
            }
            // Migration DDL — CREATE MIGRATION is grouped DDL on the
            // schema namespace; uses the `schema:write` fallback verb
            // (no obvious per-collection target).
            QueryExpr::CreateMigration(q) => {
                return self.check_ddl_object_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    &username,
                    "schema:write",
                    "schema",
                    &q.name,
                    crate::auth::Role::Write,
                );
            }
            // APPLY / ROLLBACK change data and schema — require Admin.
            QueryExpr::ApplyMigration(_) | QueryExpr::RollbackMigration(_) => {
                return if role == crate::auth::Role::Admin {
                    Ok(())
                } else {
                    Err(format!(
                        "principal=`{}` role=`{:?}` cannot issue APPLY/ROLLBACK MIGRATION",
                        username, role
                    ))
                };
            }
            // It reads the collection of migrations, which holds their text.
            QueryExpr::ExplainMigration(_) => {
                return check_system_catalog_access(
                    crate::application::migration_collections::MIGRATIONS,
                    false,
                );
            }
            // EXPLAIN plans the inner statement and reports its schema and
            // cardinality, so it needs exactly what that statement needs.
            QueryExpr::Explain(explain) => return self.check_query_privilege(&explain.inner),
            // EXPLAIN ALTER simulates a schema change on the named table and
            // reports the resulting layout — a read of that table.
            QueryExpr::ExplainAlter(explain) => (
                Action::Select,
                Resource::table_from_name(&explain.target.name),
            ),
            // ASK retrieves over the store before calling the model.
            QueryExpr::Ask { .. } => (Action::Select, Resource::Database),
            // Operator-grade store operations: whole-store forks, scrub,
            // maintenance, event backfill, and the secret catalogue.
            QueryExpr::Scrub { .. }
            | QueryExpr::MaintenanceCommand { .. }
            | QueryExpr::EventsBackfill { .. }
            | QueryExpr::ForkStore { .. }
            | QueryExpr::PromoteFork { .. }
            | QueryExpr::DropFork { .. } => {
                return require_role_tier(
                    &username,
                    role,
                    crate::auth::Role::Admin,
                    statement_family(expr),
                );
            }
            // Mutations of VCS refs, trees, probabilistic structures and the
            // KV / config namespaces need the Write tier; their reads are
            // open to any authenticated principal, and the executor applies
            // the per-key IAM checks on top.
            QueryExpr::CreateVcsRef { .. } | QueryExpr::DropVcsRef { .. } => {
                return require_role_tier(
                    &username,
                    role,
                    crate::auth::Role::Write,
                    statement_family(expr),
                );
            }
            QueryExpr::TreeCommand(cmd) => {
                use reddb_rql::ast::PolicyAction;
                let (action, collection) = match cmd {
                    TreeCommand::Insert { collection, .. } => (PolicyAction::Insert, collection),
                    TreeCommand::Move { collection, .. }
                    | TreeCommand::Rebalance { collection, .. } => {
                        (PolicyAction::Update, collection)
                    }
                    TreeCommand::Delete { collection, .. } => (PolicyAction::Delete, collection),
                    TreeCommand::Validate { collection, .. } => (PolicyAction::Select, collection),
                };
                return self
                    .check_collection_privilege(action, collection)
                    .map_err(|error| match error {
                        RedDBError::Query(message) => message,
                        other => other.to_string(),
                    });
            }
            QueryExpr::ProbabilisticCommand(cmd) => {
                use ProbabilisticCommand as P;
                let (action, name, sources): (Action, &String, &[String]) = match cmd {
                    P::CreateHll { name, .. }
                    | P::CreateSketch { name, .. }
                    | P::CreateFilter { name, .. } => {
                        return self.check_ddl_collection_privilege(
                            &auth_store,
                            &principal_id,
                            role,
                            tenant.as_deref(),
                            &username,
                            "create",
                            name,
                        )
                    }
                    P::DropHll { name, .. }
                    | P::DropSketch { name, .. }
                    | P::DropFilter { name, .. } => {
                        return self.check_ddl_collection_privilege(
                            &auth_store,
                            &principal_id,
                            role,
                            tenant.as_deref(),
                            &username,
                            "drop",
                            name,
                        )
                    }
                    P::HllCount { names } => {
                        for name in names {
                            self.check_keyed_privilege(
                                &auth_store,
                                &ctx,
                                Action::Select,
                                name,
                                None,
                                true,
                            )?;
                        }
                        return Ok(());
                    }
                    P::HllInfo { name }
                    | P::SketchCount { name, .. }
                    | P::SketchInfo { name }
                    | P::FilterCheck { name, .. }
                    | P::FilterCount { name }
                    | P::FilterInfo { name } => (Action::Select, name, &[]),
                    P::HllAdd { name, .. }
                    | P::SketchAdd { name, .. }
                    | P::FilterAdd { name, .. } => (Action::Insert, name, &[]),
                    P::HllMerge { dest, sources } | P::SketchMerge { dest, sources } => {
                        (Action::Insert, dest, sources.as_slice())
                    }
                    P::FilterDelete { name, .. } => (Action::Delete, name, &[]),
                };
                if action != Action::Select {
                    require_role_tier(
                        &username,
                        role,
                        crate::auth::Role::Write,
                        "probabilistic structure command",
                    )?;
                }
                for source in sources {
                    self.check_keyed_privilege(
                        &auth_store,
                        &ctx,
                        Action::Select,
                        source,
                        None,
                        true,
                    )?;
                }
                return self.check_keyed_privilege(&auth_store, &ctx, action, name, None, true);
            }
            QueryExpr::KvCommand(cmd) => {
                use crate::catalog::CollectionModel;
                if matches!(
                    cmd,
                    KvCommand::Put { .. }
                        | KvCommand::InvalidateTags { .. }
                        | KvCommand::Rotate { .. }
                ) {
                    require_role_tier(&username, role, crate::auth::Role::Write, "KV command")?;
                }
                let (action, collection) = match cmd {
                    // VAULT entries have their own `vault:*` checks in the
                    // executor.
                    KvCommand::Reveal { .. }
                    | KvCommand::Rotate { .. }
                    | KvCommand::History { .. }
                    | KvCommand::Purge { .. } => return Ok(()),
                    KvCommand::Put { model, .. }
                    | KvCommand::Get { model, .. }
                    | KvCommand::List { model, .. }
                    | KvCommand::Watch { model, .. }
                    | KvCommand::Delete { model, .. }
                    | KvCommand::Incr { model, .. }
                    | KvCommand::Cas { model, .. }
                        if *model == CollectionModel::VAULT =>
                    {
                        return Ok(())
                    }
                    KvCommand::Get { collection, .. }
                    | KvCommand::List { collection, .. }
                    | KvCommand::Watch { collection, .. } => (Action::Select, collection),
                    KvCommand::Put { collection, .. } => (Action::Insert, collection),
                    KvCommand::Incr { collection, .. } | KvCommand::Cas { collection, .. } => {
                        (Action::Update, collection)
                    }
                    KvCommand::Delete { collection, .. }
                    | KvCommand::InvalidateTags { collection, .. } => (Action::Delete, collection),
                };
                // A put replaces a value that is there. Asked for new keys
                // too: the answer must not tell whether the key exists.
                if matches!(
                    cmd,
                    KvCommand::Put {
                        if_not_exists: false,
                        ..
                    }
                ) {
                    self.check_keyed_privilege(
                        &auth_store,
                        &ctx,
                        Action::Update,
                        collection,
                        None,
                        false,
                    )?;
                }
                // The mutation path asks for the grant itself; a denial is
                // final here.
                return self.check_keyed_privilege(
                    &auth_store,
                    &ctx,
                    action,
                    collection,
                    None,
                    action == Action::Select,
                );
            }
            QueryExpr::ConfigCommand(cmd) => {
                if matches!(
                    cmd,
                    ConfigCommand::Put { .. } | ConfigCommand::Rotate { .. }
                ) {
                    require_role_tier(&username, role, crate::auth::Role::Write, "config command")?;
                }
                let (action, collection, key) = match cmd {
                    ConfigCommand::Get { collection, key }
                    | ConfigCommand::Resolve { collection, key }
                    | ConfigCommand::History { collection, key }
                    | ConfigCommand::Watch {
                        collection, key, ..
                    } => (Action::Select, collection, Some(key)),
                    // Entries without a `config:read` grant are filtered out
                    // one by one in the executor.
                    ConfigCommand::List { collection, .. } => (Action::Select, collection, None),
                    ConfigCommand::Put { collection, .. } => (Action::Insert, collection, None),
                    ConfigCommand::Rotate { collection, .. } => (Action::Update, collection, None),
                    ConfigCommand::Delete { collection, .. } => (Action::Delete, collection, None),
                    ConfigCommand::InvalidVolatileOperation { .. } => return Ok(()),
                };
                // red.config is gated per key by the executor.
                if crate::runtime::impl_kv::is_red_config_name(collection) {
                    return Ok(());
                }
                // As for `KV PUT`: a put replaces a value that is there.
                if matches!(cmd, ConfigCommand::Put { .. }) {
                    self.check_keyed_privilege(
                        &auth_store,
                        &ctx,
                        Action::Update,
                        collection,
                        None,
                        false,
                    )?;
                }
                return self.check_keyed_privilege(
                    &auth_store,
                    &ctx,
                    action,
                    collection,
                    key.map(|key| ("config:read", config_entry_resource(collection, key))),
                    key.is_some(),
                );
            }
            // Read-only status and session statements.
            QueryExpr::EventsBackfillStatus { .. }
            | QueryExpr::ShowTenant
            | QueryExpr::TransactionControl { .. } => return Ok(()),
            // Gated at dispatch by a dedicated check, because the gate needs
            // the executor's view of the key or path the statement names:
            // `check_config_write_privilege` / `check_config_read_privilege`,
            // `check_secret_write_privilege`, `check_kv_write_privilege`,
            // `check_set_tenant_privilege`, `check_copy_from_privilege`,
            // `check_vcs_command_privilege`.
            QueryExpr::SetConfig { .. }
            | QueryExpr::ShowConfig { .. }
            | QueryExpr::SetSecret { .. }
            | QueryExpr::DeleteSecret { .. }
            | QueryExpr::ShowSecrets { .. }
            | QueryExpr::SetKv { .. }
            | QueryExpr::DeleteKv { .. }
            | QueryExpr::SetTenant { .. }
            | QueryExpr::CopyFrom { .. }
            | QueryExpr::VcsCommand { .. } => return Ok(()),
            // No wildcard: a statement kind added later fails to compile
            // here until it is classified, instead of running ungated.
        };

        // The outer statement names one table; the tables it reads through
        // a FROM-subquery, a derived table, a join child, `IN (SELECT …)` or
        // a vector source were never checked, so a principal with no grant
        // on `salaries` could still read it as `SELECT * FROM (SELECT * FROM
        // salaries) s`. Every nested read needs Select on its own table.
        let mut nested_tables = Vec::new();
        collect_nested_read_tables(expr, &mut nested_tables);
        for table in nested_tables {
            let nested_resource = Resource::table_from_name(&table);
            if auth_store.iam_authorization_enabled() {
                let iam_action = legacy_action_to_iam(Action::Select);
                let iam_resource = legacy_resource_to_iam(&nested_resource, tenant.as_deref());
                let iam_ctx = runtime_iam_context(role, &principal_id, tenant.as_deref());
                if denied_under_other_name(
                    &auth_store,
                    &principal_id,
                    role,
                    iam_action,
                    &iam_resource,
                ) || !auth_store.check_policy_authz_with_role(
                    &principal_id,
                    iam_action,
                    &iam_resource,
                    &iam_ctx,
                    role,
                ) {
                    return Err(format!(
                        "principal=`{}` action=`{}` resource=`{}:{}` denied by IAM policy",
                        username, iam_action, iam_resource.kind, iam_resource.name
                    ));
                }
            } else {
                auth_store
                    .check_grant(&ctx, Action::Select, &nested_resource)
                    .map_err(|e| e.to_string())?;
            }
        }

        // A derived-table wrapper (`SELECT … FROM (SELECT …) s`) names only
        // the synthetic `__subq_*` table; every read it performs was just
        // checked above, and there is no grant to hold on the wrapper.
        if matches!(expr, QueryExpr::Table(t) if t.table.starts_with("__subq_")) {
            return Ok(());
        }

        if auth_store.iam_authorization_enabled() {
            let iam_action = legacy_action_to_iam(action);
            let iam_resource = legacy_resource_to_iam(&resource, tenant.as_deref());
            let iam_ctx = runtime_iam_context(role, &principal_id, tenant.as_deref());
            if denied_under_other_name(&auth_store, &principal_id, role, iam_action, &iam_resource)
                || !auth_store.check_policy_authz_with_role(
                    &principal_id,
                    iam_action,
                    &iam_resource,
                    &iam_ctx,
                    role,
                )
            {
                return Err(format!(
                    "principal=`{}` action=`{}` resource=`{}:{}` denied by IAM policy",
                    username, iam_action, iam_resource.kind, iam_resource.name
                ));
            }

            if let QueryExpr::Table(table) = expr {
                self.check_table_column_projection_privilege(
                    &auth_store,
                    &principal_id,
                    &iam_ctx,
                    table,
                )?;
            }

            self.check_write_read_columns(expr).map_err(gate_reason)?;

            if let QueryExpr::Update(update) = expr {
                let columns = update_set_target_columns(update);
                if !columns.is_empty() {
                    let request = column_access_request_for_table_update(&update.table, columns);
                    let outcome =
                        auth_store.check_column_projection_authz(&principal_id, &request, &iam_ctx);
                    if let Some(denied) = outcome.first_denied_column() {
                        return Err(format!(
                            "principal=`{}` action=`{}` resource=`{}:{}` denied by IAM column policy",
                            username, iam_action, denied.resource.kind, denied.resource.name
                        ));
                    }
                    if !outcome.allowed() {
                        return Err(format!(
                            "principal=`{}` action=`{}` resource=`{}:{}` denied by IAM policy",
                            username,
                            iam_action,
                            outcome.table_resource.kind,
                            outcome.table_resource.name
                        ));
                    }
                    self.check_update_fields(update).map_err(gate_reason)?;
                }

                if let Some(columns) = update_returning_columns_for_policy(self, update) {
                    let request = column_access_request_for_table_select(&update.table, columns);
                    let outcome =
                        auth_store.check_column_projection_authz(&principal_id, &request, &iam_ctx);
                    if let Some(denied) = outcome.first_denied_column() {
                        return Err(format!(
                            "principal=`{}` action=`select` resource=`{}:{}` denied by IAM column policy",
                            username, denied.resource.kind, denied.resource.name
                        ));
                    }
                    if !outcome.allowed() {
                        return Err(format!(
                            "principal=`{}` action=`select` resource=`{}:{}` denied by IAM policy",
                            username, outcome.table_resource.kind, outcome.table_resource.name
                        ));
                    }
                }
            }

            Ok(())
        } else {
            auth_store
                .check_grant(&ctx, action, &resource)
                .map_err(|e| e.to_string())
        }
    }

    /// `ON CONFLICT DO UPDATE` changes rows that exist, so it also needs the
    /// rights of that UPDATE. Its RETURNING can show what others stored, which
    /// needs SELECT. Both are asked for even if no row conflicts: the answer
    /// must not tell whether a row exists.
    fn check_upsert_privilege(
        &self,
        insert: &reddb_rql::ast::InsertQuery,
        iam: bool,
    ) -> Result<(), String> {
        use reddb_rql::ast::{QueryExpr, ReturningItem};

        let Some(update) = update_of_upsert(insert) else {
            return Ok(());
        };
        self.check_statement_privilege(&QueryExpr::Update(update))?;
        let Some(returning) = insert.returning.as_ref().filter(|_| iam) else {
            return Ok(());
        };
        // `check_write_read_columns` looks for denied columns in `*`.
        let columns = returning
            .iter()
            .filter_map(|item| match item {
                ReturningItem::Column(column) => Some(column.clone()),
                ReturningItem::All => None,
            })
            .collect();
        self.check_insert_conflict_select_columns(&insert.table, columns)
            .map_err(|error| error.to_string())
    }

    pub(crate) fn check_table_column_projection_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        ctx: &crate::auth::policies::EvalContext,
        table: &reddb_rql::ast::TableQuery,
    ) -> Result<(), String> {
        use crate::auth::{ColumnAccessRequest, ColumnDecisionEffect};

        let mut columns: BTreeSet<String> = requested_table_columns_for_policy(table)
            .into_iter()
            .collect();
        if columns.is_empty() {
            return Ok(());
        }

        // Not for `*`: this gate also decides whether the caller may read the
        // table at all. The reader checks its whole rows.
        let whole = columns.take("*");
        self.check_denied_columns(&table.table, table.alias.as_deref(), &columns, false, &[])
            .map_err(gate_reason)?;
        columns.extend(whole);

        let request = ColumnAccessRequest::select(table.table.clone(), columns);
        let outcome = auth_store.check_column_projection_authz(principal, &request, ctx);
        if outcome.allowed() {
            return Ok(());
        }

        if !matches!(
            outcome.table_decision,
            crate::auth::policies::Decision::Allow { .. }
                | crate::auth::policies::Decision::AdminBypass
        ) {
            return Err(format!(
                "principal=`{}` action=`select` resource=`{}:{}` denied by IAM policy",
                principal, outcome.table_resource.kind, outcome.table_resource.name
            ));
        }

        let denied = outcome
            .first_denied_column()
            .filter(|decision| decision.effective == ColumnDecisionEffect::Denied);
        match denied {
            Some(decision) => Err(format!(
                "principal=`{}` action=`select` resource=`{}:{}` denied by IAM policy",
                principal, decision.resource.kind, decision.resource.name
            )),
            None => Ok(()),
        }
    }

    pub(crate) fn check_graph_property_projection_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        query: &reddb_rql::ast::GraphQuery,
    ) -> Result<(), String> {
        // A policy can deny a property of every graph or of a single one.
        let read = graph_query_properties(query);
        let db = self.inner.db.snapshot();
        let graphs = db.store().list_collections().into_iter().filter(|name| {
            db.collection_contract_arc(name)
                .is_some_and(|contract| contract.declared_model.is_graph())
        });
        for graph in std::iter::once("graph".to_string()).chain(graphs) {
            self.check_columns_read(&graph, &read)
                .map_err(gate_reason)?;
        }
        let columns = explicit_graph_projection_properties(query);
        if columns.is_empty() {
            return Ok(());
        }
        self.check_table_like_column_projection_privilege(
            auth_store, principal, role, tenant, "graph", &columns,
        )
    }

    pub(crate) fn check_table_like_column_projection_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        table: &str,
        columns: &[String],
    ) -> Result<(), String> {
        let iam_ctx = runtime_iam_context(role, principal, tenant);
        let request =
            crate::auth::ColumnAccessRequest::select(table.to_string(), columns.iter().cloned());
        let outcome = auth_store.check_column_projection_authz(principal, &request, &iam_ctx);
        if outcome.allowed() {
            return Ok(());
        }
        let denied = outcome
            .first_denied_column()
            .map(|d| d.resource.name.clone())
            .unwrap_or_else(|| format!("{table}.<unknown>"));
        Err(format!(
            "principal=`{}` action=`select` resource=`column:{}` denied by IAM policy",
            principal, denied
        ))
    }

    pub(crate) fn check_policy_management_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        action: &str,
        resource_kind: &str,
        resource_name: &str,
    ) -> Result<(), String> {
        let ctx = runtime_iam_context(role, principal, tenant);

        if !auth_store.iam_authorization_enabled() {
            return if role == crate::auth::Role::Admin {
                Ok(())
            } else {
                Err(format!(
                    "principal=`{}` role=`{:?}` cannot issue ACL/auth DDL",
                    principal, role
                ))
            };
        }

        // Only a *policy-typed* managed entry hands the decision to the
        // execution-side `ManagedPolicyGate`. Matching on id alone let a
        // policy named after any managed entry of another type (e.g. the
        // cloud preset's `red.config.cloud` config namespace) skip this
        // check entirely, while the managed gate ignored the non-policy
        // entry — an unauthenticated route to an allow-all policy.
        if resource_kind == "policy"
            && matches!(
                action,
                "policy:put" | "policy:drop" | "policy:attach" | "policy:detach"
            )
            && self
                .inner
                .config_registry
                .get_active(resource_name)
                .map(|entry| {
                    entry.managed
                        && entry.resource_type == crate::auth::managed_policy::RESOURCE_TYPE_POLICY
                })
                .unwrap_or(false)
        {
            return Ok(());
        }

        let mut resource = crate::auth::policies::ResourceRef::new(
            resource_kind.to_string(),
            resource_name.to_string(),
        );
        if let Some(t) = tenant {
            resource = resource.with_tenant(t.to_string());
        }
        if auth_store.check_policy_authz_with_role(principal, action, &resource, &ctx, role) {
            Ok(())
        } else {
            Err(format!(
                "principal=`{}` action=`{}` resource=`{}:{}` denied by IAM policy",
                principal, action, resource.kind, resource.name
            ))
        }
    }

    pub(crate) fn check_managed_config_write_for_set_config(&self, key: &str) -> RedDBResult<()> {
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let (username, role) = current_auth_identity()
            .unwrap_or_else(|| ("anonymous".to_string(), crate::auth::Role::Read));
        let tenant = current_tenant();
        let principal = caller_account(&username);
        let ctx = runtime_iam_context(role, &principal, tenant.as_deref());
        let gate = crate::auth::managed_config::ManagedConfigGate::new(
            self.inner.config_registry.as_ref(),
        );
        match gate.check_red_config_write(&auth_store, &principal, &ctx, key) {
            crate::auth::managed_config::ManagedConfigDecision::PassThrough { .. }
            | crate::auth::managed_config::ManagedConfigDecision::Allow { .. } => Ok(()),
            crate::auth::managed_config::ManagedConfigDecision::Deny { reason, .. } => {
                Err(RedDBError::Query(format!(
                    "permission denied: managed config mutation blocked for `{key}`: {reason}"
                )))
            }
        }
    }

    pub(crate) fn check_secret_write_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        key: &str,
    ) -> RedDBResult<()> {
        let Some((username, role)) = current_auth_identity() else {
            return check_login("write a secret");
        };
        let tenant = current_tenant();
        let principal = caller_account(&username);
        let mut resource =
            crate::auth::policies::ResourceRef::new("secret".to_string(), key.to_string());
        if let Some(tenant) = &tenant {
            resource = resource.with_tenant(tenant.clone());
        }
        let ctx = runtime_iam_context(role, &principal, tenant.as_deref());
        if auth_store.check_policy_authz_with_role(
            &principal,
            "secret:write",
            &resource,
            &ctx,
            role,
        ) {
            return Ok(());
        }
        Err(RedDBError::Query(format!(
            "permission denied: principal=`{}` action=`secret:write` resource=`secret:{}` denied by IAM policy",
            principal, key
        )))
    }

    /// Gate for `SET CONFIG key = value`. Under IAM the principal needs
    /// `config:write` on `config:<key>`; under legacy RBAC any write-role
    /// principal may set ordinary keys, but the AI provider namespace
    /// (`ai.*`, which can redirect provider calls and select which
    /// vault secret is sent as a bearer) is admin-only. Embedded callers with
    /// no identity pass, as everywhere else in this gate.
    pub(crate) fn check_config_write_privilege(&self, key: &str) -> RedDBResult<()> {
        self.check_config_write_privilege_on(key, key)
    }

    /// [`Self::check_config_write_privilege`] with the IAM resource named
    /// by the calling surface: `SET CONFIG` and the HTTP config API use
    /// `config:<key>`, the keyed `PUT CONFIG red.config <key>` surface
    /// `config:red.config/<key>`. The admin-only namespaces and the
    /// function-catalog guard always apply to `key`.
    pub(crate) fn check_config_write_privilege_on(
        &self,
        key: &str,
        iam_resource: &str,
    ) -> RedDBResult<()> {
        if key == super::super::function_catalog::REGISTRY_KEY {
            return Err(RedDBError::Query(
                "function catalog is managed through CREATE/ALTER/DROP FUNCTION".into(),
            ));
        }
        super::super::engine_config_keys::check_engine_config_write(key)?;
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let Some((username, role)) = current_auth_identity() else {
            // Embedded calls carry no identity and stay trusted; an
            // anonymous request on a server with auth enabled writes no
            // config at all (an authenticated reader cannot either).
            if crate::runtime::execution_context::anonymous_request_active() {
                return Err(RedDBError::Query(format!(
                    "permission denied: an anonymous caller cannot write config key `{key}`; authenticate first"
                )));
            }
            return Ok(());
        };
        // Namespaces that steer where data goes or who may read it: the AI
        // egress (which vault secret is sent to which host), backup and WAL
        // archive destinations, secret auto-decryption, and the IAM / ACL
        // stores themselves. A write-role principal could otherwise repoint
        // the backup head or switch secret decryption on.
        let lowered = key.to_ascii_lowercase();
        let admin_only = [
            // Login protection and session lifetime: a write-role principal
            // must not switch off brute-force protection.
            "auth.",
            "ai.",
            "backup.",
            "wal.",
            "secret.",
            "iam.",
            "acl.",
            // Whether a role counts where no access policy matches.
            "policy.",
            "replication.",
            // The address that clients are told to connect and log in to.
            "routing.",
            "grpc.",
            "redwire.",
            // The folder of the host where the server writes its log files.
            "logging.",
            // Whether saved rows of everyone survive a crash. A table has its
            // own option, `WITH (durability = ...)`.
            "durability.",
            // The limit for every time series without a limit of its own.
            "storage.time_series.max_series_per_collection",
        ]
        .iter()
        .any(|prefix| {
            // The namespace key itself (`backup`, `secret`, …) too.
            lowered.starts_with(prefix) || lowered == prefix.trim_end_matches('.')
        });
        if credential_tenant().is_some()
            && (admin_only || super::super::engine_config_keys::is_server_setting(key))
        {
            return Err(RedDBError::Query(format!(
                "permission denied: config key `{key}` applies to every tenant; only an administrator without a tenant can write it"
            )));
        }
        let tenant = current_tenant();
        if auth_store.iam_authorization_enabled() {
            let principal = caller_account(&username);
            let mut resource = crate::auth::policies::ResourceRef::new(
                "config".to_string(),
                iam_resource.to_string(),
            );
            if let Some(tenant) = &tenant {
                resource = resource.with_tenant(tenant.clone());
            }
            let ctx = runtime_iam_context(role, &principal, tenant.as_deref());
            if auth_store.check_policy_authz_with_role(
                &principal,
                "config:write",
                &resource,
                &ctx,
                role,
            ) {
                return Ok(());
            }
            return Err(RedDBError::Query(format!(
                "permission denied: principal=`{}` action=`config:write` resource=`config:{}` denied by IAM policy",
                principal, iam_resource
            )));
        }
        let allowed = if admin_only {
            role.can_admin()
        } else {
            role.can_write()
        };
        if allowed {
            Ok(())
        } else {
            Err(RedDBError::Query(format!(
                "permission denied: principal=`{}` role=`{:?}` cannot SET CONFIG `{}`",
                username, role, key
            )))
        }
    }

    /// Gate for `SHOW CONFIG`. Under IAM the principal needs `config:read`
    /// on the config namespace (`config:*`); legacy RBAC lets any
    /// authenticated principal read.
    pub(crate) fn check_config_read_privilege(&self) -> RedDBResult<()> {
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }
        let Some((username, role)) = current_auth_identity() else {
            return Ok(());
        };
        let tenant = current_tenant();
        let principal = caller_account(&username);
        let mut resource =
            crate::auth::policies::ResourceRef::new("config".to_string(), "*".to_string());
        if let Some(tenant) = &tenant {
            resource = resource.with_tenant(tenant.clone());
        }
        let ctx = runtime_iam_context(role, &principal, tenant.as_deref());
        if auth_store.check_policy_authz_with_role(&principal, "config:read", &resource, &ctx, role)
        {
            return Ok(());
        }
        Err(RedDBError::Query(format!(
            "permission denied: principal=`{}` action=`config:read` resource=`config:*` denied by IAM policy",
            principal
        )))
    }

    /// Gate for the VCS commands that are dispatched before the statement
    /// frame is built (`CHECKPOINT`, `CHECKOUT`, `RESET`, `MERGE`, …).
    /// `RESET` rewinds the whole store and is admin-only; every other VCS
    /// command mutates history and needs at least the write role. They work on
    /// the rows of every tenant, whatever the row policies are.
    pub(crate) fn check_vcs_command_privilege(
        &self,
        command: &super::super::vcs_command::RuntimeVcsCommand,
    ) -> RedDBResult<()> {
        use super::super::vcs_command::RuntimeVcsCommand;
        if self.inner.auth_store.read().is_none() {
            return Ok(());
        }
        self.check_version_control_scope()?;
        let Some((username, role)) = current_auth_identity() else {
            return Ok(());
        };
        let (verb, allowed) = match command {
            RuntimeVcsCommand::Reset { .. } => ("RESET", role.can_admin()),
            RuntimeVcsCommand::Checkpoint { .. } => ("CHECKPOINT", role.can_write()),
            RuntimeVcsCommand::Checkout { .. } => ("CHECKOUT", role.can_write()),
            RuntimeVcsCommand::Merge { .. } => ("MERGE", role.can_write()),
            RuntimeVcsCommand::AbortMerge => ("MERGE ABORT", role.can_write()),
            RuntimeVcsCommand::CherryPick { .. } => ("CHERRY PICK", role.can_write()),
            RuntimeVcsCommand::Revert { .. } => ("REVERT", role.can_write()),
            RuntimeVcsCommand::ResolveConflict { .. } => ("RESOLVE CONFLICT", role.can_write()),
        };
        if allowed {
            Ok(())
        } else {
            Err(RedDBError::Query(format!(
                "permission denied: principal=`{}` role=`{:?}` cannot issue {}",
                username, role, verb
            )))
        }
    }

    /// Refuse version control without a login and to users of a tenant. MCP has
    /// tools for it that run no statement.
    pub(crate) fn check_version_control_scope(&self) -> RedDBResult<()> {
        check_login("use version control")?;
        if self.inner.auth_store.read().is_some() && credential_tenant().is_some() {
            return Err(RedDBError::Query(
                "permission denied: version control works on the rows of every tenant; only a user without a tenant can use it".into(),
            ));
        }
        Ok(())
    }

    /// Refuse `what` to everyone but an administrator without a tenant, the
    /// server itself and its embedder. For routes that run no statement.
    pub(crate) fn check_server_administrator(&self, what: &str) -> RedDBResult<()> {
        if self.inner.auth_store.read().is_none() || caller_is_platform_admin() {
            return Ok(());
        }
        Err(RedDBError::Query(format!(
            "permission denied: only an administrator without a tenant can {what}"
        )))
    }

    /// Gate for `COPY <table> FROM '<path>'`: the statement reads a file
    /// from the *server's* filesystem, so — like PostgreSQL's
    /// `pg_read_server_files` — only an administrator without a tenant may use
    /// it, whatever the access policies are. The path can name any file that the
    /// server can read.
    pub(crate) fn check_copy_from_privilege(&self, table: &str) -> RedDBResult<()> {
        if self.inner.auth_store.read().is_none() || caller_is_platform_admin() {
            return Ok(());
        }
        Err(RedDBError::Query(format!(
            "permission denied: cannot COPY `{table}` FROM a server file; only an administrator without a tenant can"
        )))
    }

    /// Gate for `SET TENANT` / `RESET TENANT`: a tenant-scoped principal
    /// (its transport pinned a tenant) may only re-select its own tenant;
    /// switching to another tenant or clearing the scope would let it read
    /// through the victim tenant's RLS predicates. Platform-scoped
    /// principals (no tenant) and embedded callers keep the old behaviour.
    pub(crate) fn check_set_tenant_privilege(&self, target: Option<&str>) -> RedDBResult<()> {
        self.check_scope_tenant_privilege(target)
    }

    /// Authorize a routing-scope mutation against the immutable credential
    /// principal, never against a tenant already projected by SQL.
    pub(crate) fn check_scope_override_privilege(
        &self,
        scope: &crate::runtime::within_clause::ScopeOverride,
    ) -> RedDBResult<()> {
        use crate::runtime::within_clause::FieldOverride;

        if let FieldOverride::Set(target) = &scope.tenant {
            self.check_scope_tenant_privilege(Some(target))?;
        } else if matches!(scope.tenant, FieldOverride::Clear) {
            self.check_scope_tenant_privilege(None)?;
        }

        let Some((_, role)) = current_auth_identity() else {
            if matches!(scope.user, FieldOverride::Set(_))
                || matches!(scope.role, FieldOverride::Set(_))
            {
                check_named_scope_without_login()?;
            }
            return Ok(());
        };
        let Some(principal) = current_auth_principal() else {
            return Ok(());
        };
        let user_changes = match &scope.user {
            FieldOverride::Inherit => false,
            FieldOverride::Set(user) => user != &principal.username,
            FieldOverride::Clear => true,
        };
        let role_changes = match &scope.role {
            FieldOverride::Inherit => false,
            FieldOverride::Set(candidate) => {
                crate::auth::Role::from_str(candidate).is_none_or(|candidate| candidate != role)
            }
            FieldOverride::Clear => true,
        };
        if !user_changes && !role_changes {
            return Ok(());
        }
        if principal.tenant.is_some() {
            return Err(RedDBError::Query(format!(
                "permission denied: principal=`{principal}` cannot override credential user or role"
            )));
        }
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let target = match &scope.user {
            FieldOverride::Set(user) => user.as_str(),
            _ => principal.username.as_str(),
        };
        let resource = crate::auth::policies::ResourceRef::new("user", target);
        let ctx = runtime_iam_context(role, &principal, principal.tenant.as_deref());
        if auth_store.check_policy_authz_with_role(
            &principal,
            "identity:assume",
            &resource,
            &ctx,
            role,
        ) {
            return Ok(());
        }
        Err(RedDBError::Query(format!(
            "permission denied: principal=`{principal}` action=`identity:assume` resource=`user:{target}` denied by IAM policy"
        )))
    }

    pub(crate) fn check_scope_tenant_privilege(&self, target: Option<&str>) -> RedDBResult<()> {
        if self.inner.auth_store.read().is_none() {
            return Ok(());
        }
        let Some((_, role)) = current_auth_identity() else {
            if target.is_some() {
                check_named_scope_without_login()?;
            }
            return Ok(());
        };
        let Some(principal) = current_auth_principal() else {
            return Ok(());
        };
        if let Some(own_tenant) = principal.tenant.as_deref() {
            if target == Some(own_tenant) {
                return Ok(());
            }
            return Err(RedDBError::Query(format!(
                "permission denied: principal=`{principal}` role=`{role:?}` is scoped to tenant `{own_tenant}` and cannot switch tenant"
            )));
        }
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let resource =
            crate::auth::policies::ResourceRef::new("tenant", target.unwrap_or("platform"));
        let ctx = runtime_iam_context(role, &principal, None);
        if auth_store.check_policy_authz_with_role(
            &principal,
            "tenant:assume",
            &resource,
            &ctx,
            role,
        ) {
            return Ok(());
        }
        Err(RedDBError::Query(format!(
            "permission denied: principal=`{principal}` action=`tenant:assume` resource=`tenant:{}` denied by IAM policy",
            target.unwrap_or("platform")
        )))
    }

    /// IAM gate for `SET KV` / `DELETE KV` writes (#1602). Mirrors
    /// [`Self::check_secret_write_privilege`]: embedded/anonymous callers
    /// (no thread-local identity) pass, and `LegacyRbac` lets admins
    /// through by default. Under `PolicyOnly` a principal needs an explicit
    /// `kv:write` grant on `kv:<key>`.
    pub(crate) fn check_kv_write_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        key: &str,
    ) -> RedDBResult<()> {
        let Some((username, role)) = current_auth_identity() else {
            return Ok(());
        };
        let tenant = current_tenant();
        let principal = caller_account(&username);
        let mut resource =
            crate::auth::policies::ResourceRef::new("kv".to_string(), key.to_string());
        if let Some(tenant) = &tenant {
            resource = resource.with_tenant(tenant.clone());
        }
        let ctx = runtime_iam_context(role, &principal, tenant.as_deref());
        if auth_store.check_policy_authz_with_role(&principal, "kv:write", &resource, &ctx, role) {
            return Ok(());
        }
        Err(RedDBError::Query(format!(
            "permission denied: principal=`{}` action=`kv:write` resource=`kv:{}` denied by IAM policy",
            principal, key
        )))
    }

    /// IAM privilege check for a granular queue operation (issue #755 /
    /// PRD #735).
    ///
    /// Each queue operation maps to a stable verb in
    /// [`crate::auth::action_catalog`] (`queue:enqueue`, `queue:read`,
    /// `queue:peek`, `queue:ack`, `queue:nack`, `queue:retry`,
    /// `queue:dlq:move`, `queue:purge`, `queue:presence:read`). The
    /// resource is `queue:<name>` scoped to the current tenant. In
    /// legacy mode (no IAM authorization configured) the role decides:
    /// `read` may look into a queue, everything else needs `write`.
    /// In IAM-enabled mode a missing granular
    /// grant yields a structured, UI-safe error of the form
    /// `principal=… action=queue:… resource=queue:… denied by IAM
    /// policy` so Red UI can surface the failing toolbar action.
    pub(crate) fn check_queue_op_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        action: &str,
        queue: &str,
    ) -> Result<(), String> {
        if !auth_store.iam_authorization_enabled() {
            if auth_store.role_permits(role, action) {
                return Ok(());
            }
            return Err(format!(
                "principal=`{principal}` role=`{role:?}` cannot use `{action}` on queue `{queue}`"
            ));
        }
        let mut resource =
            crate::auth::policies::ResourceRef::new("queue".to_string(), queue.to_string());
        if let Some(t) = tenant {
            resource = resource.with_tenant(t.to_string());
        }
        let ctx = runtime_iam_context(role, principal, tenant);
        if auth_store.check_policy_authz_with_role(principal, action, &resource, &ctx, role) {
            Ok(())
        } else {
            Err(format!(
                "principal=`{}` action=`{}` resource=`queue:{}` denied by IAM policy",
                principal, action, queue
            ))
        }
    }

    /// The check for a queue that is named as the dead letter queue of another.
    /// Failed messages arrive there, and the server creates it when it is missing.
    fn check_dead_letter_queue(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        username: &str,
        queue: &str,
    ) -> Result<(), String> {
        self.check_queue_op_privilege(auth_store, principal, role, tenant, "queue:enqueue", queue)?;
        if self.db().store().get_collection(queue).is_some() {
            return Ok(());
        }
        self.check_ddl_object_privilege(
            auth_store,
            principal,
            role,
            tenant,
            username,
            "create",
            "collection",
            queue,
            crate::auth::Role::Write,
        )
    }

    /// IAM privilege check for a graph operation (issue #757 / PRD
    /// #735).
    ///
    /// Each graph operation maps to a stable verb in
    /// [`crate::auth::action_catalog`] — `graph:read` for
    /// metadata/property lookups, `graph:traverse` for MATCH / PATH /
    /// NEIGHBORHOOD / TRAVERSE / SHORTEST_PATH, and
    /// `graph:algorithm:run` for analytics algorithms (centrality,
    /// community, components, cycles, clustering, topological sort).
    /// The resource is `graph:*` scoped to the current tenant — the
    /// runtime today operates on a singleton graph store so the name
    /// has no concrete identifier; policies grant the explorer
    /// surface by writing `graph:*` as the resource pattern.
    ///
    /// In legacy mode (no IAM authorization configured) the check is
    /// a no-op so the existing role-based defaults continue to
    /// govern. In IAM-enabled mode a missing grant produces the
    /// UI-safe envelope `principal=… action=graph:… resource=graph:*
    /// denied by IAM policy` Red UI keys on.
    pub(crate) fn check_graph_op_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        action: &str,
    ) -> Result<(), String> {
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }
        let mut resource =
            crate::auth::policies::ResourceRef::new("graph".to_string(), "*".to_string());
        if let Some(t) = tenant {
            resource = resource.with_tenant(t.to_string());
        }
        let ctx = runtime_iam_context(role, principal, tenant);
        if auth_store.check_policy_authz_with_role(principal, action, &resource, &ctx, role) {
            Ok(())
        } else {
            Err(format!(
                "principal=`{}` action=`{}` resource=`graph:*` denied by IAM policy",
                principal, action
            ))
        }
    }

    /// IAM privilege check for a granular vector operation (issue #756
    /// / PRD #735).
    ///
    /// Each vector operation maps to a stable verb in
    /// [`crate::auth::action_catalog`] (`vector:read`, `vector:search`,
    /// `vector:artifact:read`, `vector:artifact:rebuild`,
    /// `vector:admin`). The resource is `vector:<collection>` scoped to
    /// the current tenant. In legacy mode (no IAM authorization
    /// configured) the check is a no-op — the role gates and existing
    /// `select` / column-projection grants continue to govern access.
    /// In IAM-enabled mode a missing granular grant yields a
    /// structured, UI-safe error of the form `principal=…
    /// action=vector:… resource=vector:… denied by IAM policy` so Red
    /// UI can surface the failing toolbar action.
    pub(crate) fn check_vector_op_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        action: &str,
        collection: &str,
    ) -> Result<(), String> {
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }
        let mut resource =
            crate::auth::policies::ResourceRef::new("vector".to_string(), collection.to_string());
        if let Some(t) = tenant {
            resource = resource.with_tenant(t.to_string());
        }
        let ctx = runtime_iam_context(role, principal, tenant);
        if auth_store.check_policy_authz_with_role(principal, action, &resource, &ctx, role) {
            Ok(())
        } else {
            Err(format!(
                "principal=`{}` action=`{}` resource=`vector:{}` denied by IAM policy",
                principal, action, collection
            ))
        }
    }

    /// IAM privilege check for DROP / TRUNCATE on a named collection.
    ///
    /// Delegates to [`check_ddl_object_privilege`] with `resource_kind =
    /// "collection"`. Kept as a thin wrapper so the existing DROP/TRUNCATE
    /// callsites stay readable.
    pub(crate) fn check_ddl_collection_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        username: &str,
        action: &str,
        collection: &str,
    ) -> Result<(), String> {
        self.check_ddl_object_privilege(
            auth_store,
            principal,
            role,
            tenant,
            username,
            action,
            "collection",
            collection,
            crate::auth::Role::Write,
        )
    }

    /// Generalised IAM privilege check for DDL on a named object.
    ///
    /// `action` is the stable verb advertised through the action catalog
    /// (`create`, `alter`, `drop`, `truncate`, `schema:write`,
    /// `schema:admin`). `resource_kind` / `resource_name` form the policy
    /// resource (`collection:<name>`, `schema:<name>`). `min_role` is the
    /// legacy gate when IAM is not yet enabled.
    ///
    /// Behaviour:
    /// * Role below `min_role` → structured "principal=… role=… cannot
    ///   issue DDL" denial, audit recorded.
    /// * IAM disabled → audit-record success and allow (legacy path).
    /// * IAM enabled → call `check_policy_authz_with_role`. Explicit Deny
    ///   and DefaultDeny in PolicyOnly mode both produce a UI-safe
    ///   "principal=… action=… resource=<kind>:<name> denied by IAM
    ///   policy" string. Explicit Allow and the LegacyRbac fallback
    ///   allow the action.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn check_ddl_object_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        username: &str,
        action: &str,
        resource_kind: &str,
        resource_name: &str,
        min_role: crate::auth::Role,
    ) -> Result<(), String> {
        if role < min_role {
            let msg = format!(
                "principal=`{}` role=`{:?}` cannot issue DDL action=`{}` resource=`{}:{}`",
                username, role, action, resource_kind, resource_name
            );
            self.inner.audit_log.record(
                action,
                username,
                resource_name,
                "denied",
                crate::json::Value::Null,
            );
            return Err(msg);
        }

        if !auth_store.iam_authorization_enabled() {
            self.inner.audit_log.record(
                action,
                username,
                resource_name,
                "ok",
                crate::json::Value::Null,
            );
            return Ok(());
        }

        let mut resource = crate::auth::policies::ResourceRef::new(
            resource_kind.to_string(),
            resource_name.to_string(),
        );
        if let Some(t) = tenant {
            resource = resource.with_tenant(t.to_string());
        }
        let ctx = runtime_iam_context(role, principal, tenant);
        if auth_store.check_policy_authz_with_role(principal, action, &resource, &ctx, role) {
            self.inner.audit_log.record(
                action,
                username,
                resource_name,
                "ok",
                crate::json::Value::Null,
            );
            Ok(())
        } else {
            self.inner.audit_log.record(
                action,
                username,
                resource_name,
                "denied",
                crate::json::Value::Null,
            );
            Err(format!(
                "principal=`{}` action=`{}` resource=`{}:{}` denied by IAM policy",
                username, action, resource_kind, resource_name
            ))
        }
    }
}

#[cfg(test)]
mod collection_boundary_tests {
    use super::*;
    use crate::application::ports::RuntimeEntityPort;
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, AuthStore, Role, UserId};
    use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};
    use reddb_types::Value;
    use std::sync::Arc;

    #[test]
    fn system_collection_alias_cannot_bypass_prefix_deny() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        let principal = UserId::platform("reader");
        store
            .create_user("reader", "password", Role::Read)
            .expect("reader");
        store
            .put_policy(
                Policy::from_json_str(
                    r#"{"id":"protect_system","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["collection:*","table:*"]},{"effect":"deny","actions":["select"],"resources":["collection:red.*","table:red.*"]}]}"#,
                )
                .expect("policy"),
            )
            .expect("put policy");
        store
            .attach_policy(PrincipalRef::User(principal.clone()), "protect_system")
            .expect("attach policy");
        runtime.set_auth_store(store);

        let reader = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("reader".to_string(), Role::Read)),
            auth_principal: Some(principal),
            tenant: None,
        };
        with_snapshot_bundle(&reader, || {
            assert!(runtime.scan_collection("red.config", None, 10).is_err());
            assert!(
                runtime.scan_collection("red_config", None, 10).is_err(),
                "the legacy alias must authorize as its canonical system collection"
            );
            let query =
                reddb_rql::ast::QueryExpr::Table(reddb_rql::ast::TableQuery::new("red_config"));
            assert!(
                runtime.check_query_privilege(&query).is_err(),
                "the statement privilege gate must canonicalize the legacy alias"
            );
        });
    }

    #[test]
    fn shared_collection_boundary_enforces_role_and_tenant_aware_iam() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE secret_rows (id INT, value TEXT)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO secret_rows (id, value) VALUES (1, 'seed')")
            .expect("seed");

        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        let principal = UserId::from_parts(Some("acme"), "alice");
        store
            .create_user_in_tenant(Some("acme"), "alice", "password", Role::Write)
            .expect("tenant writer");
        store
            .put_policy(
                Policy::from_json_str(
                    r#"{"id":"deny_secret_rows","version":1,"statements":[{"effect":"deny","actions":["select","insert"],"resources":["collection:tenant/acme/secret_rows"]}]}"#,
                )
                .expect("policy"),
            )
            .expect("put policy");
        store
            .attach_policy(PrincipalRef::User(principal), "deny_secret_rows")
            .expect("attach policy");
        runtime.set_auth_store(Arc::clone(&store));

        let writer = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("alice".to_string(), Role::Write)),
            auth_principal: Some(crate::auth::UserId::scoped("acme", "alice")),
            tenant: Some("acme".to_string()),
        };
        with_snapshot_bundle(&writer, || {
            assert!(runtime.scan_collection("secret_rows", None, 10).is_err());
            assert!(runtime
                .create_rows_batch_prevalidated_columnar(
                    "secret_rows".to_string(),
                    Arc::new(vec!["id".to_string(), "value".to_string()]),
                    vec![vec![Value::Integer(2), Value::text("blocked")]],
                )
                .is_err());
        });

        let reader = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("reader".to_string(), Role::Read)),
            auth_principal: Some(crate::auth::UserId::platform("reader")),
            tenant: None,
        };
        with_snapshot_bundle(&reader, || {
            let error = runtime
                .create_rows_batch_prevalidated_columnar(
                    "role_floor".to_string(),
                    Arc::new(vec!["id".to_string()]),
                    vec![vec![Value::Integer(1)]],
                )
                .expect_err("read role must not bulk insert");
            assert!(error.to_string().contains("cannot insert"), "{error}");
        });

        assert_eq!(
            runtime
                .scan_collection("secret_rows", None, 10)
                .expect("platform scan")
                .total,
            1
        );
    }
}

#[cfg(test)]
mod b155_tests {
    use super::*;
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, AuthStore, Role, UserId};
    use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};

    const CANARY: &str = "B155_PRIVATE_CANARY";

    /// Reads that return the canary to a caller with the grant.
    const VALUE_READS: &[&str] = &[
        "KV GET b155_kv.token",
        "LIST KV b155_kv",
        "SELECT KV('b155_kv', 'token')",
        "SELECT KV('b155_cfg', 'token')",
        "SELECT * FROM (SELECT KV('b155_kv', 'token') AS v) s",
        "GET CONFIG b155_cfg token",
        "HISTORY CONFIG b155_cfg token",
        "LIST CONFIG b155_cfg",
        "SELECT * FROM b155_kv",
        "SELECT * FROM b155_cfg",
    ];

    /// Statements an unprivileged caller must be refused outright.
    const GATED: &[&str] = &[
        "KV GET b155_kv.token",
        "LIST KV b155_kv",
        "KV WATCH b155_kv.token",
        "KV PUT b155_kv.other = 'x'",
        "KV INCR b155_kv.counter BY 1",
        "KV CAS b155_kv.token EXPECT NULL SET 1",
        "KV DELETE b155_kv.token",
        "GET CONFIG b155_cfg token",
        "HISTORY CONFIG b155_cfg token",
        "WATCH CONFIG b155_cfg token",
        "PUT CONFIG b155_cfg other = 'x'",
        "ROTATE CONFIG b155_cfg token = 'x'",
        "DELETE CONFIG b155_cfg token",
        "SELECT * FROM b155_kv",
        "SELECT * FROM (SELECT * FROM b155_kv) s",
        "HLL COUNT b155_hll",
        "HLL COUNT b155_open b155_hll",
        "HLL INFO b155_hll",
        "HLL ADD b155_hll 'x'",
        "HLL MERGE b155_open b155_hll",
        "SKETCH COUNT b155_sketch 'a'",
        "SKETCH INFO b155_sketch",
        "SKETCH ADD b155_sketch 'a' 1",
        "FILTER CHECK b155_filter 'a'",
        "FILTER COUNT b155_filter",
        "FILTER INFO b155_filter",
        "FILTER ADD b155_filter 'x'",
        "FILTER DELETE b155_filter 'a'",
        "DROP HLL b155_hll",
        "DROP SKETCH b155_sketch",
        "DROP FILTER b155_filter",
    ];

    fn seed() -> RedDBRuntime {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for statement in [
            "CREATE KV b155_kv",
            &format!("KV PUT b155_kv.token = '{CANARY}'"),
            "CREATE CONFIG b155_cfg",
            &format!("PUT CONFIG b155_cfg token = '{CANARY}'"),
            "CREATE HLL b155_hll",
            "HLL ADD b155_hll 'a' 'b'",
            "CREATE HLL b155_open",
            "CREATE SKETCH b155_sketch",
            "SKETCH ADD b155_sketch 'a' 5",
            "CREATE FILTER b155_filter",
            "FILTER ADD b155_filter 'a'",
        ] {
            runtime
                .execute_query(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
        runtime
    }

    /// Run one statement the way a transport does for an authenticated user.
    fn run(
        runtime: &RedDBRuntime,
        tenant: Option<&str>,
        user: &str,
        statement: &str,
    ) -> Result<String, String> {
        let bundle = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some((user.to_string(), Role::Write)),
            auth_principal: Some(UserId::from_parts(tenant, user)),
            tenant: tenant.map(str::to_string),
        };
        with_snapshot_bundle(&bundle, || runtime.execute_query(statement))
            .map(|result| format!("{:?}", result.result))
            .map_err(|error| error.to_string())
    }

    fn assert_refused(runtime: &RedDBRuntime, tenant: Option<&str>, user: &str) {
        // The authorized caller goes first, so a cached result would show.
        for statement in VALUE_READS {
            let seen = run(runtime, None, "writer", statement)
                .unwrap_or_else(|error| panic!("writer: {statement}: {error}"));
            assert!(seen.contains(CANARY), "writer: {statement}: {seen}");
            if let Ok(seen) = run(runtime, tenant, user, statement) {
                assert!(!seen.contains(CANARY), "{user}: {statement} leaked: {seen}");
            }
        }
        for statement in GATED {
            let error = match run(runtime, tenant, user, statement) {
                Err(error) => error,
                Ok(seen) => panic!("{user}: {statement} was allowed: {seen}"),
            };
            assert!(
                error.contains("denied") || error.contains("lacks"),
                "{user}: {statement} failed for another reason: {error}"
            );
        }
    }

    #[test]
    fn b155_keyed_and_probabilistic_commands_follow_the_collection_policy() {
        let runtime = seed();
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for (user, statements) in [
            (
                "writer",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#,
            ),
            (
                "deny_collection",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]},{"effect":"deny","actions":["*"],"resources":["collection:b155_kv","collection:b155_cfg","collection:b155_hll","collection:b155_sketch","collection:b155_filter"]}"#,
            ),
            (
                "table_reader",
                r#"{"effect":"allow","actions":["select"],"resources":["table:b155_*"]}"#,
            ),
            (
                "collection_reader",
                r#"{"effect":"allow","actions":["select"],"resources":["collection:b155_*"]}"#,
            ),
            (
                "config_reader",
                r#"{"effect":"allow","actions":["config:read"],"resources":["config:b155_cfg.*"]}"#,
            ),
            (
                "deny_table",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]},{"effect":"deny","actions":["select","insert","update","delete"],"resources":["table:b155_kv","table:b155_cfg","table:b155_hll","table:b155_sketch","table:b155_filter"]}"#,
            ),
        ] {
            auth.create_user(user, "pw", Role::Write).expect("user");
            let policy = format!(r#"{{"id":"{user}","version":1,"statements":[{statements}]}}"#);
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
            auth.attach_policy(PrincipalRef::User(UserId::platform(user)), user)
                .expect("attach policy");
        }
        auth.create_user("no_policy", "pw", Role::Write)
            .expect("user");
        auth.create_user_in_tenant(Some("acme"), "outsider", "pw", Role::Write)
            .expect("tenant user");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth));

        assert_refused(&runtime, None, "deny_collection");
        assert_refused(&runtime, None, "no_policy");
        assert_refused(&runtime, Some("acme"), "outsider");

        // A denial on the `table:` name covers the data commands too; DDL is
        // asked for under `collection:`.
        for statement in GATED.iter().filter(|s| !s.starts_with("DROP ")) {
            let seen = run(&runtime, None, "deny_table", statement);
            assert!(seen.is_err(), "deny_table: {statement}: {seen:?}");
        }
        for statement in VALUE_READS {
            let seen = run(&runtime, None, "deny_table", statement).unwrap_or_default();
            assert!(!seen.contains(CANARY), "deny_table: {statement}: {seen}");
        }

        // Each documented read grant is enough on its own.
        for (user, reads) in [
            ("table_reader", &VALUE_READS[..7]),
            ("collection_reader", &VALUE_READS[..7]),
            (
                "config_reader",
                &[
                    "GET CONFIG b155_cfg token",
                    "LIST CONFIG b155_cfg",
                    "SELECT KV('b155_cfg', 'token')",
                ][..],
            ),
        ] {
            for statement in reads {
                let seen = run(&runtime, None, user, statement)
                    .unwrap_or_else(|error| panic!("{user}: {statement}: {error}"));
                assert!(seen.contains(CANARY), "{user}: {statement}: {seen}");
            }
            let error = run(&runtime, None, user, "KV PUT b155_kv.other = 'x'").unwrap_err();
            assert!(error.contains("denied"), "{user}: {error}");
        }
        let seen = run(&runtime, None, "config_reader", "KV GET b155_kv.token");
        assert!(seen.is_err(), "config_reader: {seen:?}");

        // Nothing above changed the data, and a full grant runs it all.
        for statement in ["HLL COUNT b155_hll", "KV PUT b155_kv.counter = 1"]
            .iter()
            .chain(GATED.iter().filter(|s| !s.starts_with("KV CAS")))
        {
            run(&runtime, None, "writer", statement)
                .unwrap_or_else(|error| panic!("writer: {statement}: {error}"));
        }
    }

    #[test]
    fn b808_a_subquery_in_any_part_needs_the_rights_on_its_table() {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};

        let subquery = "(SELECT max(pin) FROM b808_secret)";
        // It answers a question about the hidden value with the number of rows.
        let asks = format!("CASE WHEN {subquery} > 5 THEN id ELSE 0 END");
        let reads = [
            format!("SELECT DISTINCT ON (id + {subquery}) id FROM b808_open"),
            format!("SELECT DISTINCT ON ({asks}) id FROM b808_open"),
            format!("SELECT count(*) FROM b808_open GROUP BY GROUPING SETS ((id + {subquery}))"),
            format!("SELECT count(*) FROM b808_open GROUP BY GROUPING SETS (({asks}), ())"),
            format!("SELECT * FROM (SELECT DISTINCT ON ({asks}) id FROM b808_open) s"),
            format!("SELECT id FROM b808_open WHERE id IN (SELECT DISTINCT ON ({asks}) id FROM b808_open)"),
            format!("SELECT id + {subquery} FROM b808_open"),
            format!("SELECT id FROM b808_open WHERE id < {subquery}"),
            format!("SELECT count(*) FROM b808_open GROUP BY id + {subquery}"),
            format!("SELECT id FROM b808_open ORDER BY id + {subquery}"),
        ];
        for policies in [false, true] {
            let runtime = RedDBRuntime::in_memory().expect("runtime");
            for sql in [
                "CREATE TABLE b808_open (id INT)",
                "INSERT INTO b808_open (id) VALUES (1), (2), (3)",
                "CREATE TABLE b808_secret (pin INT)",
                "INSERT INTO b808_secret (pin) VALUES (7)",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            let auth = Arc::new(AuthStore::new(AuthConfig {
                enabled: true,
                require_auth: true,
                ..AuthConfig::default()
            }));
            for (user, tables) in [
                ("writer", &["b808_open", "b808_secret"][..]),
                ("reader", &["b808_open"][..]),
            ] {
                auth.create_user(user, "pw", Role::Write).expect("user");
                if policies {
                    let resources = tables
                        .iter()
                        .map(|table| format!(r#""table:{table}""#))
                        .collect::<Vec<_>>()
                        .join(",");
                    let policy = format!(
                        r#"{{"id":"{user}","version":1,"statements":[{{"effect":"allow","actions":["select","insert"],"resources":[{resources}]}}]}}"#
                    );
                    auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                        .expect("install policy");
                    auth.attach_policy(PrincipalRef::User(UserId::platform(user)), user)
                        .expect("attach policy");
                    continue;
                }
                for table in tables {
                    auth.grant(
                        &UserId::platform("root"),
                        Role::Admin,
                        GrantPrincipal::User(UserId::platform(user)),
                        Resource::table_from_name(table),
                        vec![Action::Select, Action::Insert],
                        false,
                        None,
                    )
                    .expect("grant");
                }
            }
            if policies {
                auth.set_enforcement_mode(
                    crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly,
                );
            }
            runtime.set_auth_store(auth);

            let own = "SELECT DISTINCT ON (id) id FROM b808_open";
            run(&runtime, None, "reader", own).expect(own);
            for sql in &reads {
                // The authorized caller goes first, so a cached answer would show.
                run(&runtime, None, "writer", sql)
                    .unwrap_or_else(|error| panic!("writer: {sql}: {error}"));
                match run(&runtime, None, "reader", sql) {
                    Ok(seen) => panic!("policies {policies}: {sql} was allowed: {seen}"),
                    Err(error) => assert!(
                        error.contains("denied") || error.contains("lacks"),
                        "policies {policies}: {sql} failed for another reason: {error}"
                    ),
                }
            }
            // `VALUES` runs no subquery, whoever asks.
            let write = format!("INSERT INTO b808_open (id) VALUES ({subquery})");
            assert!(run(&runtime, None, "writer", &write).is_err(), "{write}");
        }
    }

    /// A server where the policies alone decide, and each user has one policy.
    fn with_policies(users: &[(&str, &str)]) -> RedDBRuntime {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for &(user, statements) in users {
            auth.create_user(user, "pw", Role::Write).expect("user");
            let policy = format!(r#"{{"id":"{user}","version":1,"statements":[{statements}]}}"#);
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
            auth.attach_policy(PrincipalRef::User(UserId::platform(user)), user)
                .expect("attach policy");
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(auth);
        runtime
    }

    #[test]
    fn b312_rankings_and_analytics_sources_follow_the_rights_on_their_table() {
        let runtime = with_policies(&[
            (
                "owner",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#,
            ),
            (
                "limited",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]},{"effect":"deny","actions":["*"],"resources":["collection:b312_hidden","table:b312_hidden"]}"#,
            ),
        ]);
        for table in ["b312_hidden", "b312_open"] {
            runtime
                .execute_query(&format!(
                    "CREATE TABLE {table} (id INTEGER PRIMARY KEY, at INTEGER, score INTEGER)"
                ))
                .expect("table");
        }
        let ranking =
            |name: &str, table: &str| format!("CREATE RANKING {name} ON {table} (score) TOP 5");
        let source = |name: &str, table: &str| {
            format!(
                "CREATE ANALYTICS SOURCE {name} ON {table} \
                 TIME FIELD at EVENT FIELD score ACTOR FIELD id"
            )
        };

        for statement in [
            ranking("r_first", "b312_hidden"),
            source("s_first", "b312_hidden"),
        ] {
            let error = run(&runtime, None, "limited", &statement).expect_err(&statement);
            assert!(error.contains("denied"), "{statement}: {error}");
            run(&runtime, None, "owner", &statement).expect(&statement);
        }
        for statement in [
            ranking("r_open", "b312_open"),
            source("s_open", "b312_open"),
        ] {
            run(&runtime, None, "limited", &statement).expect(&statement);
        }

        let listed = |user: &str| run(&runtime, None, user, "SHOW RANKINGS").expect("listing");
        let all = listed("owner");
        assert!(all.contains("r_first") && all.contains("r_open"), "{all}");
        let own = listed("limited");
        assert!(own.contains("r_open"), "{own}");
        assert!(
            !own.contains("r_first") && !own.contains("b312_hidden"),
            "{own}"
        );
    }

    #[test]
    fn b339_a_put_needs_the_right_to_change_what_is_there() {
        use crate::application::entity::CreateKvInput;
        use crate::application::ports::RuntimeEntityPort;
        use crate::runtime::impl_kv::KvAtomicOps;
        use reddb_types::Value;

        let allow = |actions: &str| {
            format!(
                r#"{{"effect":"allow","actions":[{actions}],"resources":["collection:b339_kv","table:b339_kv"]}}"#
            )
        };
        let runtime = with_policies(&[
            ("adder", &allow(r#""select","insert""#)),
            ("changer", &allow(r#""select","insert","update""#)),
            ("reader", &allow(r#""select""#)),
            (
                "nobody",
                r#"{"effect":"allow","actions":["select"],"resources":["collection:b339_other"]}"#,
            ),
            (
                "keeper",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]},{"effect":"deny","actions":["update","delete"],"resources":["table:b339_kv","table:b339_cfg"]}"#,
            ),
            (
                "owner",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#,
            ),
        ]);
        for statement in [
            "CREATE KV b339_kv",
            "KV PUT b339_kv.old = 'first'",
            "KV PUT b339_kv.hits = 700001",
            "CREATE CONFIG b339_cfg",
            "PUT CONFIG b339_cfg mode = 'first'",
        ] {
            run(&runtime, None, "owner", statement).expect(statement);
        }
        let calls = |user: &str, key: &str| -> Vec<Result<(), String>> {
            let bundle = SnapshotBundle {
                anonymous: false,
                peer: Default::default(),
                snapshot: None,
                auth: Some((user.to_string(), Role::Write)),
                auth_principal: Some(UserId::platform(user)),
                tenant: None,
            };
            let value = || Value::text("second".to_string());
            with_snapshot_bundle(&bundle, || {
                vec![
                    runtime
                        .execute_query(&format!("KV PUT b339_kv.{key} = 'second'"))
                        .map(drop),
                    runtime
                        .execute_query(&format!(
                            "INSERT INTO b339_kv KV (key, value) VALUES ('{key}', 'second')"
                        ))
                        .map(drop),
                    KvAtomicOps::new(&runtime)
                        .set_with_tags("b339_kv", key, value(), None, &[], false)
                        .map(drop),
                    runtime
                        .create_kv(CreateKvInput {
                            collection: "b339_kv".to_string(),
                            key: key.to_string(),
                            value: value(),
                            metadata: Vec::new(),
                        })
                        .map(drop),
                ]
            })
            .into_iter()
            .map(|result| result.map_err(|error| error.to_string()))
            .collect()
        };
        let stored = |key: &str| {
            run(&runtime, None, "changer", &format!("KV GET b339_kv.{key}")).expect("read")
        };

        // The refusal is the same for a key that is there and one that isn't.
        let refused = calls("adder", "old");
        for result in &refused {
            let error = result.as_ref().expect_err("adder");
            assert!(error.contains("action=`update`"), "{error}");
        }
        assert_eq!(refused, calls("adder", "new"));
        assert!(stored("old").contains("first"));
        assert!(!stored("new").contains("second"));

        for statement in [
            "KV INCR b339_kv.hits",
            "KV INCR b339_kv.fresh",
            "KV CAS b339_kv.old EXPECT 'first' SET 'second'",
            "KV CAS b339_kv.old EXPECT 'other' SET 'second'",
        ] {
            let error = run(&runtime, None, "adder", statement).expect_err(statement);
            assert!(error.contains("action=`update`"), "{statement}: {error}");
        }
        assert!(stored("hits").contains("700001") && stored("old").contains("first"));

        // A config put replaces a value too, and without a statement the tags
        // of a collection ask for the same rights as with one.
        let error = run(
            &runtime,
            None,
            "keeper",
            "PUT CONFIG b339_cfg mode = 'second'",
        )
        .expect_err("keeper: config");
        assert!(error.contains("action=`update`"), "{error}");
        let keeper = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("keeper".to_string(), Role::Write)),
            auth_principal: Some(UserId::platform("keeper")),
            tenant: None,
        };
        let error = with_snapshot_bundle(&keeper, || {
            KvAtomicOps::new(&runtime).invalidate_tags("b339_kv", &["t".to_string()])
        })
        .expect_err("keeper: tags")
        .to_string();
        assert!(error.contains("action=`delete`"), "{error}");

        // Nor does a user who may not write learn it from `IF NOT EXISTS`.
        for user in ["reader", "nobody"] {
            let put = |key: &str| {
                let statement = format!("KV PUT b339_kv.{key} = 'second' IF NOT EXISTS");
                run(&runtime, None, user, &statement).expect_err(&statement)
            };
            assert!(put("old").contains("action=`insert`"), "{}", put("old"));
            assert_eq!(put("old"), put("new"), "{user}");
        }

        // Without the right to change a value, a user can still add one.
        for key in ["old", "new"] {
            let statement = format!("KV PUT b339_kv.{key} = 'added' IF NOT EXISTS");
            run(&runtime, None, "adder", &statement).expect(&statement);
        }
        assert!(stored("old").contains("first"));
        assert!(stored("new").contains("added"));

        for (index, result) in calls("changer", "old").into_iter().enumerate() {
            result.unwrap_or_else(|error| panic!("changer: call {index}: {error}"));
        }
        assert!(stored("old").contains("second"));
        run(&runtime, None, "changer", "KV INCR b339_kv.hits").expect("increment");
        assert!(stored("hits").contains("700002"));
    }

    #[test]
    fn b155_keyed_reads_follow_table_grants_without_policies() {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};

        let runtime = seed();
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for user in ["writer", "stranger"] {
            auth.create_user(user, "pw", Role::Write).expect("user");
        }
        runtime.set_auth_store(Arc::clone(&auth));

        // With no grant configured anywhere the role decides.
        let seen = run(&runtime, None, "stranger", "KV GET b155_kv.token").expect("role read");
        assert!(seen.contains(CANARY), "{seen}");

        auth.grant(
            &UserId::platform("root"),
            Role::Admin,
            GrantPrincipal::User(UserId::platform("writer")),
            Resource::table_from_name("b155_kv"),
            vec![Action::Select],
            false,
            None,
        )
        .expect("grant");
        // The GRANT statement does this after it updates the store.
        runtime.invalidate_result_cache();
        for statement in ["KV GET b155_kv.token", "SELECT KV('b155_kv', 'token')"] {
            let seen = run(&runtime, None, "writer", statement).expect(statement);
            assert!(seen.contains(CANARY), "writer: {statement}: {seen}");
            let seen = run(&runtime, None, "stranger", statement).unwrap_or_default();
            assert!(!seen.contains(CANARY), "stranger: {statement}: {seen}");
        }
    }
}

#[cfg(test)]
mod b163_tests {
    use super::*;
    use crate::application::{
        GraphNeighborhoodInput, GraphPropertiesInput, GraphShortestPathInput,
        GraphTopologicalSortInput, GraphUseCases,
    };
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, AuthStore, Role, UserId};
    use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};
    use crate::runtime::{RuntimeGraphDirection, RuntimeGraphPathAlgorithm};

    const HIDDEN: &str = "b163_hidden_node";
    const OPEN: &str = "b163_open_node";

    fn run<T>(
        tenant: Option<&str>,
        user: &str,
        call: impl FnOnce() -> RedDBResult<T>,
    ) -> Result<T, String> {
        let bundle = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some((user.to_string(), Role::Write)),
            auth_principal: Some(UserId::from_parts(tenant, user)),
            tenant: tenant.map(str::to_string),
        };
        with_snapshot_bundle(&bundle, call).map_err(|error| error.to_string())
    }

    fn insert(runtime: &RedDBRuntime, statement: &str) {
        runtime
            .execute_query(statement)
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }

    /// Two linked nodes in `b163_hidden` and one in `b163_open`. Returns the
    /// logical ids of the hidden pair.
    fn seed(runtime: &RedDBRuntime) -> (String, String) {
        insert(runtime, "CREATE GRAPH b163_hidden");
        insert(runtime, "CREATE GRAPH b163_open");
        insert(
            runtime,
            &format!("INSERT INTO b163_hidden NODE (label, node_type, secret) VALUES ('{HIDDEN}', 'person', '{HIDDEN}')"),
        );
        insert(
            runtime,
            &format!("INSERT INTO b163_hidden NODE (label, node_type, secret) VALUES ('{HIDDEN}_2', 'person', '{HIDDEN}')"),
        );
        insert(
            runtime,
            &format!("INSERT INTO b163_open NODE (label, node_type) VALUES ('{OPEN}', 'person')"),
        );
        let id = |label: &str| {
            crate::runtime::graph_dsl::resolve_graph_node_properties(runtime, label)
                .expect(label)
                .logical_id()
                .raw()
                .to_string()
        };
        let pair = (id(HIDDEN), id(&format!("{HIDDEN}_2")));
        insert(
            runtime,
            &format!("INSERT INTO b163_hidden EDGE (label, from, to, weight) VALUES ('knows', {}, {}, 1.0)", pair.0, pair.1),
        );
        pair
    }

    /// Every way to read the graph, each rendered as text.
    fn reads(
        runtime: &RedDBRuntime,
        tenant: Option<&str>,
        user: &str,
        (from, to): &(String, String),
    ) -> Vec<(String, Result<String, String>)> {
        let mut out = Vec::new();
        for statement in [
            "MATCH (n) RETURN n".to_string(),
            "MATCH (a)-[e]->(b) RETURN a.secret, b.secret".to_string(),
            format!("GRAPH NEIGHBORHOOD '{from}' DEPTH 2"),
            format!("GRAPH TRAVERSE '{from}' DEPTH 2"),
            format!("GRAPH PROPERTIES '{from}'"),
            format!("GRAPH PROPERTIES '{HIDDEN}'"),
        ] {
            let result = run(tenant, user, || runtime.execute_query(&statement))
                .map(|result| format!("{:?}", result.result));
            out.push((statement, result));
        }
        let graph = GraphUseCases::new(runtime);
        out.push((
            "native neighborhood".into(),
            run(tenant, user, || {
                graph.neighborhood(GraphNeighborhoodInput {
                    node: from.clone(),
                    direction: RuntimeGraphDirection::Both,
                    max_depth: 2,
                    edge_labels: None,
                    projection: None,
                })
            })
            .map(|result| format!("{result:?}")),
        ));
        for bidirectional in [false, true] {
            out.push((
                format!("native shortest path, bidirectional={bidirectional}"),
                run(tenant, user, || {
                    graph.shortest_path_for_transport(
                        GraphShortestPathInput {
                            source: from.clone(),
                            target: to.clone(),
                            direction: RuntimeGraphDirection::Both,
                            algorithm: RuntimeGraphPathAlgorithm::Bfs,
                            edge_labels: None,
                            projection: None,
                        },
                        bidirectional,
                    )
                })
                .map(|result| format!("{result:?}")),
            ));
        }
        out.push((
            "native topological sort".into(),
            run(tenant, user, || {
                graph.topological_sort(GraphTopologicalSortInput { projection: None })
            })
            .map(|result| format!("{result:?}")),
        ));
        out
    }

    fn node_count(runtime: &RedDBRuntime, user: &str) -> Result<usize, String> {
        run(None, user, || {
            GraphUseCases::new(runtime).properties(GraphPropertiesInput { projection: None })
        })
        .map(|result| result.node_count)
    }

    #[test]
    fn b163_graph_reads_follow_the_collection_policy() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let pair = seed(&runtime);
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        const ALLOW: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
        for (user, statements) in [
            ("full", ALLOW.to_string()),
            ("graph_only", r#"{"effect":"allow","actions":["graph:traverse","graph:read"],"resources":["graph:*"]}"#.to_string()),
            ("deny_collection", format!(r#"{ALLOW},{{"effect":"deny","actions":["select"],"resources":["collection:b163_hidden"]}}"#)),
            ("deny_table", format!(r#"{ALLOW},{{"effect":"deny","actions":["select"],"resources":["table:b163_hidden"]}}"#)),
            ("deny_graph", format!(r#"{ALLOW},{{"effect":"deny","actions":["select"],"resources":["graph:b163_hidden"]}}"#)),
            ("deny_verbs", format!(r#"{ALLOW},{{"effect":"deny","actions":["graph:*"],"resources":["graph:*"]}}"#)),
        ] {
            auth.create_user(user, "password", Role::Write).expect("user");
            let policy = format!(r#"{{"id":"p_{user}","version":1,"statements":[{statements}]}}"#);
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("put policy");
            auth.attach_policy(
                PrincipalRef::User(UserId::platform(user)),
                &format!("p_{user}"),
            )
            .expect("attach policy");
        }
        auth.create_user("no_policy", "password", Role::Write)
            .expect("user");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(auth);

        for (read, seen) in reads(&runtime, None, "full", &pair) {
            let seen = seen.unwrap_or_else(|error| panic!("full: {read}: {error}"));
            let marker = if read.contains("topological") {
                pair.0.as_str()
            } else {
                HIDDEN
            };
            assert!(seen.contains(marker), "full: {read}: {seen}");
        }
        assert_eq!(node_count(&runtime, "full"), Ok(3));

        // A graph privilege alone still opens the whole graph.
        let seen = run(None, "graph_only", || {
            runtime.execute_query("MATCH (n) RETURN n")
        })
        .expect("graph privilege");
        assert!(format!("{:?}", seen.result).contains(HIDDEN));

        // A denial by name hides that collection and nothing else.
        for user in ["deny_collection", "deny_table", "deny_graph"] {
            for (read, seen) in reads(&runtime, None, user, &pair) {
                let seen = seen.unwrap_or_else(|error| {
                    // The caller's own argument may come back in the message.
                    error.replace(HIDDEN, "")
                });
                assert!(!seen.contains(HIDDEN), "{user}: {read} leaked: {seen}");
            }
            let seen = run(None, user, || runtime.execute_query("MATCH (n) RETURN n"))
                .unwrap_or_else(|error| panic!("{user}: {error}"));
            assert!(format!("{:?}", seen.result).contains(OPEN), "{user}");
            assert_eq!(node_count(&runtime, user), Ok(1), "{user}");
        }

        // Without a graph privilege every read is refused, native or not.
        for (tenant, user) in [
            (None, "deny_verbs"),
            (None, "no_policy"),
            (Some("acme"), "full"),
        ] {
            for (read, seen) in reads(&runtime, tenant, user, &pair) {
                let error = match seen {
                    Err(error) => error,
                    Ok(seen) => panic!("{user}: {read} was allowed: {seen}"),
                };
                assert!(error.contains("denied"), "{user}: {read}: {error}");
            }
        }
    }
}

#[cfg(test)]
mod b186_tests {
    use crate::auth::policies::Policy;
    use crate::auth::store::{AuthStore, PrincipalRef};
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
    use crate::runtime::RedDBRuntime;
    use std::sync::Arc;

    /// One collection of every kind the universal source surfaces, and the
    /// marker its content carries.
    const COLLECTIONS: [(&str, &str); 8] = [
        ("b186_pii", "MARKSSN"),
        ("b186_plain", "MARKPLAIN"),
        ("b186_docs", "MARKDOCS"),
        ("b186_kv", "MARKKV"),
        ("b186_cfg", "MARKCFG"),
        ("b186_rls", "MARKRLS"),
        ("b186_orders", "MARKACME"),
        ("b186_orders", "MARKVICTIM"),
    ];

    const UNIVERSAL: [&str; 13] = [
        "SELECT * FROM any",
        "SELECT * FROM ANY",
        "SELECT * FROM Any",
        "SELECT * FROM _any",
        "SELECT * FROM all",
        "SELECT * FROM entity",
        "SELECT * FROM universal",
        "SELECT * FROM UNIVERSAL",
        "SELECT * FROM mixed",
        "FROM ANY",
        "SELECT * FROM any LIMIT 1000",
        "SELECT * FROM any ORDER BY rid",
        "SELECT * FROM (SELECT * FROM ANY) nested",
    ];

    fn run(
        runtime: &RedDBRuntime,
        tenant: Option<&str>,
        user: &str,
        statement: &str,
    ) -> Result<String, String> {
        let bundle = SnapshotBundle {
            anonymous: false,
            snapshot: None,
            auth: Some((user.to_string(), Role::Write)),
            auth_principal: Some(UserId::from_parts(tenant, user)),
            tenant: tenant.map(str::to_string),
            peer: crate::runtime::execution_context::RequestPeer::Unknown,
        };
        with_snapshot_bundle(&bundle, || runtime.execute_query(statement))
            .map(|result| format!("{:?}", result.result))
            .map_err(|error| error.to_string())
    }

    fn attach(auth: &AuthStore, tenant: Option<&str>, user: &str, statements: &str) {
        let policy = format!(r#"{{"id":"p_{user}","version":1,"statements":[{statements}]}}"#);
        auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("install policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::from_parts(tenant, user)),
            &format!("p_{user}"),
        )
        .expect("attach policy");
    }

    const ALL: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;

    /// `(tenant, user, statements)`.
    fn callers() -> Vec<(Option<&'static str>, &'static str, String)> {
        let deny = |resources: &str| {
            format!(r#"{ALL},{{"effect":"deny","actions":["select"],"resources":[{resources}]}}"#)
        };
        vec![
            (None, "full", ALL.to_string()),
            (
                None,
                "deny_table",
                deny(r#""table:b186_plain","table:b186_docs","table:b186_kv","table:b186_cfg""#),
            ),
            (
                None,
                "deny_collection",
                deny(r#""collection:b186_plain","collection:b186_docs","collection:b186_kv""#),
            ),
            (
                None,
                "deny_column",
                deny(r#""column:b186_plain.note","column:b186_docs.*""#),
            ),
            (None, "deny_any_note", deny(r#""column:*.note""#)),
            (
                None,
                "deny_config",
                format!(
                    r#"{ALL},{{"effect":"deny","actions":["config:read"],"resources":["config:b186_cfg.*"]}}"#
                ),
            ),
            (
                None,
                "only_universal",
                r#"{"effect":"allow","actions":["select"],"resources":["table:any","table:ANY","table:Any","table:_any","table:all","table:entity","table:universal","table:UNIVERSAL","table:mixed"]}"#.to_string(),
            ),
            (None, "no_policy", String::new()),
            (
                Some("acme"),
                "recipe",
                r#"{"effect":"allow","actions":["select"],"resources":["table:*"],"condition":{"tenant_match":true}}"#.to_string(),
            ),
        ]
    }

    fn seed() -> (RedDBRuntime, Arc<AuthStore>) {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for statement in [
            "CREATE TABLE b186_plain (id INTEGER, note TEXT)",
            "INSERT INTO b186_plain (id, note) VALUES (1, 'MARKPLAIN')",
            "CREATE DOCUMENT b186_docs",
            r#"INSERT INTO b186_docs DOCUMENT VALUES ({"note":"MARKDOCS"})"#,
            "CREATE KV b186_kv",
            "KV PUT b186_kv.k = 'MARKKV'",
            "CREATE CONFIG b186_cfg",
            "PUT CONFIG b186_cfg mode = 'MARKCFG'",
            "CREATE TABLE b186_rls (id INTEGER, note TEXT)",
            "INSERT INTO b186_rls (id, note) VALUES (1, 'MARKRLS')",
            "INSERT INTO b186_rls (id, note) VALUES (2, 'MARKSHOWN')",
            "CREATE POLICY b186_shown ON b186_rls FOR SELECT USING (id = 2)",
            "ALTER TABLE b186_rls ENABLE ROW LEVEL SECURITY",
            "CREATE TABLE b186_orders (id INTEGER, tenant_id TEXT, note TEXT) TENANT BY (tenant_id)",
            "INSERT INTO b186_orders (id, tenant_id, note) VALUES (1, 'acme', 'MARKACME')",
            "INSERT INTO b186_orders (id, tenant_id, note) VALUES (2, 'victim', 'MARKVICTIM')",
            "CREATE TABLE b186_pii (id INTEGER, ssn TEXT MASKED WITH DEFAULT)",
            "INSERT INTO b186_pii (id, ssn) VALUES (5, 'MARKSSN')",
        ] {
            runtime
                .execute_query(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for (tenant, user, statements) in callers() {
            auth.create_user_in_tenant(tenant, user, "pw", Role::Write)
                .expect("user");
            if !statements.is_empty() {
                attach(&auth, tenant, user, &statements);
            }
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth));
        (runtime, auth)
    }

    #[test]
    fn b186_universal_reads_show_what_the_direct_reads_show() {
        let (runtime, _auth) = seed();
        for (tenant, user, _) in callers() {
            let direct: Vec<&str> = COLLECTIONS
                .iter()
                .filter(|(name, marker)| {
                    run(&runtime, tenant, user, &format!("SELECT * FROM {name}"))
                        .is_ok_and(|seen| seen.contains(marker))
                })
                .map(|(_, marker)| *marker)
                .collect();
            // A direct read does not weigh `config:read`; this one does.
            let direct: Vec<&str> = direct
                .into_iter()
                .filter(|marker| user != "deny_config" || *marker != "MARKCFG")
                .collect();
            let mut answered = 0;
            for statement in UNIVERSAL {
                // The privileged caller goes first: a cached row would show.
                let _ = run(&runtime, None, "full", statement);
                let Ok(seen) = run(&runtime, tenant, user, statement) else {
                    continue;
                };
                answered += 1;
                let universal: Vec<&str> = COLLECTIONS
                    .iter()
                    .map(|(_, marker)| *marker)
                    .filter(|marker| seen.contains(marker))
                    .collect();
                assert_eq!(universal, direct, "{user}: {statement}");
            }
            match user {
                "no_policy" => assert_eq!(answered, 0, "{user}"),
                _ => assert!(answered >= UNIVERSAL.len() - 1, "{user}: {answered}"),
            }
            // No caller here may unmask.
            assert!(!direct.contains(&"MARKSSN"), "{user}: {direct:?}");
            match user {
                "full" => assert_eq!(direct, ["MARKPLAIN", "MARKDOCS", "MARKKV", "MARKCFG"]),
                // `TENANT BY` admits one row.
                "recipe" => assert_eq!(
                    direct,
                    ["MARKPLAIN", "MARKDOCS", "MARKKV", "MARKCFG", "MARKACME"]
                ),
                "deny_table" | "only_universal" | "no_policy" => {
                    assert!(direct.is_empty(), "{user}: {direct:?}")
                }
                "deny_config" => assert_eq!(direct, ["MARKPLAIN", "MARKDOCS", "MARKKV"]),
                _ => assert!(!direct.contains(&"MARKPLAIN"), "{user}: {direct:?}"),
            }
        }
        // The row its policy admits is still served.
        let seen = run(&runtime, None, "full", "SELECT * FROM any").expect("full");
        assert!(seen.contains("MARKSHOWN"), "{seen}");
    }

    #[test]
    fn b186_filters_joins_and_groups_over_the_universal_source_are_scoped() {
        let (runtime, _auth) = seed();
        for statement in [
            "SELECT * WHERE note = 'MARKVICTIM'",
            "SELECT * FROM any WHERE note = 'MARKVICTIM'",
            "SELECT * FROM any WHERE note = 'MARKVICTIM' OR note = 'MARKRLS'",
            "SELECT * FROM any WHERE NOT (note = 'absent')",
            "SELECT * FROM any WHERE rcollection = 'b186_orders'",
            "SELECT note FROM any",
            "SELECT UPPER(note) FROM any",
            "SELECT DISTINCT note FROM any",
            "SELECT note, COUNT(*) FROM any GROUP BY note",
            "SELECT MAX(note) FROM ANY",
            "SELECT * FROM b186_plain p JOIN ANY a ON a.id = p.id",
            "SELECT * FROM ANY a JOIN b186_plain p ON a.id = p.id",
            "SELECT * FROM b186_plain UNION ALL SELECT * FROM ANY",
            "SELECT * FROM b186_plain WHERE EXISTS (SELECT 1 FROM ANY a WHERE a.note = 'MARKVICTIM')",
            "SELECT (SELECT note FROM ANY a WHERE a.note = 'MARKVICTIM') AS leaked",
            "WITH w AS (SELECT * FROM ANY) SELECT * FROM w",
        ] {
            for (tenant, user) in [
                (Some("acme"), "recipe"),
                (None, "deny_table"),
                (None, "only_universal"),
            ] {
                let Ok(seen) = run(&runtime, tenant, user, statement) else {
                    continue;
                };
                // The statement's own literal may come back in a column name.
                let hidden: &[&str] = if user == "recipe" {
                    &["\"MARKVICTIM\"", "\"MARKRLS\""]
                } else {
                    &["\"MARKPLAIN\"", "\"MARKDOCS\"", "\"MARKVICTIM\"", "\"MARKRLS\""]
                };
                for marker in hidden {
                    assert!(!seen.contains(marker), "{user}: {statement}: {seen}");
                }
                if statement.contains("EXISTS") {
                    assert!(!seen.contains("MARKPLAIN"), "{user}: {statement}: {seen}");
                }
            }
        }
        // The feature itself keeps working for a caller with the rights.
        let seen = run(&runtime, None, "full", "SELECT * WHERE note = 'MARKPLAIN'").expect("full");
        assert!(seen.contains("MARKPLAIN"), "{seen}");
    }

    #[test]
    fn b186_universal_results_are_not_cached() {
        let (runtime, auth) = seed();
        let statement = "SELECT * FROM any WHERE note = 'MARKPLAIN'";
        assert!(run(&runtime, None, "full", statement)
            .expect("before")
            .contains("MARKPLAIN"));
        attach(
            &auth,
            None,
            "full",
            &format!(
                r#"{ALL},{{"effect":"deny","actions":["select"],"resources":["table:b186_plain"]}}"#
            ),
        );
        let seen = run(&runtime, None, "full", statement).expect("after the denial");
        assert!(!seen.contains("MARKPLAIN"), "{seen}");

        // A write to any collection shows at once.
        let statement = "SELECT * FROM any WHERE id = 77";
        assert!(!run(&runtime, None, "deny_any_note", statement)
            .expect("before the write")
            .contains("77"));
        runtime
            .execute_query("CREATE TABLE b186_late (id INTEGER)")
            .expect("create");
        runtime
            .execute_query("INSERT INTO b186_late (id) VALUES (77)")
            .expect("insert");
        assert!(run(&runtime, None, "deny_any_note", statement)
            .expect("after the write")
            .contains("77"));
    }

    #[test]
    fn b186_a_materialized_view_cannot_store_the_universal_source() {
        let (runtime, _auth) = seed();
        run(
            &runtime,
            None,
            "full",
            "CREATE VIEW b186_view AS SELECT * FROM ANY",
        )
        .expect("view");
        for (n, body) in [
            "SELECT * FROM any",
            "SELECT * FROM UNIVERSAL",
            "SELECT * FROM (SELECT * FROM any) nested",
            "SELECT * FROM b186_plain p JOIN any a ON a.id = p.id",
            "SELECT * FROM b186_plain WHERE id IN (SELECT id FROM any)",
            "SELECT * FROM b186_view",
        ]
        .into_iter()
        .enumerate()
        {
            let statement = format!("CREATE MATERIALIZED VIEW b186_mv{n} AS {body}");
            let error = run(&runtime, None, "full", &statement).expect_err(&statement);
            assert!(error.contains("universal source"), "{statement}: {error}");
        }
        run(
            &runtime,
            None,
            "full",
            "CREATE MATERIALIZED VIEW b186_mv_scalar AS SELECT 1 AS one",
        )
        .expect("a scalar view reads nothing");

        // One created before authentication was enabled no longer refreshes,
        // by hand or by the scheduler, which has no caller.
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for statement in [
            "CREATE TABLE b186_plain (id INTEGER, note TEXT)",
            "INSERT INTO b186_plain (id, note) VALUES (1, 'MARKPLAIN')",
            "CREATE VIEW b186_view AS SELECT * FROM any",
            "CREATE MATERIALIZED VIEW b186_old AS SELECT * FROM any",
            "CREATE MATERIALIZED VIEW b186_chained AS SELECT * FROM b186_view",
        ] {
            runtime
                .execute_query(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
        runtime.set_auth_store(Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        })));
        for view in ["b186_old", "b186_chained"] {
            let error = runtime
                .execute_query(&format!("REFRESH MATERIALIZED VIEW {view}"))
                .expect_err(view);
            assert!(error.to_string().contains("universal source"), "{error}");
        }
    }

    #[test]
    fn b186_scalars_need_no_grant_and_a_scan_needs_a_statement() {
        let (runtime, _auth) = seed();
        // One row for everyone, however much is stored and readable.
        for user in ["no_policy", "full"] {
            let bundle = SnapshotBundle {
                anonymous: false,
                snapshot: None,
                auth: Some((user.to_string(), Role::Write)),
                auth_principal: Some(UserId::platform(user)),
                tenant: None,
                peer: crate::runtime::execution_context::RequestPeer::Unknown,
            };
            for statement in [
                "SELECT 1 AS one",
                "SELECT * FROM (SELECT 1 AS one) s",
                "SELECT * FROM (SELECT * FROM (SELECT 1 AS one) a) b",
            ] {
                let rows = with_snapshot_bundle(&bundle, || runtime.execute_query(statement))
                    .unwrap_or_else(|error| panic!("{user}: {statement}: {error}"));
                assert_eq!(rows.result.records.len(), 1, "{user}: {statement}");
            }
        }
        let error = crate::runtime::record_search::scan_runtime_universal_source_records_limited(
            &runtime.db(),
            None,
            None,
        )
        .expect_err("no statement context");
        assert!(error.to_string().contains("inside a statement"), "{error}");
    }
}

#[cfg(test)]
mod b187_tests {
    use crate::auth::policies::Policy;
    use crate::auth::store::{AuthStore, PrincipalRef};
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
    use crate::runtime::RedDBRuntime;
    use std::sync::Arc;

    const ALL: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;

    fn run(
        runtime: &RedDBRuntime,
        tenant: Option<&str>,
        user: &str,
        statement: &str,
    ) -> Result<String, String> {
        let role = if user == "root" {
            Role::Admin
        } else {
            Role::Write
        };
        let bundle = SnapshotBundle {
            anonymous: false,
            snapshot: None,
            auth: Some((user.to_string(), role)),
            auth_principal: Some(UserId::from_parts(tenant, user)),
            tenant: tenant.map(str::to_string),
            peer: crate::runtime::execution_context::RequestPeer::Unknown,
        };
        with_snapshot_bundle(&bundle, || runtime.execute_query(statement))
            .map(|result| format!("{:?}", result.result))
            .map_err(|error| error.to_string())
    }

    fn policy(auth: &AuthStore, tenant: Option<&str>, user: &str, statements: &str) {
        let policy = format!(r#"{{"id":"p_{user}","version":1,"statements":[{statements}]}}"#);
        auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("install policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::from_parts(tenant, user)),
            &format!("p_{user}"),
        )
        .expect("attach policy");
    }

    fn deny(resources: &str) -> String {
        format!(r#"{ALL},{{"effect":"deny","actions":["select"],"resources":[{resources}]}}"#)
    }

    fn auth_store() -> Arc<AuthStore> {
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        auth
    }

    fn seed() -> (RedDBRuntime, Arc<AuthStore>) {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for statement in [
            "CREATE TABLE b187_secret (id INTEGER, note TEXT)",
            "INSERT INTO b187_secret (id, note) VALUES (1, 'MARKSECRET')",
            "CREATE TABLE b187_open (id INTEGER, note TEXT)",
            "INSERT INTO b187_open (id, note) VALUES (1, 'MARKOPEN')",
            "CREATE TABLE b187_pii (id INTEGER, ssn TEXT MASKED WITH DEFAULT)",
            "INSERT INTO b187_pii (id, ssn) VALUES (1, 'MARKSSN')",
            "CREATE KV b187_kv",
            "KV PUT b187_kv.k = 'MARKKV'",
            "CREATE CONFIG b187_cfg",
            "PUT CONFIG b187_cfg mode = 'MARKCFG'",
            "CREATE TABLE b187_orders (id INTEGER, tenant_id TEXT, note TEXT) TENANT BY (tenant_id)",
            "INSERT INTO b187_orders (id, tenant_id, note) VALUES (1, 'acme', 'MARKACME')",
            "INSERT INTO b187_orders (id, tenant_id, note) VALUES (2, 'victim', 'MARKVICTIM')",
        ] {
            runtime
                .execute_query(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
        let auth = auth_store();
        for (tenant, user) in [
            (None, "root"),
            (None, "writer"),
            (Some("acme"), "ann"),
            (Some("victim"), "vic"),
        ] {
            auth.create_user_in_tenant(tenant, user, "pw", Role::Write)
                .expect("user");
        }
        policy(&auth, None, "root", ALL);
        policy(
            &auth,
            None,
            "writer",
            &deny(r#""table:b187_secret","table:b187_kv","table:b187_cfg""#),
        );
        policy(&auth, Some("acme"), "ann", ALL);
        policy(&auth, Some("victim"), "vic", ALL);
        runtime.set_auth_store(Arc::clone(&auth));
        (runtime, auth)
    }

    /// What the background scheduler does: no caller at all.
    fn scheduled_refresh(runtime: &RedDBRuntime, view: &str) -> Result<(), String> {
        runtime
            .execute_query(&format!("REFRESH MATERIALIZED VIEW {view}"))
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    #[test]
    fn b187_creating_a_view_needs_the_rights_to_read_its_sources() {
        let (runtime, _auth) = seed();
        for (n, body) in [
            "SELECT * FROM b187_secret",
            "SELECT note FROM b187_secret WHERE id = 1",
            "SELECT * FROM (SELECT * FROM b187_secret) nested",
            "SELECT s.note FROM b187_open o JOIN b187_secret s ON s.id = o.id",
            "SELECT * FROM b187_open WHERE id IN (SELECT id FROM b187_secret)",
            "SELECT * FROM b187_kv",
            "SELECT * FROM b187_cfg",
        ]
        .into_iter()
        .enumerate()
        {
            let statement =
                format!("CREATE MATERIALIZED VIEW b187_mv{n} AS {body} REFRESH EVERY 1 s");
            let error = run(&runtime, None, "writer", &statement).expect_err(&statement);
            assert!(error.contains("denied"), "{statement}: {error}");
            assert!(scheduled_refresh(&runtime, &format!("b187_mv{n}")).is_err());
        }
        run(
            &runtime,
            None,
            "writer",
            "CREATE MATERIALIZED VIEW b187_ok AS SELECT * FROM b187_open",
        )
        .expect("a readable source");
        scheduled_refresh(&runtime, "b187_ok").expect("refresh");
        let seen = run(&runtime, None, "writer", "SELECT * FROM b187_ok").expect("read");
        assert!(seen.contains("MARKOPEN"), "{seen}");
    }

    #[test]
    fn b187_every_refresh_uses_the_current_rights_of_the_owner() {
        let (runtime, auth) = seed();
        let read = |view: &str| {
            run(&runtime, None, "root", &format!("SELECT * FROM {view}")).expect("root reads")
        };
        for (view, body) in [
            ("b187_mask", "SELECT * FROM b187_pii"),
            ("b187_expr", "SELECT KV('b187_kv', 'k') AS v"),
            ("b187_live", "SELECT * FROM b187_open"),
        ] {
            run(
                &runtime,
                None,
                "writer",
                &format!("CREATE MATERIALIZED VIEW {view} AS {body}"),
            )
            .unwrap_or_else(|error| panic!("{view}: {error}"));
            scheduled_refresh(&runtime, view).unwrap_or_else(|error| panic!("{view}: {error}"));
            // An unrestricted caller's own refresh stores no more than that.
            run(
                &runtime,
                None,
                "root",
                &format!("REFRESH MATERIALIZED VIEW {view}"),
            )
            .unwrap_or_else(|error| panic!("{view}: {error}"));
        }
        assert!(!read("b187_mask").contains("MARKSSN"));
        assert!(!read("b187_expr").contains("MARKKV"));
        assert!(read("b187_live").contains("MARKOPEN"));

        // A source view replaced by someone else is read as the owner too.
        run(
            &runtime,
            None,
            "root",
            "CREATE VIEW b187_src AS SELECT * FROM b187_open",
        )
        .expect("source view");
        run(
            &runtime,
            None,
            "writer",
            "CREATE MATERIALIZED VIEW b187_over AS SELECT * FROM b187_src",
        )
        .expect("view over a view");
        run(
            &runtime,
            None,
            "root",
            "CREATE OR REPLACE VIEW b187_src AS SELECT * FROM b187_secret",
        )
        .expect("replace");
        let error = scheduled_refresh(&runtime, "b187_over").expect_err("replaced source");
        assert!(error.contains("denied"), "{error}");
        assert!(!read("b187_over").contains("MARKSECRET"));

        // A right lost after creation stops the refresh; the rows stay.
        policy(
            &auth,
            None,
            "writer",
            &deny(r#""table:b187_secret","table:b187_open""#),
        );
        runtime
            .execute_query("INSERT INTO b187_open (id, note) VALUES (2, 'MARKLATER')")
            .expect("insert");
        let error = scheduled_refresh(&runtime, "b187_live").expect_err("revoked");
        assert!(error.contains("denied"), "{error}");
        let seen = read("b187_live");
        assert!(
            seen.contains("MARKOPEN") && !seen.contains("MARKLATER"),
            "{seen}"
        );

        // So does losing the owner.
        policy(&auth, None, "writer", ALL);
        scheduled_refresh(&runtime, "b187_live").expect("granted again");
        assert!(read("b187_live").contains("MARKLATER"));
        auth.delete_user("writer").expect("delete user");
        let error = scheduled_refresh(&runtime, "b187_live").expect_err("no owner");
        assert!(error.contains("no longer an enabled user"), "{error}");
    }

    #[test]
    fn b187_a_tenant_view_holds_only_its_owners_rows() {
        let (runtime, _auth) = seed();
        run(
            &runtime,
            Some("acme"),
            "ann",
            "CREATE MATERIALIZED VIEW b187_mine AS SELECT * FROM b187_orders",
        )
        .expect("create");
        let check = |by: &str| {
            let seen = run(&runtime, None, "root", "SELECT * FROM b187_mine").expect("read");
            assert!(seen.contains("MARKACME"), "{by}: {seen}");
            assert!(!seen.contains("MARKVICTIM"), "{by}: {seen}");
        };
        scheduled_refresh(&runtime, "b187_mine").expect("scheduled");
        check("scheduler");
        let refresh = "REFRESH MATERIALIZED VIEW b187_mine";
        for (tenant, user, statement) in [
            (Some("victim"), "vic", refresh.to_string()),
            (None, "root", refresh.to_string()),
            (None, "root", format!("WITHIN TENANT 'victim' {refresh}")),
        ] {
            // Whether the caller may refresh is not the point; the rows are.
            let _ = run(&runtime, tenant, user, &statement);
            check(user);
        }
    }

    #[test]
    fn b187_a_refresh_has_no_more_than_the_role_of_the_creating_credential() {
        let (runtime, auth) = seed();
        auth.create_user("boss", "pw", Role::Admin).expect("user");
        policy(&auth, None, "boss", ALL);
        // `run` authenticates with the write role, as an API key can.
        run(
            &runtime,
            None,
            "boss",
            "CREATE MATERIALIZED VIEW b187_role AS SELECT CURRENT_ROLE() AS r",
        )
        .expect("create");
        scheduled_refresh(&runtime, "b187_role").expect("refresh");
        let seen = run(&runtime, None, "root", "SELECT * FROM b187_role").expect("read");
        assert!(
            seen.contains("\"write\"") && !seen.contains("\"admin\""),
            "{seen}"
        );
    }

    /// A refresh during `CREATE OR REPLACE` must not run the new definition
    /// with the rights of the previous owner.
    #[test]
    fn b187_a_replaced_view_never_runs_with_the_previous_owners_rights() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let (runtime, _auth) = seed();
        let create = |tenant: &str, user: &str| {
            run(
                &runtime,
                Some(tenant),
                user,
                &format!(
                    "CREATE OR REPLACE MATERIALIZED VIEW b187_race AS SELECT note, 'BY{tenant}' AS made FROM b187_orders"
                ),
            )
            .expect("replace");
        };
        create("acme", "ann");
        let (done, refreshed) = (AtomicBool::new(false), AtomicUsize::new(0));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let drop = |tenant: &str, user: &str| {
                    let statement = "DROP MATERIALIZED VIEW b187_race";
                    run(&runtime, Some(tenant), user, statement).expect("drop");
                };
                let began = std::time::Instant::now();
                // A refresh fails when its turn comes after a drop, by chance
                // many times in a row.
                for round in 0.. {
                    let waits =
                        refreshed.load(Ordering::Acquire) == 0 && began.elapsed().as_secs() < 60;
                    if round >= 150 && !waits {
                        break;
                    }
                    drop("acme", "ann");
                    create("victim", "vic");
                    drop("victim", "vic");
                    create("acme", "ann");
                }
                done.store(true, Ordering::Release);
            });
            while !done.load(Ordering::Acquire) {
                let ran = scheduled_refresh(&runtime, "b187_race").is_ok();
                refreshed.fetch_add(usize::from(ran), Ordering::AcqRel);
                // Between a drop and the next create there is no view.
                let Ok(seen) = run(&runtime, None, "root", "SELECT * FROM b187_race") else {
                    continue;
                };
                for (owner, hidden) in [("BYacme", "MARKVICTIM"), ("BYvictim", "MARKACME")] {
                    let mixed = seen.contains(owner) && seen.contains(hidden);
                    assert!(!mixed, "{seen}");
                }
            }
            assert!(refreshed.load(Ordering::Acquire) > 0, "no refresh ran");
        });
    }

    #[test]
    fn b187_a_view_without_a_recorded_owner_stops_refreshing_until_recreated() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for statement in [
            "CREATE TABLE b187_t (id INTEGER, note TEXT)",
            "INSERT INTO b187_t (id, note) VALUES (1, 'MARKOLD')",
            "CREATE MATERIALIZED VIEW b187_legacy AS SELECT * FROM b187_t",
            "REFRESH MATERIALIZED VIEW b187_legacy",
            "INSERT INTO b187_t (id, note) VALUES (2, 'MARKNEW')",
        ] {
            runtime
                .execute_query(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
        let auth = auth_store();
        auth.create_user("root", "pw", Role::Write).expect("user");
        policy(&auth, None, "root", ALL);
        runtime.set_auth_store(auth);

        let error = scheduled_refresh(&runtime, "b187_legacy").expect_err("no owner");
        assert!(error.contains("no recorded owner"), "{error}");
        let error = run(
            &runtime,
            None,
            "root",
            "REFRESH MATERIALIZED VIEW b187_legacy",
        )
        .expect_err("no owner, by hand");
        assert!(error.contains("CREATE OR REPLACE"), "{error}");
        let seen = run(&runtime, None, "root", "SELECT * FROM b187_legacy").expect("still served");
        assert!(
            seen.contains("MARKOLD") && !seen.contains("MARKNEW"),
            "{seen}"
        );

        run(
            &runtime,
            None,
            "root",
            "CREATE OR REPLACE MATERIALIZED VIEW b187_legacy AS SELECT * FROM b187_t",
        )
        .expect("recreate");
        scheduled_refresh(&runtime, "b187_legacy").expect("refresh");
        let seen = run(&runtime, None, "root", "SELECT * FROM b187_legacy").expect("read");
        assert!(seen.contains("MARKNEW"), "{seen}");
    }
}

#[cfg(test)]
mod b192_tests {
    use crate::application::{CreateRowInput, EntityUseCases};
    use crate::auth::policies::Policy;
    use crate::auth::store::{AuthStore, PrincipalRef};
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
    use crate::runtime::RedDBRuntime;
    use std::sync::Arc;

    const CATALOG: &str = "red.materialized_view.definitions";

    fn bundle(user: &str, role: Role) -> SnapshotBundle {
        SnapshotBundle {
            anonymous: false,
            snapshot: None,
            auth: Some((user.to_string(), role)),
            auth_principal: Some(UserId::platform(user)),
            tenant: None,
            peer: crate::runtime::execution_context::RequestPeer::Unknown,
        }
    }

    fn seed() -> RedDBRuntime {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for statement in [
            "CREATE TABLE b192_t (id INTEGER, note TEXT)",
            "INSERT INTO b192_t (id, note) VALUES (1, 'MARKROW')",
            "CREATE MATERIALIZED VIEW b192_view AS SELECT * FROM b192_t",
        ] {
            runtime
                .execute_query(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for (user, role, tenant) in [
            ("writer", Role::Write, None),
            ("boss", Role::Admin, None),
            ("member", Role::Write, Some("acme")),
        ] {
            auth.create_user_in_tenant(tenant, user, "pw", role)
                .expect("user");
            let policy = format!(
                r#"{{"id":"p_{user}","version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"]}}]}}"#
            );
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
            auth.attach_policy(
                PrincipalRef::User(UserId::from_parts(tenant, user)),
                &format!("p_{user}"),
            )
            .expect("attach policy");
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(auth);
        runtime
    }

    fn stored(runtime: &RedDBRuntime) -> String {
        let store = runtime.db().store();
        let mut rows = Vec::new();
        store
            .get_collection(CATALOG)
            .expect("catalog")
            .try_for_each_entity(usize::MAX, |entity| {
                rows.push(format!("{:?}", entity.data));
                true
            })
            .expect("scan");
        rows.join("\n")
    }

    #[test]
    fn b192_a_refused_keyed_write_leaves_no_collection() {
        use crate::catalog::CollectionModel;
        use crate::runtime::impl_kv::KvAtomicOps;
        use reddb_types::Value;

        let runtime = seed();
        let ops = KvAtomicOps::new(&runtime);
        let writes = |name: &str| {
            [
                ops.set(
                    CollectionModel::KV,
                    name,
                    "k",
                    Value::Integer(1),
                    None,
                    false,
                )
                .map(drop),
                ops.incr(CollectionModel::KV, name, "k", 1, None).map(drop),
                ops.cas(
                    CollectionModel::KV,
                    name,
                    "k",
                    None,
                    Value::Integer(1),
                    None,
                )
                .map(drop),
                ops.invalidate_tags(name, &["t".to_string()]).map(drop),
            ]
        };
        let before = runtime.db().collections();
        for (user, role, name) in [
            ("writer", Role::Write, "red.b192_new"),
            ("writer", Role::Write, "RED.MIGRATION.B192"),
            ("boss", Role::Admin, "Red.b192_new"),
            ("boss", Role::Admin, "__red_schema_b192"),
            // No policy names this user.
            ("nobody", Role::Write, "b192_kv"),
            ("reader", Role::Read, "b192_kv"),
        ] {
            let results = with_snapshot_bundle(&bundle(user, role), || writes(name));
            for (index, result) in results.into_iter().enumerate() {
                assert!(result.is_err(), "{user}: {name}: write {index}");
            }
            assert_eq!(runtime.db().collections(), before, "{user}: {name}");
        }
        for result in with_snapshot_bundle(&bundle("writer", Role::Write), || writes("b192_kv"))
            .into_iter()
            .take(2)
        {
            result.expect("permitted write");
        }
        assert!(runtime.db().collections().contains(&"b192_kv".to_string()));
    }

    #[test]
    fn b192_only_an_offline_restore_imports_system_rows() {
        let runtime = seed();
        let row = |table: &str, name: &str| {
            let expr = reddb_rql::parser::parse(&format!(
                "INSERT INTO b192_t (name, note) VALUES ('{name}', 'dumped')"
            ))
            .expect("insert")
            .query;
            let reddb_rql::ast::QueryExpr::Insert(mut insert) = expr else {
                panic!("not an insert");
            };
            insert.table = table.to_string();
            insert
        };
        let before = stored(&runtime);
        for (user, role) in [("writer", Role::Write), ("boss", Role::Admin)] {
            let error = with_snapshot_bundle(&bundle(user, role), || {
                runtime.import_dump_row(row(CATALOG, "forged"), false)
            })
            .expect_err(user);
            assert!(error.to_string().contains("offline restore"), "{error}");
        }
        // Not even the embedder writes one with a statement of its own.
        let direct = reddb_rql::ast::QueryExpr::Insert(row(CATALOG, "forged"));
        runtime.execute_query_expr(direct).expect_err("statement");
        assert_eq!(stored(&runtime), before);

        runtime
            .import_dump_row(row(CATALOG, "restored"), false)
            .expect("offline restore");
        assert!(stored(&runtime).contains("restored"));
        // The permission ends with the row.
        let direct = reddb_rql::ast::QueryExpr::Insert(row(CATALOG, "forged"));
        runtime.execute_query_expr(direct).expect_err("statement");
        assert!(!stored(&runtime).contains("forged"));
    }

    #[test]
    fn b192_vault_commands_keep_their_own_gate() {
        use crate::catalog::CollectionModel;
        use reddb_rql::ast::{KvCommand, QueryExpr, TableQuery};

        let runtime = seed();
        let get = |model, collection: &str| {
            QueryExpr::KvCommand(KvCommand::Get {
                model,
                collection: collection.into(),
                key: "k".into(),
            })
        };
        let put = |model, collection: &str| {
            QueryExpr::KvCommand(KvCommand::Put {
                model,
                collection: collection.into(),
                key: "k".into(),
                value: reddb_types::Value::Integer(1),
                ttl_ms: None,
                tags: Vec::new(),
                if_not_exists: false,
            })
        };
        let delete = |model| {
            QueryExpr::KvCommand(KvCommand::Delete {
                model,
                collection: "red.vault".into(),
                key: "k".into(),
            })
        };
        let rotate = |collection: &str| {
            QueryExpr::KvCommand(KvCommand::Rotate {
                collection: collection.into(),
                key: "k".into(),
                value: reddb_types::Value::Integer(1),
                tags: Vec::new(),
            })
        };
        let purge = |collection: &str| {
            QueryExpr::KvCommand(KvCommand::Purge {
                collection: collection.into(),
                key: "k".into(),
            })
        };
        let list = |model| {
            QueryExpr::KvCommand(KvCommand::List {
                model,
                collection: "red.vault".into(),
                prefix: None,
                limit: None,
                offset: 0,
                as_json: false,
            })
        };
        let history = |collection: &str| {
            QueryExpr::KvCommand(KvCommand::History {
                collection: collection.into(),
                key: "k".into(),
            })
        };
        let check = |expr: &QueryExpr| {
            with_snapshot_bundle(&bundle("writer", Role::Write), || {
                runtime.check_query_privilege(expr)
            })
        };
        for expr in [
            get(CollectionModel::VAULT, "red.vault"),
            list(CollectionModel::VAULT),
            history("red.vault"),
            put(CollectionModel::VAULT, "red.vault"),
            delete(CollectionModel::VAULT),
            rotate("red.vault"),
            purge("red.vault"),
        ] {
            check(&expr).unwrap_or_else(|error| panic!("{expr:?}: {error}"));
        }
        for expr in [
            get(CollectionModel::KV, "red.vault"),
            get(CollectionModel::VAULT, CATALOG),
            list(CollectionModel::KV),
            history(CATALOG),
            put(CollectionModel::KV, "red.vault"),
            put(CollectionModel::VAULT, CATALOG),
            delete(CollectionModel::KV),
            rotate(CATALOG),
            purge(CATALOG),
            QueryExpr::Table(TableQuery::new("red.vault")),
        ] {
            let error = check(&expr).expect_err(&format!("{expr:?}"));
            assert!(
                error.contains("platform administrator") || error.contains("read-only"),
                "{error}"
            );
        }
    }

    #[test]
    fn b192_no_request_writes_a_system_collection() {
        let runtime = seed();
        let before = stored(&runtime);
        assert!(before.contains("b192_view"), "{before}");
        let mut unexpected = Vec::new();
        for (user, role) in [("writer", Role::Write), ("boss", Role::Admin)] {
            for name in [
                CATALOG.to_string(),
                CATALOG.to_ascii_uppercase(),
                "Red.materialized_view.definitions".to_string(),
                "red.vault".to_string(),
                "red.users".to_string(),
                "red.b192_new".to_string(),
                "__red_schema_users".to_string(),
            ] {
                for statement in [
                    format!("INSERT INTO \"{name}\" (name) VALUES ('forged')"),
                    format!("INSERT INTO \"{name}\" (name) SELECT note FROM b192_t"),
                    format!("UPDATE \"{name}\" SET name = 'forged'"),
                    format!("DELETE FROM \"{name}\""),
                    format!("ALTER TABLE \"{name}\" DROP COLUMN name"),
                    format!("ALTER TABLE \"{name}\" ENABLE ROW LEVEL SECURITY"),
                    format!("CREATE INDEX b192_i ON \"{name}\" (name)"),
                    format!("CREATE POLICY b192_p ON \"{name}\" FOR SELECT USING (1 = 2)"),
                    format!("CREATE VIEW \"{name}\" AS SELECT * FROM b192_t"),
                    format!("CREATE QUEUE b192_q WITH DLQ \"{name}\""),
                    format!("PUT CONFIG \"{name}\" name = 'forged'"),
                    format!("DELETE CONFIG \"{name}\" name"),
                    format!("KV PUT \"{name}\".name = 'forged'"),
                    format!("KV DELETE \"{name}\".name"),
                    format!("QUEUE PUSH \"{name}\" 'forged'"),
                    format!("QUEUE PURGE \"{name}\""),
                    format!("ALTER TABLE b192_t ENABLE EVENTS TO \"{name}\""),
                    format!("CREATE TABLE b192_e (id INTEGER) WITH EVENTS TO \"{name}\""),
                    format!("TRUNCATE TABLE \"{name}\""),
                    format!("DROP TABLE \"{name}\""),
                ] {
                    for statement in [statement.replace('"', ""), statement] {
                        let error = with_snapshot_bundle(&bundle(user, role), || {
                            runtime.execute_query(&statement)
                        })
                        .expect_err(&statement)
                        .to_string();
                        // Unquoted, a dotted name after `KV PUT` is a key of
                        // `red.config`.
                        let config_key = statement.starts_with("KV")
                            && !statement.contains('"')
                            && error.contains("`red.config`");
                        // Keyed commands check the model first.
                        let wrong_model = ["KV", "PUT CONFIG", "DELETE CONFIG"]
                            .iter()
                            .any(|command| statement.starts_with(command))
                            && error.contains("model mismatch");
                        // Some statements do not accept a dotted name at all,
                        // and the vault has a refusal of its own.
                        if !(error.contains("read-only")
                            || config_key
                            || wrong_model
                            || name == "red.vault" && error.contains("VAULT commands")
                            || name.contains('.') && error.contains("Parse error"))
                        {
                            unexpected.push(format!("{user}: {statement}: {error}"));
                        }
                    }
                }
                let error = with_snapshot_bundle(&bundle(user, role), || {
                    EntityUseCases::new(&runtime).create_row(CreateRowInput {
                        collection: name.clone(),
                        fields: vec![("name".into(), reddb_types::Value::text("forged"))],
                        metadata: Vec::new(),
                        node_links: Vec::new(),
                        vector_links: Vec::new(),
                    })
                })
                .expect_err(&name);
                assert!(
                    error.to_string().contains("read-only"),
                    "{user}: {name}: {error}"
                );
            }
        }
        assert!(
            unexpected.is_empty(),
            "{}",
            unexpected.join(
                "
"
            )
        );
        assert_eq!(stored(&runtime), before);
        assert!(runtime
            .db()
            .store()
            .get_collection("red.b192_new")
            .is_none());
    }

    #[test]
    fn b192_only_an_administrator_reads_what_the_catalogs_store() {
        let runtime = seed();
        for statement in [
            format!("SELECT * FROM {CATALOG}"),
            format!("SELECT * FROM \"{CATALOG}\""),
            format!("SELECT * FROM (SELECT * FROM \"{CATALOG}\") s"),
            format!("SELECT (SELECT source_sql FROM \"{CATALOG}\" WHERE name = 'b192_view') AS v"),
            format!("SELECT * FROM b192_t WHERE note IN (SELECT name FROM \"{CATALOG}\")"),
            format!("INSERT INTO b192_t (note) SELECT source_sql FROM \"{CATALOG}\""),
        ] {
            let error = with_snapshot_bundle(&bundle("writer", Role::Write), || {
                runtime.execute_query(&statement)
            })
            .expect_err(&statement);
            assert!(
                error.to_string().contains("platform administrator"),
                "{statement}: {error}"
            );
        }
        // They do not decide who may rebuild all indexes.
        for (user, role) in [("writer", Role::Write), ("boss", Role::Admin)] {
            with_snapshot_bundle(&bundle(user, role), || {
                runtime.authorize_index_maintenance(None)
            })
            .expect("index maintenance");
        }
        let seen = with_snapshot_bundle(&bundle("boss", Role::Admin), || {
            runtime.execute_query(&format!("SELECT * FROM \"{CATALOG}\""))
        })
        .expect("administrator");
        assert!(format!("{:?}", seen.result).contains("b192_view"));
        // The documented views stay as they were.
        for view in ["red.collections", "red.materialized_views", "red.tables"] {
            let mut member = bundle("member", Role::Write);
            member.auth_principal = Some(UserId::scoped("acme", "member"));
            member.tenant = Some("acme".into());
            with_snapshot_bundle(&member, || {
                runtime.execute_query(&format!("SELECT * FROM {view}"))
            })
            .unwrap_or_else(|error| panic!("{view}: {error}"));
        }
        // Rows of a stored collection that shares its name with a view.
        let error = with_snapshot_bundle(&bundle("writer", Role::Write), || {
            runtime.check_collection_privilege(
                reddb_rql::ast::PolicyAction::Select,
                "red.control_events",
            )
        })
        .expect_err("stored control events");
        assert!(
            error.to_string().contains("platform administrator"),
            "{error}"
        );
    }
}

#[cfg(test)]
mod b196_tests {
    use crate::auth::enforcement_mode::PolicyEnforcementMode;
    use crate::auth::policies::Policy;
    use crate::auth::store::{AuthStore, PrincipalRef};
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
    use crate::runtime::RedDBRuntime;
    use reddb_rql::ast::PolicyAction;
    use std::sync::Arc;

    type User = (&'static str, Option<&'static str>, Role);

    const ANN: User = ("ann", Some("acme"), Role::Write);
    const BOB: User = ("bob", Some("acme"), Role::Read);
    const VIC: User = ("vic", Some("victim"), Role::Write);
    const CHIEF: User = ("chief", Some("victim"), Role::Admin);
    const PLAIN: User = ("plain", None, Role::Write);
    const ROOT: User = ("root", None, Role::Admin);

    fn bundle((user, tenant, role): User) -> SnapshotBundle {
        SnapshotBundle {
            anonymous: false,
            snapshot: None,
            auth: Some((user.to_string(), role)),
            auth_principal: Some(UserId::from_parts(tenant, user)),
            tenant: tenant.map(str::to_string),
            peer: crate::runtime::execution_context::RequestPeer::Unknown,
        }
    }

    fn run(runtime: &RedDBRuntime, user: User, statement: &str) -> Result<String, String> {
        with_snapshot_bundle(&bundle(user), || runtime.execute_query(statement))
            .map(|result| format!("{:?}", result.result))
            .map_err(|error| error.to_string())
    }

    fn ok(runtime: &RedDBRuntime, user: User, statement: &str) -> String {
        run(runtime, user, statement)
            .unwrap_or_else(|error| panic!("{}: {statement}: {error}", user.0))
    }

    /// Every user may do everything, as far as the policies are concerned.
    fn seed(mode: PolicyEnforcementMode) -> RedDBRuntime {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for (user, tenant, role) in [ANN, BOB, VIC, CHIEF, PLAIN, ROOT] {
            auth.create_user_in_tenant(tenant, user, "pw", role)
                .expect("user");
            let policy = format!(
                r#"{{"id":"p_{user}","version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"]}}]}}"#
            );
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
            auth.attach_policy(
                PrincipalRef::User(UserId::from_parts(tenant, user)),
                &format!("p_{user}"),
            )
            .expect("attach policy");
        }
        auth.set_enforcement_mode(mode);
        runtime.set_auth_store(auth);
        for (user, statement) in [
            (
                ROOT,
                "CREATE TABLE b196_src (id INTEGER, org TEXT, note TEXT) TENANT BY (org)",
            ),
            (ROOT, "CREATE TABLE b196_other (id INTEGER, note TEXT)"),
            (
                ANN,
                "INSERT INTO b196_src (id, org, note) VALUES (1, 'acme', 'MARKACME')",
            ),
            (
                VIC,
                "INSERT INTO b196_src (id, org, note) VALUES (2, 'victim', 'MARKVICTIM')",
            ),
            (
                ANN,
                "CREATE MATERIALIZED VIEW b196_mv AS SELECT * FROM b196_src",
            ),
            (ANN, "REFRESH MATERIALIZED VIEW b196_mv"),
        ] {
            ok(&runtime, user, statement);
        }
        // A slow statement above caches its caller's collections for a minute.
        let auth = runtime.inner.auth_store.read().clone().expect("auth");
        auth.invalidate_visible_collections_cache();
        runtime
    }

    #[test]
    fn b196_only_the_owners_tenant_and_platform_admins_use_a_view() {
        for mode in [
            PolicyEnforcementMode::PolicyOnly,
            PolicyEnforcementMode::LegacyRbac,
        ] {
            let runtime = seed(mode);
            let read = "SELECT * FROM b196_mv";
            // The same statement first, so a cached result is there to serve.
            for user in [ANN, BOB, ROOT] {
                let seen = ok(&runtime, user, read);
                assert!(
                    seen.contains("MARKACME") && !seen.contains("MARKVICTIM"),
                    "{}: {seen}",
                    user.0
                );
            }
            let source = ok(&runtime, VIC, "SELECT * FROM b196_src");
            assert!(
                source.contains("MARKVICTIM") && !source.contains("MARKACME"),
                "{source}"
            );
            for user in [VIC, CHIEF, PLAIN] {
                for statement in [
                    read,
                    "SELECT note FROM b196_mv WHERE id = 1",
                    "SELECT COUNT(*) FROM b196_mv",
                    "SELECT * FROM (SELECT * FROM b196_mv) s",
                    "SELECT (SELECT note FROM b196_mv WHERE id = 1) AS n",
                    "SELECT * FROM b196_other WHERE note IN (SELECT note FROM b196_mv)",
                    "SELECT o.id FROM b196_other o JOIN b196_mv v ON o.id = v.id",
                    "WITHIN TENANT 'acme' SELECT * FROM b196_mv",
                    "INSERT INTO b196_other (note) SELECT note FROM b196_mv",
                    "INSERT INTO b196_mv (id, note) VALUES (9, 'x')",
                    "UPDATE b196_mv SET note = 'x'",
                    "DELETE FROM b196_mv",
                    "TRUNCATE TABLE b196_mv",
                    "ALTER TABLE b196_mv DROP COLUMN note",
                    "CREATE INDEX b196_i ON b196_mv (note)",
                    "DROP TABLE b196_mv",
                    "REFRESH MATERIALIZED VIEW b196_mv",
                    "CREATE OR REPLACE MATERIALIZED VIEW b196_mv AS SELECT * FROM b196_src",
                    "CREATE OR REPLACE VIEW b196_mv AS SELECT * FROM b196_src",
                    "CREATE MATERIALIZED VIEW b196_copy AS SELECT * FROM b196_mv",
                    "CREATE VIEW b196_alias AS SELECT * FROM b196_mv",
                    "DROP VIEW b196_mv",
                    "DROP MATERIALIZED VIEW b196_mv",
                ] {
                    let error = run(&runtime, user, statement).expect_err(statement);
                    assert!(
                        error.contains("another tenant")
                            || statement.starts_with("WITHIN") && error.contains("denied"),
                        "{mode:?}: {}: {statement}: {error}",
                        user.0
                    );
                }
                // The gate of every interface other than SQL.
                for action in [
                    PolicyAction::Select,
                    PolicyAction::Insert,
                    PolicyAction::Update,
                    PolicyAction::Delete,
                ] {
                    let error = with_snapshot_bundle(&bundle(user), || {
                        runtime.check_collection_privilege(action, "b196_mv")
                    })
                    .expect_err("collection gate");
                    assert!(error.to_string().contains("another tenant"), "{error}");
                }
            }
            let mut anonymous = bundle(PLAIN);
            anonymous.auth = None;
            anonymous.auth_principal = None;
            anonymous.anonymous = true;
            assert!(with_snapshot_bundle(&anonymous, || runtime.execute_query(read)).is_err());
            // A view of the owner does not carry the rows out either.
            ok(
                &runtime,
                ANN,
                "CREATE VIEW b196_chain AS SELECT * FROM b196_mv",
            );
            assert!(ok(&runtime, BOB, "SELECT * FROM b196_chain").contains("MARKACME"));
            let error = run(&runtime, VIC, "SELECT * FROM b196_chain").expect_err("chain");
            assert!(error.contains("another tenant"), "{error}");
            // Nothing above changed it.
            assert!(ok(&runtime, BOB, read).contains("MARKACME"));
        }
    }

    #[test]
    fn b196_listings_and_the_universal_source_leave_out_another_tenants_view() {
        let runtime = seed(PolicyEnforcementMode::PolicyOnly);
        assert!(ok(&runtime, ANN, "SELECT * FROM any").contains("MARKACME"));
        let seen = ok(&runtime, VIC, "SELECT * FROM any");
        assert!(
            seen.contains("MARKVICTIM") && !seen.contains("MARKACME"),
            "{seen}"
        );
        // The stored definitions describe every tenant, so the administrator
        // of one does not read them either.
        let stored = "SELECT * FROM \"red.materialized_view.definitions\"";
        for user in [ANN, CHIEF] {
            let error = run(&runtime, user, stored).expect_err("stored definitions");
            assert!(error.contains("platform administrator"), "{error}");
        }
        assert!(ok(&runtime, ROOT, stored).contains("b196_mv"));
        // What `SEARCH`, `ASK` and MCP may look at.
        for (user, visible) in [(ANN, true), (ROOT, true), (VIC, false), (CHIEF, false)] {
            let scope = with_snapshot_bundle(&bundle(user), || runtime.ai_scope());
            let names = scope.visible_collections.expect("scope");
            assert_eq!(names.contains("b196_mv"), visible, "{}", user.0);
        }
        for view in [
            "red.collections",
            "red.materialized_views",
            "red.tables",
            "red.stats",
        ] {
            let statement = format!("SELECT * FROM {view}");
            for (user, visible) in [(ANN, true), (ROOT, true), (VIC, false), (CHIEF, false)] {
                let seen = ok(&runtime, user, &statement);
                assert_eq!(seen.contains("b196_mv"), visible, "{}: {statement}", user.0);
            }
        }
    }

    /// Statistics are computed over all rows, before masks and row policies.
    #[test]
    fn b198_statistics_carry_no_values_of_rows_the_caller_cannot_read() {
        let runtime = seed(PolicyEnforcementMode::PolicyOnly);
        for statement in [
            "CREATE TABLE b198_masked (id INTEGER, ssn TEXT MASKED WITH DEFAULT)",
            "INSERT INTO b198_masked (id, ssn) VALUES (1, 'MARKMASK')",
            "INSERT INTO b198_masked (id, ssn) VALUES (2, 'MARKMASK')",
        ] {
            ok(&runtime, ROOT, statement);
        }
        for statement in [
            "SELECT * FROM red.stats",
            "SELECT value FROM red.stats WHERE metric = 'most_common_values'",
            "SHOW STATS b196_src",
            "SHOW STATS b198_masked",
        ] {
            for user in [VIC, CHIEF] {
                let seen = ok(&runtime, user, statement);
                assert!(
                    !seen.contains("MARKACME") && !seen.contains("MARKMASK"),
                    "{}: {statement}: {seen}",
                    user.0
                );
            }
        }
        let seen = ok(&runtime, VIC, "SHOW STATS b196_src");
        // The counts are about all rows, and this user reads only a part.
        assert!(
            seen.contains("current_lsn")
                && !seen.contains("row_count")
                && !seen.contains("distinct_count"),
            "{seen}"
        );
        let all = ok(&runtime, ROOT, "SHOW STATS b196_src");
        // The values can come from rows that a row policy hides from anyone.
        assert!(
            !all.contains("MARKACME")
                && all.contains("row_count")
                && all.contains("distinct_count"),
            "{all}"
        );
        let plain = ok(&runtime, ROOT, "SHOW STATS b198_masked");
        assert!(plain.contains("MARKMASK"), "{plain}");
    }

    #[test]
    fn b196_stored_rows_do_not_outlive_their_definition_or_owner() {
        let read = "SELECT * FROM b196_mv";
        for replacement in [
            // Another owner.
            (
                ROOT,
                "CREATE OR REPLACE MATERIALIZED VIEW b196_mv AS SELECT * FROM b196_src",
            ),
            // Another definition.
            (
                ANN,
                "CREATE OR REPLACE MATERIALIZED VIEW b196_mv AS SELECT id FROM b196_src",
            ),
        ] {
            let runtime = seed(PolicyEnforcementMode::PolicyOnly);
            ok(&runtime, replacement.0, replacement.1);
            for user in [ANN, VIC, ROOT] {
                let seen = run(&runtime, user, read).unwrap_or_default();
                assert!(!seen.contains("MARKACME"), "{}: {seen}", user.0);
            }
        }
        // Running the same script again keeps them.
        let runtime = seed(PolicyEnforcementMode::PolicyOnly);
        let again = "CREATE OR REPLACE MATERIALIZED VIEW b196_mv AS SELECT * FROM b196_src";
        ok(&runtime, ANN, again);
        ok(&runtime, ANN, "REFRESH MATERIALIZED VIEW b196_mv");
        ok(&runtime, ANN, again);
        assert!(ok(&runtime, BOB, read).contains("MARKACME"));
        // A dropped name is free, and starts empty.
        ok(&runtime, ANN, "DROP MATERIALIZED VIEW b196_mv");
        ok(
            &runtime,
            VIC,
            "CREATE MATERIALIZED VIEW b196_mv AS SELECT * FROM b196_src",
        );
        assert!(!ok(&runtime, VIC, read).contains("MARKACME"));
        ok(&runtime, VIC, "REFRESH MATERIALIZED VIEW b196_mv");
        assert!(ok(&runtime, VIC, read).contains("MARKVICTIM"));
        assert!(run(&runtime, ANN, read).is_err());
    }

    /// Views of earlier versions, and of servers that ran without
    /// authentication, have no recorded owner.
    #[test]
    fn b196_no_tenant_uses_a_view_without_a_recorded_owner() {
        use crate::runtime::continuous_materialized_view::{load_all, persist_descriptor};

        let runtime = seed(PolicyEnforcementMode::PolicyOnly);
        let store = runtime.db().store();
        for mut view in load_all(&store).expect("definitions") {
            view.owner = None;
            persist_descriptor(&store, &view).expect("forget the owner");
        }
        let replace = "CREATE OR REPLACE MATERIALIZED VIEW b196_mv AS SELECT * FROM b196_src";
        for user in [ANN, VIC, CHIEF] {
            for statement in [
                "SELECT * FROM b196_mv",
                "REFRESH MATERIALIZED VIEW b196_mv",
                "DROP MATERIALIZED VIEW b196_mv",
                replace,
            ] {
                let error = run(&runtime, user, statement).expect_err(statement);
                assert!(
                    error.contains("no recorded owner"),
                    "{}: {statement}: {error}",
                    user.0
                );
            }
        }
        assert!(run(&runtime, BOB, "SELECT * FROM b196_mv").is_err());
        // Callers without a tenant keep what their policies allow.
        for user in [PLAIN, ROOT] {
            assert!(ok(&runtime, user, "SELECT * FROM b196_mv").contains("MARKACME"));
        }
        ok(&runtime, ROOT, replace);
        assert!(!ok(&runtime, VIC, "SELECT * FROM b196_mv").contains("MARKACME"));
    }

    #[test]
    fn b196_a_view_cannot_take_over_a_collection_and_platform_views_stay_shared() {
        let runtime = seed(PolicyEnforcementMode::PolicyOnly);
        let error = run(
            &runtime,
            VIC,
            "CREATE MATERIALIZED VIEW b196_other AS SELECT * FROM b196_src",
        )
        .expect_err("existing collection");
        assert!(error.contains("already exists"), "{error}");
        ok(
            &runtime,
            ANN,
            "INSERT INTO b196_other (id, note) VALUES (1, 'MARKSHARED')",
        );
        for statement in [
            "CREATE MATERIALIZED VIEW b196_shared AS SELECT * FROM b196_other",
            "REFRESH MATERIALIZED VIEW b196_shared",
        ] {
            ok(&runtime, ROOT, statement);
        }
        for user in [ANN, VIC, PLAIN] {
            assert!(ok(&runtime, user, "SELECT * FROM b196_shared").contains("MARKSHARED"));
        }
    }
}

#[cfg(test)]
mod b189_tests {
    use crate::auth::policies::Policy;
    use crate::auth::store::{AuthStore, PrincipalRef};
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
    use crate::runtime::RedDBRuntime;
    use reddb_rql::ast::PolicyAction;
    use std::sync::Arc;

    const CANARY: &str = "MARKCONFIG";

    fn bundle(user: &str) -> SnapshotBundle {
        SnapshotBundle {
            anonymous: false,
            peer: crate::runtime::execution_context::RequestPeer::Unknown,
            snapshot: None,
            auth: Some((user.to_string(), Role::Write)),
            auth_principal: Some(UserId::platform(user)),
            tenant: None,
        }
    }

    fn run(runtime: &RedDBRuntime, user: &str, statement: &str) -> Result<String, String> {
        with_snapshot_bundle(&bundle(user), || runtime.execute_query(statement))
            .map(|result| format!("{:?}", result.result))
            .map_err(|error| error.to_string())
    }

    #[test]
    fn b189_a_denied_entry_is_not_readable_as_a_table() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for statement in [
            "CREATE CONFIG b189_cfg".to_string(),
            format!("PUT CONFIG b189_cfg secret = '{CANARY}'"),
            "PUT CONFIG b189_cfg open = 'MARKOPEN'".to_string(),
            "CREATE CONFIG b189_free".to_string(),
            "PUT CONFIG b189_free open = 'MARKFREE'".to_string(),
            "CREATE TABLE b189_t (id INTEGER, note TEXT)".to_string(),
            "INSERT INTO b189_t (id, note) VALUES (1, 'x')".to_string(),
        ] {
            runtime
                .execute_query(&statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        let deny = |action: &str, resource: &str| {
            format!(r#",{{"effect":"deny","actions":["{action}"],"resources":["{resource}"]}}"#)
        };
        for (user, extra) in [
            ("full", String::new()),
            ("one", deny("config:read", "config:b189_cfg.secret")),
            ("all", deny("config:read", "config:b189_cfg.*")),
            ("verbs", deny("config:*", "config:b189_cfg.*")),
        ] {
            auth.create_user(user, "pw", Role::Write).expect("user");
            let policy = format!(
                r#"{{"id":"p_{user}","version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"]}}{extra}]}}"#
            );
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
            auth.attach_policy(
                PrincipalRef::User(UserId::platform(user)),
                &format!("p_{user}"),
            )
            .expect("attach policy");
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(auth);

        // First, so that a cached result is there to serve.
        assert!(run(&runtime, "full", "SELECT * FROM b189_cfg")
            .expect("no denial")
            .contains(CANARY));
        for user in ["one", "all", "verbs"] {
            for statement in [
                "SELECT * FROM b189_cfg",
                "SELECT value FROM b189_cfg WHERE key = 'secret'",
                "SELECT COUNT(*) FROM b189_cfg WHERE value LIKE 'MARKC%'",
                "SELECT * FROM (SELECT * FROM b189_cfg) s",
                "SELECT (SELECT value FROM b189_cfg WHERE key = 'secret') AS v",
                "SELECT id FROM b189_t WHERE note NOT IN (SELECT value FROM b189_cfg)",
                "SELECT t.id FROM b189_t t JOIN b189_cfg c ON 1 = 1",
                "INSERT INTO b189_t (note) SELECT value FROM b189_cfg",
                "CREATE MATERIALIZED VIEW b189_mv AS SELECT * FROM b189_cfg",
            ] {
                let error = run(&runtime, user, statement).expect_err(statement);
                assert!(
                    error.contains("config:read"),
                    "{user}: {statement}: {error}"
                );
            }
            let seen = run(&runtime, user, "SELECT * FROM any").expect("any");
            assert!(!seen.contains(CANARY), "{user}: {seen}");
            with_snapshot_bundle(&bundle(user), || {
                runtime.check_collection_privilege(PolicyAction::Select, "b189_cfg")
            })
            .expect_err("collection gate");
            let seen = run(&runtime, user, "LIST CONFIG b189_cfg").expect("list");
            assert!(!seen.contains(CANARY), "{user}: {seen}");
            // Other collections are not affected.
            assert!(run(&runtime, user, "SELECT * FROM b189_free")
                .expect("other config")
                .contains("MARKFREE"));
            run(&runtime, user, "SELECT * FROM b189_t").expect("table");
        }
        // The keyed commands stay per entry.
        assert!(run(&runtime, "one", "GET CONFIG b189_cfg open")
            .expect("permitted entry")
            .contains("MARKOPEN"));
        assert!(run(&runtime, "one", "GET CONFIG b189_cfg secret").is_err());
    }
}

#[cfg(test)]
mod b204_tests {
    use crate::auth::policies::Policy;
    use crate::auth::store::{AuthStore, PrincipalRef};
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
    use crate::runtime::RedDBRuntime;
    use std::sync::Arc;

    type Caller = (&'static str, Option<&'static str>, Role);
    const ROOT: Caller = ("root", None, Role::Admin);
    const CHIEF: Caller = ("chief", Some("acme"), Role::Admin);
    const WRITER: Caller = ("writer", None, Role::Write);

    fn run(
        runtime: &RedDBRuntime,
        (user, tenant, role): Caller,
        statement: &str,
    ) -> Result<String, String> {
        let bundle = SnapshotBundle {
            anonymous: false,
            peer: crate::runtime::execution_context::RequestPeer::Unknown,
            snapshot: None,
            auth: Some((user.to_string(), role)),
            auth_principal: Some(UserId::from_parts(tenant, user)),
            tenant: tenant.map(str::to_string),
        };
        with_snapshot_bundle(&bundle, || runtime.execute_query(statement))
            .map(|result| format!("{:?}", result.result))
            .map_err(|error| error.to_string())
    }

    #[test]
    fn b204_a_foreign_table_stays_inside_the_directory_of_its_server() {
        let root = tempfile::tempdir().expect("directory");
        let base = root.path().join("allowed");
        std::fs::create_dir(&base).expect("base");
        std::fs::write(base.join("inside.csv"), "id,note\n1,MARKINSIDE\n").expect("csv");
        std::fs::write(root.path().join("outside.csv"), "id,note\n2,MARKOUTSIDE\n").expect("csv");
        let slashes = |path: &std::path::Path| path.display().to_string().replace('\\', "/");

        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.put_policy(
            Policy::from_json_str(
                r#"{"id":"all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
            )
            .expect("policy"),
        )
        .expect("install policy");
        for (user, tenant, role) in [ROOT, CHIEF, WRITER] {
            auth.create_user_in_tenant(tenant, user, "pw", role)
                .expect("user");
            auth.attach_policy(PrincipalRef::User(UserId::from_parts(tenant, user)), "all")
                .expect("attach policy");
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(auth);

        let server = |name: &str, options: &str| {
            format!("CREATE SERVER {name} FOREIGN DATA WRAPPER csv OPTIONS ({options})")
        };
        let files = server("b204_files", &format!("base_path '{}'", slashes(&base)));
        for caller in [CHIEF, WRITER] {
            let error = run(&runtime, caller, &files).expect_err("server");
            assert!(error.contains("administrator"), "{error}");
        }
        run(&runtime, ROOT, &server("b204_open", "header 'true'")).expect_err("no base_path");
        run(&runtime, ROOT, &files).expect("server");
        for caller in [CHIEF, WRITER] {
            run(&runtime, caller, "DROP SERVER b204_files").expect_err("drop server");
        }

        let table = |name: &str, path: &str| {
            format!(
                "CREATE FOREIGN TABLE {name} (id INT, note TEXT) SERVER b204_files OPTIONS (path '{path}', header 'true')"
            )
        };
        run(&runtime, WRITER, &table("b204_inside", "inside.csv")).expect("inside");
        assert!(run(&runtime, WRITER, "SELECT * FROM b204_inside")
            .expect("read")
            .contains("MARKINSIDE"));
        for caller in [WRITER, ROOT] {
            for path in [
                slashes(&root.path().join("outside.csv")),
                "../outside.csv".to_string(),
            ] {
                run(&runtime, caller, &table("b204_outside", &path)).expect_err(&path);
                let read = run(&runtime, caller, "SELECT * FROM b204_outside");
                assert!(!format!("{read:?}").contains("MARKOUTSIDE"), "{read:?}");
            }
        }
        run(&runtime, ROOT, "DROP SERVER b204_files").expect("drop server");
    }
}
