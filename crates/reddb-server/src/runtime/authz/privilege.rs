//! Query privilege gate extracted from `impl_core` (issue #1622, PRD
//! #1619): [`RedDBRuntime::check_query_privilege`] and the per-domain
//! privilege gates it dispatches to. Behaviour-preserving move; the free
//! IAM/policy-column helpers these consume live in [`super::policy_columns`].
use super::super::execution_context::{
    current_auth_identity, current_auth_principal, current_tenant,
};
use super::super::*;
use super::policy_columns::*;

/// Collect every table a statement reads *below* its top level: FROM
/// subqueries and derived tables, join children, `IN (SELECT …)` and scalar
/// subqueries in projections and predicates, the structured half of a
/// hybrid search, and vector sources. The top-level table is the caller's
/// business; synthetic subquery wrappers (`__subq_N`) and the source-free
/// scalar table (`any`) name no real table and are skipped.
fn collect_nested_read_tables(expr: &reddb_rql::ast::QueryExpr, out: &mut Vec<String>) {
    use reddb_rql::ast::{QueryExpr, TableSource, VectorSource};

    fn push_table(name: &str, out: &mut Vec<String>) {
        if name.is_empty() || name == "any" || name.starts_with("__subq_") {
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
            QueryExpr::Table(t) if t.source.is_none() => push_table(&t.table, out),
            QueryExpr::Insert(i) => push_table(&i.table, out),
            QueryExpr::Update(u) => push_table(&u.table, out),
            QueryExpr::Delete(d) => push_table(&d.table, out),
            _ => {}
        }
        collect_nested_read_tables(expr, out);
    }

    match expr {
        QueryExpr::Table(t) => {
            match &t.source {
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
                Some(TableSource::Function { .. } | TableSource::Values { .. }) | None => {}
            }
            for item in &t.select_items {
                if let reddb_rql::ast::SelectItem::Expr { expr, .. } = item {
                    collect_expr_subqueries(expr, out);
                }
            }
            if let Some(e) = &t.where_expr {
                collect_expr_subqueries(e, out);
            }
            if let Some(e) = &t.having_expr {
                collect_expr_subqueries(e, out);
            }
            for e in &t.group_by_exprs {
                collect_expr_subqueries(e, out);
            }
        }
        QueryExpr::Join(j) => {
            walk_nested(&j.left, out);
            walk_nested(&j.right, out);
        }
        QueryExpr::Hybrid(h) => {
            walk_nested(&h.structured, out);
            if let VectorSource::Subquery(inner) = &h.vector.query_vector {
                walk_nested(inner, out);
            }
        }
        QueryExpr::Vector(v) => {
            if let VectorSource::Subquery(inner) = &v.query_vector {
                walk_nested(inner, out);
            }
        }
        QueryExpr::Insert(i) => {
            if let Some(source) = &i.source {
                walk_nested(source, out);
            }
        }
        QueryExpr::Update(u) => {
            if let Some(source) = &u.source {
                push_table(&source.table, out);
            }
            if let Some(e) = &u.where_expr {
                collect_expr_subqueries(e, out);
            }
        }
        QueryExpr::Delete(d) => {
            if let Some(source) = &d.source {
                push_table(&source.table, out);
            }
            if let Some(e) = &d.where_expr {
                collect_expr_subqueries(e, out);
            }
        }
        QueryExpr::Explain(e) => collect_nested_read_tables(&e.inner, out),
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
                    && t.table != "any"
                    && !t.table.starts_with("__subq_")
                    && !out.iter().any(|seen| seen == &t.table)
                {
                    out.push(t.table.clone());
                }
            }
            collect_nested_read_tables(inner, out);
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            collect_expr_subqueries(lhs, out);
            collect_expr_subqueries(rhs, out);
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
            collect_expr_subqueries(operand, out);
        }
        Expr::Cast { inner, .. } => collect_expr_subqueries(inner, out),
        Expr::FunctionCall { args, .. } | Expr::WindowFunctionCall { args, .. } => {
            for arg in args {
                collect_expr_subqueries(arg, out);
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

fn scoped_resource(
    kind: &str,
    name: &str,
    tenant: Option<&str>,
) -> crate::auth::policies::ResourceRef {
    let resource = crate::auth::policies::ResourceRef::new(kind, name);
    match tenant {
        Some(t) => resource.with_tenant(t),
        None => resource,
    }
}

fn check_iam_op(
    auth_store: &crate::auth::store::AuthStore,
    principal: &crate::auth::UserId,
    role: crate::auth::Role,
    tenant: Option<&str>,
    action: &str,
    kind: &str,
    name: &str,
) -> Result<(), String> {
    if !auth_store.iam_authorization_enabled() {
        return Ok(());
    }
    let resource = scoped_resource(kind, name, tenant);
    let ctx = runtime_iam_context(role, tenant);
    if auth_store.check_policy_authz_with_role(principal, action, &resource, &ctx, role) {
        Ok(())
    } else {
        Err(format!(
            "principal=`{principal}` action=`{action}` resource=`{kind}:{name}` denied by IAM policy"
        ))
    }
}

fn check_iam_permission_denied(
    auth_store: &crate::auth::store::AuthStore,
    principal: &crate::auth::UserId,
    role: crate::auth::Role,
    tenant: Option<&str>,
    action: &str,
    kind: &str,
    name: &str,
) -> RedDBResult<()> {
    let resource = scoped_resource(kind, name, tenant);
    let ctx = runtime_iam_context(role, tenant);
    if auth_store.check_policy_authz_with_role(principal, action, &resource, &ctx, role) {
        Ok(())
    } else {
        Err(query_error!("permission denied: principal=`{principal}` action=`{action}` resource=`{kind}:{name}` denied by IAM policy"))
    }
}

fn check_column_policy_outcome(
    auth_store: &crate::auth::store::AuthStore,
    principal_id: &crate::auth::UserId,
    iam_ctx: &crate::auth::policies::EvalContext,
    username: &str,
    action: &str,
    request: &crate::auth::ColumnAccessRequest,
) -> Result<(), String> {
    let outcome = auth_store.check_column_projection_authz(principal_id, request, iam_ctx);
    if let Some(denied) = outcome.first_denied_column() {
        return Err(format!(
            "principal=`{username}` action=`{action}` resource=`{}:{}` denied by IAM column policy",
            denied.resource.kind, denied.resource.name
        ));
    }
    if !outcome.allowed() {
        return Err(format!(
            "principal=`{username}` action=`{action}` resource=`{}:{}` denied by IAM policy",
            outcome.table_resource.kind, outcome.table_resource.name
        ));
    }
    Ok(())
}

impl RedDBRuntime {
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
        reject_query_if!(
            crate::runtime::execution_context::VisitorInsert::active()
                && (action != reddb_rql::ast::PolicyAction::Insert
                    || !crate::runtime::execution_context::VisitorInsert::permits(collection)),
            "visitor operation denied by IAM policy"
        );
        let Some((username, role)) = current_auth_identity() else {
            // An anonymous request on a server with auth enabled never
            // reaches red.config through the generic surfaces.
            reject_query_if!(crate::runtime::execution_context::anonymous_request_active()
                && crate::runtime::impl_kv::is_red_config_name(collection), "permission denied: an anonymous caller cannot access system collection `red.config`; authenticate first");
            return Ok(());
        };
        // red.config is a system collection: generic entity, row, scan and
        // SQL access would bypass the config gate (admin-only namespaces,
        // login-protection bounds, redaction). Admins may read it; nobody
        // writes it here (SET CONFIG and the config API are the way in).
        if crate::runtime::impl_kv::is_red_config_name(collection) {
            return match action {
                reddb_rql::ast::PolicyAction::Select if role.can_admin() => Ok(()),
                reddb_rql::ast::PolicyAction::Select => Err(query_error!("permission denied: principal=`{username}` cannot read system collection `red.config`; use SHOW CONFIG or the /config API")),
                _ => Err(query_error!("permission denied: principal=`{username}` cannot write system collection `red.config`; use SET CONFIG or the /config API")),
            };
        }
        let (action_name, allowed_by_role) = match action {
            reddb_rql::ast::PolicyAction::Select => ("select", role.can_read()),
            reddb_rql::ast::PolicyAction::Insert => ("insert", role.can_write()),
            reddb_rql::ast::PolicyAction::Update => ("update", role.can_write()),
            reddb_rql::ast::PolicyAction::Delete => ("delete", role.can_write()),
        };
        reject_query_if!(
            !allowed_by_role,
            "principal=`{username}` role=`{role:?}` cannot {action_name} collection `{collection}`"
        );

        self.check_collection_iam_privilege(action_name, collection, &username, role)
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
        let principal = crate::auth::UserId::from_parts(tenant.as_deref(), username);
        let mut resource = crate::auth::policies::ResourceRef::new("collection", collection);
        if let Some(tenant) = tenant.as_deref() {
            resource = resource.with_tenant(tenant);
        }
        let context = runtime_iam_context(role, tenant.as_deref());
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
                matches!(
                    contract.declared_model,
                    crate::catalog::CollectionModel::Table | crate::catalog::CollectionModel::Mixed
                )
            });
        if is_table {
            let mut table = crate::auth::policies::ResourceRef::new("table", collection);
            if let Some(tenant) = tenant.as_deref() {
                table = table.with_tenant(tenant);
            }
            decisions.push(crate::auth::policies::evaluate(
                &policy_refs,
                action_name,
                &table,
                &context,
            ));
        }
        reject_query_if!(decisions
            .iter()
            .any(|decision| matches!(decision, crate::auth::policies::Decision::Deny { .. })), "principal=`{principal}` action=`{action_name}` resource=`collection:{collection}` denied by IAM policy");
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
            Err(query_error!("principal=`{principal}` action=`{action_name}` resource=`collection:{collection}` denied by IAM policy"))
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
        reject_query_if!(
            tables.iter().any(|table| {
                self.inner
                    .db
                    .snapshot()
                    .collection_contract(table)
                    .is_some_and(|contract| {
                        contract.declared_model == crate::catalog::CollectionModel::Vault
                    })
            }),
            "access vault entries through $secrets or VAULT commands"
        );
        Ok(())
    }

    /// Project a `QueryExpr` to the (action, resource) pair the
    /// privilege engine cares about. Returns `Ok(())` for statements
    /// that don't touch user data (transaction control, SHOW, SET, etc.).
    pub(crate) fn check_query_privilege(
        &self,
        expr: &reddb_rql::ast::QueryExpr,
    ) -> Result<(), String> {
        use crate::auth::privileges::{Action, AuthzContext, Resource};
        use crate::auth::UserId;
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
        // red.config system collection to anyone but an admin.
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
        if auth_store.is_some()
            && !config_surface
            && !crate::runtime::execution_context::current_caller_is_privileged()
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
        // Resolve principal + role from the thread-local identity.
        // Anonymous (no identity) is allowed to read the bootstrap path
        // only when auth_store says so; we treat missing identity as
        // platform-admin-equivalent here so embedded test harnesses
        // continue to work without setting an identity.
        let (Some(auth_store), Some((username, role))) = (auth_store, identity) else {
            return Ok(());
        };
        let tenant = current_tenant();

        let ctx = AuthzContext {
            principal: &username,
            effective_role: role,
            tenant: tenant.as_deref(),
        };
        let principal_id = UserId::from_parts(tenant.as_deref(), &username);
        let ddl = |action, kind, name: &str, min_role| {
            self.check_ddl_object_privilege(
                &auth_store,
                &principal_id,
                role,
                tenant.as_deref(),
                &username,
                action,
                kind,
                name,
                min_role,
            )
        };
        let policy_gate = |action, id: &str| {
            self.check_policy_management_privilege(
                &auth_store,
                &principal_id,
                role,
                tenant.as_deref(),
                action,
                "policy",
                id,
            )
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
                        return ddl(
                            if *replace { "alter" } else { "create" },
                            "function",
                            &definition.name,
                            crate::auth::Role::Write,
                        )
                    }
                    FunctionCommand::Drop { name, .. } => {
                        return ddl("drop", "function", name, crate::auth::Role::Write)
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
                    QueueCommand::Push { queue, .. } => (queue.as_str(), "queue:enqueue"),
                    QueueCommand::Pop { queue, .. }
                    | QueueCommand::GroupRead { queue, .. }
                    | QueueCommand::Claim { queue, .. } => (queue.as_str(), "queue:read"),
                    QueueCommand::Peek { queue, .. }
                    | QueueCommand::Len { queue }
                    | QueueCommand::Pending { queue, .. } => (queue.as_str(), "queue:peek"),
                    QueueCommand::Ack { queue, .. }
                    | QueueCommand::AckBatch { queue, .. }
                    | QueueCommand::Extend { queue, .. } => (queue.as_str(), "queue:ack"),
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
                return self.check_queue_op_privilege(
                    &auth_store,
                    &principal_id,
                    role,
                    tenant.as_deref(),
                    action_verb,
                    queue,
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
            QueryExpr::Insert(i) => (Action::Insert, Resource::table_from_name(&i.table)),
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
            QueryExpr::CreateIamPolicy { id, .. } => return policy_gate("policy:put", id),
            QueryExpr::DropIamPolicy { id } => return policy_gate("policy:drop", id),
            QueryExpr::AttachPolicy { policy_id, .. } => {
                return policy_gate("policy:attach", policy_id)
            }
            QueryExpr::DetachPolicy { policy_id, .. } => {
                return policy_gate("policy:detach", policy_id)
            }
            // A principal may always inspect its own effective set; anything
            // wider (every policy, or another principal's set — including one
            // in another tenant, since the target tenant comes from the
            // statement text) is policy management.
            QueryExpr::ShowPolicies { filter } => {
                let self_only = matches!(
                    filter,
                    Some(reddb_rql::ast::PolicyPrincipalRef::User(u))
                        if u.username == username
                            && u.tenant.as_deref().or(tenant.as_deref()) == tenant.as_deref()
                );
                if role == crate::auth::Role::Admin || self_only {
                    return Ok(());
                }
                return policy_gate("policy:simulate", "*");
            }
            QueryExpr::ShowEffectivePermissions { user, .. } => {
                let self_only = user.username == username
                    && user.tenant.as_deref().or(tenant.as_deref()) == tenant.as_deref();
                if role == crate::auth::Role::Admin || self_only {
                    return Ok(());
                }
                return policy_gate("policy:simulate", "*");
            }
            QueryExpr::SimulatePolicy { .. } | QueryExpr::LintPolicy { .. } => {
                return policy_gate("policy:simulate", "*");
            }
            QueryExpr::MigratePolicyMode { dry_run, .. } => {
                let action = if *dry_run {
                    "policy:simulate"
                } else {
                    "policy:put"
                };
                return policy_gate(action, "*");
            }
            // DROP, TRUNCATE and remaining DDL (#753) — hybrid policy-aware gate.
            QueryExpr::DropTable(q) => {
                return ddl("drop", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::DropGraph(q) => {
                return ddl("drop", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::DropVector(q) => {
                return ddl("drop", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::DropDocument(q) => {
                return ddl("drop", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::DropKv(q) => {
                return ddl("drop", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::DropCollection(q) => {
                return ddl("drop", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::Truncate(q) => {
                return ddl("truncate", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::CreateTable(q) => {
                return ddl("create", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::CreateCollection(q) => {
                return ddl("create", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::CreateVector(q) => {
                return ddl("create", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::AlterTable(q) => {
                return ddl("alter", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::CreateIndex(q) => {
                return ddl("create", "collection", &q.table, crate::auth::Role::Write)
            }
            QueryExpr::DropIndex(q) => {
                return ddl("drop", "collection", &q.table, crate::auth::Role::Write)
            }
            QueryExpr::CreateSchema(q) => {
                return ddl("schema:admin", "schema", &q.name, crate::auth::Role::Admin)
            }
            QueryExpr::DropSchema(q) => {
                return ddl("schema:admin", "schema", &q.name, crate::auth::Role::Admin)
            }
            QueryExpr::CreateSequence(q) => {
                return ddl("create", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::DropSequence(q) => {
                return ddl("drop", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::CreateView(q) => {
                return ddl("create", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::DropView(q) => {
                return ddl("drop", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::RefreshMaterializedView(q) => {
                return ddl("alter", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::CreatePolicy(q) => {
                return ddl("create", "collection", &q.table, crate::auth::Role::Write)
            }
            QueryExpr::DropPolicy(q) => {
                return ddl("drop", "collection", &q.table, crate::auth::Role::Write)
            }
            QueryExpr::CreateServer(q) => {
                return ddl("schema:admin", "schema", &q.name, crate::auth::Role::Admin)
            }
            QueryExpr::DropServer(q) => {
                return ddl("schema:admin", "schema", &q.name, crate::auth::Role::Admin)
            }
            QueryExpr::CreateForeignTable(q) => {
                return ddl("schema:write", "schema", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::DropForeignTable(q) => {
                return ddl("schema:write", "schema", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::CreateTimeSeries(q) => {
                return ddl("create", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::CreateMetric(q) => {
                return ddl("create", "collection", &q.path, crate::auth::Role::Write)
            }
            QueryExpr::AlterMetric(q) => {
                return ddl("alter", "collection", &q.path, crate::auth::Role::Write)
            }
            QueryExpr::CreateSlo(q) => {
                return ddl("create", "collection", &q.path, crate::auth::Role::Write)
            }
            QueryExpr::DropTimeSeries(q) => {
                return ddl("drop", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::CreateQueue(q) => {
                return ddl("create", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::AlterQueue(q) => {
                return ddl("alter", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::DropQueue(q) => {
                return ddl("drop", "collection", &q.name, crate::auth::Role::Write)
            }
            QueryExpr::CreateTree(q) => {
                return ddl(
                    "create",
                    "collection",
                    &q.collection,
                    crate::auth::Role::Write,
                )
            }
            QueryExpr::DropTree(q) => {
                return ddl(
                    "drop",
                    "collection",
                    &q.collection,
                    crate::auth::Role::Write,
                )
            }
            QueryExpr::CreateMigration(q) => {
                return ddl("schema:write", "schema", &q.name, crate::auth::Role::Write)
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
            // EXPLAIN MIGRATION is read-only — any authenticated principal.
            QueryExpr::ExplainMigration(_) => return Ok(()),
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
                return if matches!(cmd, TreeCommand::Validate { .. }) {
                    Ok(())
                } else {
                    require_role_tier(&username, role, crate::auth::Role::Write, "tree command")
                };
            }
            QueryExpr::ProbabilisticCommand(cmd) => {
                let read_only = matches!(
                    cmd,
                    ProbabilisticCommand::HllCount { .. }
                        | ProbabilisticCommand::HllInfo { .. }
                        | ProbabilisticCommand::SketchCount { .. }
                        | ProbabilisticCommand::SketchInfo { .. }
                        | ProbabilisticCommand::FilterCheck { .. }
                        | ProbabilisticCommand::FilterCount { .. }
                        | ProbabilisticCommand::FilterInfo { .. }
                );
                return if read_only {
                    Ok(())
                } else {
                    require_role_tier(
                        &username,
                        role,
                        crate::auth::Role::Write,
                        "probabilistic structure command",
                    )
                };
            }
            QueryExpr::KvCommand(cmd) => {
                let mutation = matches!(
                    cmd,
                    KvCommand::Put { .. }
                        | KvCommand::InvalidateTags { .. }
                        | KvCommand::Rotate { .. }
                );
                return if mutation {
                    require_role_tier(&username, role, crate::auth::Role::Write, "KV command")
                } else {
                    Ok(())
                };
            }
            QueryExpr::ConfigCommand(cmd) => {
                let mutation = matches!(
                    cmd,
                    ConfigCommand::Put { .. } | ConfigCommand::Rotate { .. }
                );
                return if mutation {
                    require_role_tier(&username, role, crate::auth::Role::Write, "config command")
                } else {
                    Ok(())
                };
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
                let iam_ctx = runtime_iam_context(role, tenant.as_deref());
                if !auth_store.check_policy_authz_with_role(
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
            let iam_ctx = runtime_iam_context(role, tenant.as_deref());
            if !auth_store.check_policy_authz_with_role(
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

            if let QueryExpr::Table(table) = expr {
                self.check_table_column_projection_privilege(
                    &auth_store,
                    &principal_id,
                    &iam_ctx,
                    table,
                )?;
            }

            if let QueryExpr::Update(update) = expr {
                let columns = update_set_target_columns(update);
                if !columns.is_empty() {
                    let request = column_access_request_for_table_update(&update.table, columns);
                    check_column_policy_outcome(
                        &auth_store,
                        &principal_id,
                        &iam_ctx,
                        &username,
                        iam_action,
                        &request,
                    )?;
                }

                if let Some(columns) = update_returning_columns_for_policy(self, update) {
                    let request = column_access_request_for_table_select(&update.table, columns);
                    check_column_policy_outcome(
                        &auth_store,
                        &principal_id,
                        &iam_ctx,
                        &username,
                        "select",
                        &request,
                    )?;
                }
            }

            Ok(())
        } else {
            auth_store
                .check_grant(&ctx, action, &resource)
                .map_err(|e| e.to_string())
        }
    }

    pub(crate) fn check_table_column_projection_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        ctx: &crate::auth::policies::EvalContext,
        table: &reddb_rql::ast::TableQuery,
    ) -> Result<(), String> {
        use crate::auth::{ColumnAccessRequest, ColumnDecisionEffect};

        let columns = requested_table_columns_for_policy(table);
        if columns.is_empty() {
            return Ok(());
        }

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
        let iam_ctx = runtime_iam_context(role, tenant);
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
        let ctx = runtime_iam_context(role, tenant);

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

        let resource = scoped_resource(resource_kind, resource_name, tenant);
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
        let principal = crate::auth::UserId::from_parts(tenant.as_deref(), &username);
        let ctx = runtime_iam_context(role, tenant.as_deref());
        let gate = crate::auth::managed_config::ManagedConfigGate::new(
            self.inner.config_registry.as_ref(),
        );
        match gate.check_red_config_write(&auth_store, &principal, &ctx, key) {
            crate::auth::managed_config::ManagedConfigDecision::PassThrough { .. }
            | crate::auth::managed_config::ManagedConfigDecision::Allow { .. } => Ok(()),
            crate::auth::managed_config::ManagedConfigDecision::Deny { reason, .. } => {
                Err(query_error!(
                    "permission denied: managed config mutation blocked for `{key}`: {reason}"
                ))
            }
        }
    }

    pub(crate) fn check_secret_write_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        key: &str,
    ) -> RedDBResult<()> {
        let Some((username, role)) = current_auth_identity() else {
            return Ok(());
        };
        let tenant = current_tenant();
        let principal = crate::auth::UserId::from_parts(tenant.as_deref(), &username);
        check_iam_permission_denied(
            auth_store,
            &principal,
            role,
            tenant.as_deref(),
            "secret:write",
            "secret",
            key,
        )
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
        reject_query_if!(
            key == super::super::function_catalog::REGISTRY_KEY,
            "function catalog is managed through CREATE/ALTER/DROP FUNCTION"
        );
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let Some((username, role)) = current_auth_identity() else {
            // Embedded calls carry no identity and stay trusted; an
            // anonymous request on a server with auth enabled writes no
            // config at all (an authenticated reader cannot either).
            reject_query_if!(crate::runtime::execution_context::anonymous_request_active(), "permission denied: an anonymous caller cannot write config key `{key}`; authenticate first");
            return Ok(());
        };
        let tenant = current_tenant();
        if auth_store.iam_authorization_enabled() {
            let principal = crate::auth::UserId::from_parts(tenant.as_deref(), &username);
            return check_iam_permission_denied(
                &auth_store,
                &principal,
                role,
                tenant.as_deref(),
                "config:write",
                "config",
                iam_resource,
            );
        }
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
            "replication.",
        ]
        .iter()
        .any(|prefix| {
            // The namespace key itself (`backup`, `secret`, …) too.
            lowered.starts_with(prefix) || lowered == prefix.trim_end_matches('.')
        });
        let allowed = if admin_only {
            role.can_admin()
        } else {
            role.can_write()
        };
        if allowed {
            Ok(())
        } else {
            Err(query_error!(
                "permission denied: principal=`{}` role=`{:?}` cannot SET CONFIG `{}`",
                username,
                role,
                key
            ))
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
        let principal = crate::auth::UserId::from_parts(tenant.as_deref(), &username);
        check_iam_permission_denied(
            &auth_store,
            &principal,
            role,
            tenant.as_deref(),
            "config:read",
            "config",
            "*",
        )
    }

    /// Gate for the VCS commands that are dispatched before the statement
    /// frame is built (`CHECKPOINT`, `CHECKOUT`, `RESET`, `MERGE`, …).
    /// `RESET` rewinds the whole store and is admin-only; every other VCS
    /// command mutates history and needs at least the write role.
    pub(crate) fn check_vcs_command_privilege(
        &self,
        command: &super::super::vcs_command::RuntimeVcsCommand,
    ) -> RedDBResult<()> {
        use super::super::vcs_command::RuntimeVcsCommand;
        if self.inner.auth_store.read().is_none() {
            return Ok(());
        }
        let Some((username, role)) = current_auth_identity() else {
            return Ok(());
        };
        let (verb, allowed) = match command {
            RuntimeVcsCommand::Reset { .. } => ("RESET", role.can_admin()),
            RuntimeVcsCommand::Checkpoint { .. } => ("CHECKPOINT", role.can_write()),
            RuntimeVcsCommand::Checkout { .. } => ("CHECKOUT", role.can_write()),
            RuntimeVcsCommand::Merge { .. } => ("MERGE", role.can_write()),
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

    /// Gate for `COPY <table> FROM '<path>'`: the statement reads a file
    /// from the *server's* filesystem, so — like PostgreSQL's
    /// `pg_read_server_files` — it is admin-only whenever an identity is
    /// installed.
    pub(crate) fn check_copy_from_privilege(&self, table: &str) -> RedDBResult<()> {
        if self.inner.auth_store.read().is_none() {
            return Ok(());
        }
        let Some((username, role)) = current_auth_identity() else {
            return Ok(());
        };
        if role.can_admin() {
            Ok(())
        } else {
            Err(query_error!("permission denied: principal=`{}` role=`{:?}` cannot COPY `{}` FROM a server file (admin only)",
                username, role, table))
        }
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
        reject_query_if!(
            principal.tenant.is_some(),
            "permission denied: principal=`{principal}` cannot override credential user or role"
        );
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let target = match &scope.user {
            FieldOverride::Set(user) => user.as_str(),
            _ => principal.username.as_str(),
        };
        check_iam_permission_denied(
            &auth_store,
            &principal,
            role,
            principal.tenant.as_deref(),
            "identity:assume",
            "user",
            target,
        )
    }

    pub(crate) fn check_scope_tenant_privilege(&self, target: Option<&str>) -> RedDBResult<()> {
        if self.inner.auth_store.read().is_none() {
            return Ok(());
        }
        let Some((_, role)) = current_auth_identity() else {
            return Ok(());
        };
        let Some(principal) = current_auth_principal() else {
            return Ok(());
        };
        if let Some(own_tenant) = principal.tenant.as_deref() {
            if target == Some(own_tenant) {
                return Ok(());
            }
            return Err(query_error!("permission denied: principal=`{principal}` role=`{role:?}` is scoped to tenant `{own_tenant}` and cannot switch tenant"));
        }
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        check_iam_permission_denied(
            &auth_store,
            &principal,
            role,
            None,
            "tenant:assume",
            "tenant",
            target.unwrap_or("platform"),
        )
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
        let principal = crate::auth::UserId::from_parts(tenant.as_deref(), &username);
        check_iam_permission_denied(
            auth_store,
            &principal,
            role,
            tenant.as_deref(),
            "kv:write",
            "kv",
            key,
        )
    }

    /// IAM privilege check for a granular queue operation (issue #755 / PRD #735).
    pub(crate) fn check_queue_op_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        action: &str,
        queue: &str,
    ) -> Result<(), String> {
        check_iam_op(auth_store, principal, role, tenant, action, "queue", queue)
    }

    /// IAM privilege check for a graph operation (issue #757 / PRD #735).
    pub(crate) fn check_graph_op_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        action: &str,
    ) -> Result<(), String> {
        check_iam_op(auth_store, principal, role, tenant, action, "graph", "*")
    }

    /// IAM privilege check for a granular vector operation (issue #756 / PRD #735).
    pub(crate) fn check_vector_op_privilege(
        &self,
        auth_store: &Arc<crate::auth::store::AuthStore>,
        principal: &crate::auth::UserId,
        role: crate::auth::Role,
        tenant: Option<&str>,
        action: &str,
        collection: &str,
    ) -> Result<(), String> {
        check_iam_op(
            auth_store, principal, role, tenant, action, "vector", collection,
        )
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

        let resource = scoped_resource(resource_kind, resource_name, tenant);
        let ctx = runtime_iam_context(role, tenant);
        let allowed =
            auth_store.check_policy_authz_with_role(principal, action, &resource, &ctx, role);
        self.inner.audit_log.record(
            action,
            username,
            resource_name,
            if allowed { "ok" } else { "denied" },
            crate::json::Value::Null,
        );
        if allowed {
            Ok(())
        } else {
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
