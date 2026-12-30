use super::super::execution_context::{
    anonymous_request_active, caller_account, current_auth_identity, current_auth_principal,
    current_tenant, StatementCaller,
};
use super::super::spatial_read::spatial_target;
use super::super::*;
use super::policy_columns::*;
use crate::auth::managed_config::{ManagedConfigDecision, ManagedConfigGate};
use crate::auth::policies::{
    evaluate, ActionPattern, Decision, Effect, EvalContext, Policy, ResourceRef,
};
use crate::auth::privileges::{Action, AuthzContext, Resource};
use crate::auth::store::AuthStore;
use crate::auth::{Role, UserId};
use crate::catalog::CollectionModel;
use crate::runtime::execution_context::{SqlInsertScope, VisitorInsert};
use crate::runtime::impl_ddl::is_system_schema_name;
use crate::runtime::impl_kv::is_red_config_name;
use crate::runtime::within_clause::ScopeOverride;
use reddb_rql::ast::{ConfigCommand, KvCommand, PolicyAction, PolicyPrincipalRef, PolicyUserRef};

#[derive(Clone, Copy, PartialEq, Eq)]
enum CollectionVerdict {
    Allowed,
    Unstated,
    Denied,
}

fn scoped_res(
    kind: impl Into<String>,
    name: impl Into<String>,
    tenant: Option<&str>,
) -> ResourceRef {
    let r = ResourceRef::new(kind, name);
    match tenant {
        Some(t) => r.with_tenant(t),
        None => r,
    }
}

fn is_allow(d: &Decision) -> bool {
    matches!(d, Decision::Allow { .. } | Decision::AdminBypass)
}

fn is_deny(d: &Decision) -> bool {
    matches!(d, Decision::Deny { .. })
}

fn iam_denied(who: impl std::fmt::Display, action: &str, kind: &str, name: &str) -> String {
    format!("principal=`{who}` action=`{action}` resource=`{kind}:{name}` denied by IAM policy")
}

fn perm_denied(err: String) -> RedDBError {
    crate::err!(Query, "permission denied: {err}")
}

fn check_iam_res(
    auth: &AuthStore,
    principal: &UserId,
    role: Role,
    tenant: Option<&str>,
    action: &str,
    kind: &str,
    name: &str,
) -> Result<(), String> {
    let res = scoped_res(kind, name, tenant);
    let ctx = runtime_iam_context(role, principal, tenant);
    if auth.check_policy_authz_with_role(principal, action, &res, &ctx, role) {
        Ok(())
    } else {
        Err(iam_denied(principal, action, &res.kind, &res.name))
    }
}

fn config_entry_resource(collection: &str, key: &str) -> ResourceRef {
    ResourceRef::new("config", format!("{collection}.{key}"))
}

fn collection_verdict(
    auth_store: &AuthStore,
    principal: &UserId,
    role: Role,
    tenant: Option<&str>,
    action: &str,
    collection: &str,
    also: Option<(&str, ResourceRef)>,
) -> CollectionVerdict {
    let ctx = runtime_iam_context(role, principal, tenant);
    let policies = auth_store.effective_policies(principal);
    let refs: Vec<&Policy> = policies.iter().map(AsRef::as_ref).collect();
    let table = legacy_resource_to_iam(&Resource::table_from_name(collection), tenant);
    let col = scoped_res("collection", collection, tenant);
    let mut decisions = vec![
        evaluate(&refs, action, &table, &ctx),
        evaluate(&refs, action, &col, &ctx),
    ];
    if let Some((act, res)) = also {
        let res = match tenant {
            Some(t) => res.with_tenant(t),
            None => res,
        };
        decisions.push(evaluate(&refs, act, &res, &ctx));
    }
    if decisions.iter().any(is_deny) {
        CollectionVerdict::Denied
    } else if decisions.iter().any(is_allow)
        || auth_store.check_policy_authz_with_role(principal, action, &table, &ctx, role)
    {
        CollectionVerdict::Allowed
    } else {
        CollectionVerdict::Unstated
    }
}

pub(crate) fn denied_under_other_name(
    auth_store: &AuthStore,
    principal: &UserId,
    role: Role,
    action: &str,
    resource: &ResourceRef,
) -> bool {
    let other_kind = match resource.kind.as_str() {
        "table" => "collection",
        "collection" => "table",
        _ => return false,
    };
    let mut other = resource.clone();
    other.kind = other_kind.to_string();
    let policies = auth_store.effective_policies(principal);
    let refs: Vec<&Policy> = policies.iter().map(AsRef::as_ref).collect();
    let ctx = runtime_iam_context(role, principal, resource.tenant.as_deref());
    is_deny(&evaluate(&refs, action, &other, &ctx))
}

pub(crate) const ASK_ADMINISTRATOR: &str =
    "; an administrator without a tenant can change it, or allow you to";

pub(in crate::runtime) fn keyed_read_permitted(
    auth_store: &AuthStore,
    (account, role, tenant): &StatementCaller,
    collection: &str,
    key: &str,
    is_config: bool,
) -> bool {
    if VisitorInsert::active() {
        return false;
    }
    if auth_store.iam_authorization_enabled() {
        let also = is_config.then(|| ("config:read", config_entry_resource(collection, key)));
        collection_verdict(
            auth_store,
            account,
            *role,
            tenant.as_deref(),
            "select",
            collection,
            also,
        ) == CollectionVerdict::Allowed
    } else {
        auth_store.role_opens_table(&AuthzContext::of(account, *role), collection)
    }
}

pub(in crate::runtime) fn collect_nested_read_tables(expr: &QueryExpr, out: &mut Vec<String>) {
    collect_nested_reads(expr, out);
    out.retain(|table| table != "any");
}

pub(in crate::runtime) fn collect_nested_reads(expr: &QueryExpr, out: &mut Vec<String>) {
    use reddb_rql::ast::{Expr, OnConflictAction, SelectItem, TableSource};

    fn push_table(name: &str, out: &mut Vec<String>) {
        if !name.is_empty() && !name.starts_with("__subq_") && !out.iter().any(|s| s == name) {
            out.push(name.to_string());
        }
    }
    fn walk(expr: &QueryExpr, out: &mut Vec<String>) {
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
    fn collect_all<'e>(exprs: impl IntoIterator<Item = &'e Expr>, out: &mut Vec<String>) {
        for expr in exprs {
            collect_expr_subqueries(expr, out);
        }
    }
    fn selected(item: &SelectItem) -> Option<&Expr> {
        match item {
            SelectItem::Expr { expr, .. } => Some(expr),
            SelectItem::Wildcard => None,
        }
    }
    match expr {
        QueryExpr::Table(q) => {
            match &q.source {
                Some(TableSource::Subquery(inner)) => walk(inner, out),
                Some(TableSource::SetOperation { left, right, .. }) => {
                    walk(left, out);
                    walk(right, out);
                }
                Some(TableSource::InlineGraphFunction { nodes, edges, .. }) => {
                    walk(nodes, out);
                    walk(edges, out);
                }
                Some(TableSource::Recursive {
                    name, anchor, term, ..
                }) => {
                    walk(anchor, out);
                    let mut term_tables = Vec::new();
                    walk(term, &mut term_tables);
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
                Some(TableSource::Values { rows, .. }) => collect_all(rows.iter().flatten(), out),
                Some(TableSource::Function { .. }) | None => {}
            }
            collect_all(q.select_items.iter().filter_map(selected), out);
            for (cond, older) in [(&q.where_expr, &q.filter), (&q.having_expr, &q.having)] {
                match (cond, older) {
                    (Some(c), _) => collect_expr_subqueries(c, out),
                    (None, Some(f)) => {
                        collect_expr_subqueries(&reddb_rql::sql_lowering::filter_to_expr(f), out)
                    }
                    (None, None) => {}
                }
            }
            collect_all(&q.group_by_exprs, out);
            collect_all(&q.distinct_on, out);
            collect_all(q.grouping_sets.iter().flatten(), out);
            collect_all(q.order_by.iter().filter_map(|k| k.expr.as_ref()), out);
        }
        QueryExpr::Join(q) => {
            walk(&q.left, out);
            walk(&q.right, out);
            collect_all(q.return_items.iter().filter_map(selected), out);
            if let Some(f) = &q.filter {
                collect_expr_subqueries(&reddb_rql::sql_lowering::filter_to_expr(f), out);
            }
            collect_all(&q.having, out);
            collect_all(q.order_by.iter().filter_map(|k| k.expr.as_ref()), out);
        }
        QueryExpr::Hybrid(q) => {
            walk(&q.structured, out);
            if let VectorSource::Subquery(inner) = &q.vector.query_vector {
                walk(inner, out);
            }
        }
        QueryExpr::Vector(v) => {
            if let VectorSource::Subquery(inner) = &v.query_vector {
                walk(inner, out);
            }
        }
        QueryExpr::Insert(q) => {
            if let Some(source) = &q.source {
                walk(source, out);
            }
            if let Some(OnConflictAction::DoUpdate {
                assignments,
                predicate,
            }) = q.on_conflict.as_ref().map(|c| &c.action)
            {
                collect_all(assignments.iter().map(|(_, v)| v), out);
                collect_all(predicate, out);
            }
        }
        QueryExpr::Update(q) => {
            if let Some(source) = &q.source {
                push_table(&source.table, out);
                if let Some(insert) = &source.merge_insert {
                    collect_all(&insert.values, out);
                }
            }
            collect_all(q.assignment_exprs.iter().map(|(_, v)| v), out);
            collect_all(&q.where_expr, out);
            collect_all(q.order_by.iter().filter_map(|k| k.expr.as_ref()), out);
        }
        QueryExpr::Delete(q) => {
            if let Some(source) = &q.source {
                push_table(&source.table, out);
            }
            collect_all(&q.where_expr, out);
        }
        QueryExpr::Explain(e) => collect_nested_reads(&e.inner, out),
        _ => {}
    }
}

fn collect_expr_subqueries(expr: &reddb_rql::ast::Expr, out: &mut Vec<String>) {
    use reddb_rql::ast::Expr;
    match expr {
        Expr::Subquery { query, .. } => {
            if let QueryExpr::Table(t) = query.query.as_ref() {
                if t.source.is_none()
                    && !super::super::query_exec::table_query_is_storage_free(t)
                    && !t.table.starts_with("__subq_")
                    && !out.iter().any(|s| s == &t.table)
                {
                    out.push(t.table.clone());
                }
            }
            collect_nested_reads(&query.query, out);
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
            args.iter().for_each(|a| collect_expr_subqueries(a, out));
        }
        Expr::WindowFunctionCall { args, window, .. } => {
            let sorted = window.order_by.iter().map(|k| &k.expr);
            for part in args.iter().chain(&window.partition_by).chain(sorted) {
                collect_expr_subqueries(part, out);
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (w, t) in branches {
                collect_expr_subqueries(w, out);
                collect_expr_subqueries(t, out);
            }
            if let Some(e) = else_ {
                collect_expr_subqueries(e, out);
            }
        }
        Expr::InList { target, values, .. } => {
            collect_expr_subqueries(target, out);
            values.iter().for_each(|v| collect_expr_subqueries(v, out));
        }
        Expr::Between {
            target, low, high, ..
        } => {
            for part in [target.as_ref(), low.as_ref(), high.as_ref()] {
                collect_expr_subqueries(part, out);
            }
        }
        Expr::Literal { .. } | Expr::Column { .. } | Expr::Parameter { .. } => {}
    }
}

fn gate_reason(error: RedDBError) -> String {
    let msg = match error {
        RedDBError::Query(m) => m,
        other => other.to_string(),
    };
    if let Some(s) = msg.strip_prefix("permission denied: ") {
        s.to_string()
    } else {
        msg
    }
}

struct ColumnGate {
    auth_store: Arc<AuthStore>,
    principal: UserId,
    role: Role,
    tenant: Option<String>,
    config: bool,
    decided: std::cell::RefCell<HashMap<Arc<str>, bool>>,
}

pub(in crate::runtime) struct UniversalCollectionReader {
    runtime: RedDBRuntime,
    collection: String,
    schema: Option<Arc<Vec<String>>>,
    row_policies: bool,
    columns: Option<ColumnGate>,
    denied: Option<super::denied_columns::DeniedColumns>,
}

impl UniversalCollectionReader {
    pub(in crate::runtime) fn admits_entity(&self, entity: &mut UnifiedEntity) -> bool {
        if let EntityData::Row(row) = &mut entity.data {
            if row.named.is_none() && row.schema.is_none() && !row.columns.is_empty() {
                row.schema.clone_from(&self.schema);
                if row
                    .schema
                    .as_ref()
                    .is_none_or(|s| s.len() < row.columns.len())
                    && (self.row_policies
                        || self.columns.is_some()
                        || crate::runtime::masking::active_table_has_masking(&self.collection))
                {
                    return false;
                }
            }
        }
        if self
            .denied
            .as_ref()
            .is_some_and(|d| d.check_entity(entity, None).is_err())
        {
            return false;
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
                PolicyAction::Select,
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

    pub(in crate::runtime) fn admits_columns(&self, record: &UnifiedRecord) -> bool {
        let Some(gate) = &self.columns else {
            return true;
        };
        if gate.config {
            let readable = matches!(record.get("key"), Some(Value::Text(key)) if collection_verdict(
                &gate.auth_store,
                &gate.principal,
                gate.role,
                gate.tenant.as_deref(),
                "select",
                &self.collection,
                Some(("config:read", config_entry_resource(&self.collection, key))),
            ) == CollectionVerdict::Allowed);
            if !readable {
                return false;
            }
        }
        let mut decided = gate.decided.borrow_mut();
        record.column_names().into_iter().all(|column| {
            if let Some(allowed) = decided.get(&column) {
                return *allowed;
            }
            let req = crate::auth::ColumnAccessRequest::select(
                self.collection.clone(),
                [column.to_string()],
            );
            let ctx = runtime_iam_context(gate.role, &gate.principal, gate.tenant.as_deref());
            let out = gate
                .auth_store
                .check_column_projection_authz(&gate.principal, &req, &ctx);
            let allowed = !out.columns.iter().any(|c| is_deny(&c.raw_decision));
            decided.insert(column, allowed);
            allowed
        })
    }
}

thread_local! {
    static DUMP_IMPORT: std::cell::RefCell<Option<(String, bool)>> =
        const { std::cell::RefCell::new(None) };
}

fn check_system_catalog_access(collection: &str, write: bool) -> Result<(), String> {
    if !is_system_schema_name(collection) {
        return Ok(());
    }
    if write {
        return if current_auth_identity().is_none() && !anonymous_request_active() {
            Ok(())
        } else {
            Err(crate::runtime::red_schema::READ_ONLY_ERROR.into())
        };
    }
    if caller_is_platform_admin() {
        return Ok(());
    }
    Err(format!(
        "permission denied: system collection `{collection}` can only be read by a platform administrator"
    ))
}

const NAME_LISTS: [&str; 4] = [
    "red.index.registry",
    "red.queue.meta",
    "red.stream.meta",
    "red.timeseries.meta",
];
pub(in crate::runtime) const VALUE_LIST: &str = "red.query.stats_catalog";
const SERIES_LISTS: [&str; 2] = ["red.timeseries.series", "red.timeseries.tag_index"];

fn check_login(what: &str) -> RedDBResult<()> {
    crate::bail_if!(
        anonymous_request_active(),
        Query,
        "permission denied: a request without a login cannot {what}; log in first"
    );
    Ok(())
}

fn check_named_scope_without_login() -> RedDBResult<()> {
    check_login("name a tenant, user or role")
}

fn credential_tenant() -> Option<String> {
    current_auth_principal().map_or_else(current_tenant, |u| u.tenant)
}

pub(in crate::runtime) fn caller_has_tenant() -> bool {
    credential_tenant().is_some()
}

pub(in crate::runtime) fn not_created_by_own_tenant(db: &RedDB, collection: &str) -> bool {
    credential_tenant().is_some_and(|t| {
        crate::runtime::red_schema::collection_creator(db, collection).flatten() != Some(t)
    })
}

pub(in crate::runtime) fn semantic_cache_scope(namespace: &Value) -> String {
    let (tenant, user, principal) = (
        current_tenant(),
        current_auth_identity().map(|(u, _)| u),
        current_auth_principal(),
    );
    let account = crate::runtime::execution_context::statement_runtime()
        .and_then(|rt| rt.auth_store())
        .and_then(|users| users.credential_account_stamp(principal.as_ref()?));
    format!(
        "{:?}",
        (principal, tenant, user, account, namespace.display_string())
    )
}

pub(in crate::runtime) fn caller_is_platform_admin() -> bool {
    match current_auth_identity() {
        Some((_, role)) => role.can_admin() && credential_tenant().is_none(),
        None => !anonymous_request_active(),
    }
}

fn statement_write_targets(expr: &QueryExpr) -> Vec<&str> {
    use QueryExpr as Q;
    match expr {
        Q::Insert(q) => vec![&q.table],
        Q::Update(q) => vec![&q.table],
        Q::Delete(q) => vec![&q.table],
        Q::CopyFrom(q) => vec![&q.table],
        Q::CreateIndex(q) => vec![&q.table],
        Q::DropIndex(q) => vec![&q.table],
        Q::CreatePolicy(q) => vec![&q.table],
        Q::DropPolicy(q) => vec![&q.table],
        Q::CreateTree(q) => vec![&q.collection],
        Q::DropTree(q) => vec![&q.collection],
        Q::CreateView(q) => vec![&q.name],
        Q::DropView(q) => vec![&q.name],
        Q::CreateForeignTable(q) => vec![&q.name],
        Q::EventsBackfill(q) => vec![&q.target_queue],
        Q::KvCommand(
            KvCommand::Put { collection, .. }
            | KvCommand::InvalidateTags { collection, .. }
            | KvCommand::Rotate { collection, .. }
            | KvCommand::Purge { collection, .. }
            | KvCommand::Delete { collection, .. }
            | KvCommand::Incr { collection, .. }
            | KvCommand::Cas { collection, .. },
        ) if collection != "red.vault" => vec![collection],
        Q::ConfigCommand(
            ConfigCommand::Put { collection, .. }
            | ConfigCommand::Rotate { collection, .. }
            | ConfigCommand::Delete { collection, .. },
        ) if !is_red_config_name(collection) => vec![collection],
        Q::QueueCommand(q) => match q {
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
        Q::TreeCommand(
            TreeCommand::Insert { collection, .. }
            | TreeCommand::Move { collection, .. }
            | TreeCommand::Delete { collection, .. }
            | TreeCommand::Rebalance { collection, .. },
        ) => vec![collection],
        Q::CreateQueue(q) => q.dlq.iter().chain([&q.name]).map(String::as_str).collect(),
        Q::AlterQueue(q) => q.dlq.iter().chain([&q.name]).map(String::as_str).collect(),
        Q::CreateStream(s) => vec![s.name.as_str()],
        Q::AlterStream(s) => vec![s.name.as_str()],
        Q::StreamCommand(cmd) => match cmd {
            StreamCommand::Read {
                group: None,
                auto_commit: false,
                ..
            }
            | StreamCommand::GetOffset { .. }
            | StreamCommand::Len { .. } => Vec::new(),
            StreamCommand::Append { stream, .. }
            | StreamCommand::AppendBatch { stream, .. }
            | StreamCommand::Read { stream, .. }
            | StreamCommand::CommitOffset { stream, .. }
            | StreamCommand::Seek { stream, .. }
            | StreamCommand::GroupCreate { stream, .. }
            | StreamCommand::GroupDrop { stream, .. }
            | StreamCommand::Trim { stream, .. } => vec![stream.as_str()],
        },
        Q::CreateTable(q) => q
            .subscriptions
            .iter()
            .map(|s| &s.target_queue)
            .chain(q.foreign_keys.iter().filter_map(|k| k.ref_table.as_ref()))
            .chain([&q.name])
            .map(String::as_str)
            .collect(),
        Q::AlterTable(q) => q
            .operations
            .iter()
            .filter_map(|op| match op {
                AlterOperation::EnableEvents(d)
                | AlterOperation::AddSubscription { descriptor: d, .. } => Some(&d.target_queue),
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

fn reaches_beyond_a_tenant(expr: &QueryExpr) -> bool {
    use QueryExpr as Q;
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

fn changes_a_group(expr: &QueryExpr) -> bool {
    use reddb_rql::ast::AlterUserAttribute as Attr;
    matches!(expr, QueryExpr::AlterUser(u) if u.attributes.iter().any(|a| matches!(a, Attr::AddGroup(_) | Attr::DropGroup(_))))
}

fn allowed_for_every_tenant(
    policies: &[Arc<Policy>],
    action: &str,
    resource: &ResourceRef,
    ctx: &EvalContext,
) -> bool {
    let policies: Vec<Policy> = policies
        .iter()
        .filter(|p| p.tenant.is_none())
        .map(|p| {
            let mut p = Policy::clone(p);
            p.statements
                .retain(|s| s.condition.as_ref().and_then(|c| c.tenant_match) != Some(true));
            p
        })
        .collect();
    let refs: Vec<&Policy> = policies.iter().collect();
    is_allow(&evaluate(&refs, action, resource, ctx))
}

#[derive(Clone, Copy, PartialEq)]
pub(in crate::runtime) enum Change {
    Extends,
    Alters,
    Restricts,
    RowPolicy,
}

fn extended_collection(expr: &QueryExpr) -> Option<(&'static str, &str)> {
    match expr {
        QueryExpr::CreateIndex(q) => Some(("create", &q.table)),
        QueryExpr::DropIndex(q) => Some(("drop", &q.table)),
        QueryExpr::CreateTree(q) => Some(("create", &q.collection)),
        QueryExpr::AlterTable(q) => Some(("alter", &q.name)),
        _ => None,
    }
}

fn needs_a_login(expr: &QueryExpr) -> bool {
    use reddb_rql::stored_function::FunctionCommand as F;
    use QueryExpr as Q;
    reaches_beyond_a_tenant(expr)
        || matches!(expr, Q::Function(c) if matches!(c.as_ref(), F::Create { .. } | F::Drop { .. }))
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
                | Q::CreateForeignTable { .. }
                | Q::CreateMigration { .. }
                | Q::ExplainMigration { .. }
        )
}

fn changed_collections(expr: &QueryExpr) -> Option<(&'static str, Vec<&str>)> {
    use QueryExpr as Q;
    Some(match expr {
        Q::DropTable(q) => ("drop", vec![q.name.as_str()]),
        Q::DropGraph(q) => ("drop", vec![q.name.as_str()]),
        Q::DropVector(q) => ("drop", vec![q.name.as_str()]),
        Q::DropDocument(q) => ("drop", vec![q.name.as_str()]),
        Q::DropKv(q) => ("drop", vec![q.name.as_str()]),
        Q::DropCollection(q) => ("drop", vec![q.name.as_str()]),
        Q::DropTimeSeries(q) => ("drop", vec![q.name.as_str()]),
        Q::DropQueue(q) => ("drop", vec![q.name.as_str()]),
        Q::DropStream(s) => ("drop", vec![s.name.as_str()]),
        Q::AlterStream(s) => ("alter", vec![s.name.as_str()]),
        Q::DropView(q) => ("drop", vec![q.name.as_str()]),
        Q::DropTree(q) => ("drop", vec![q.collection.as_str()]),
        Q::DropPolicy(q) => ("drop", vec![q.table.as_str()]),
        Q::CreatePolicy(q) => ("create", vec![q.table.as_str()]),
        Q::CreateView(q) => ("create", vec![q.name.as_str()]),
        Q::Truncate(q) => ("truncate", vec![q.name.as_str()]),
        Q::AlterQueue(q) => ("alter", vec![q.name.as_str()]),
        Q::AlterTable(q)
            if !q
                .operations
                .iter()
                .all(|op| matches!(op, AlterOperation::AddColumn(_))) =>
        {
            let parts = q.operations.iter().filter_map(|op| match op {
                AlterOperation::AttachPartition { child, .. }
                | AlterOperation::DetachPartition { child } => Some(child.as_str()),
                _ => None,
            });
            ("alter", parts.chain([q.name.as_str()]).collect())
        }
        _ => return None,
    })
}

pub(in crate::runtime) fn refused_views(
    store: &UnifiedStore,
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
                "has no recorded owner; a platform administrator can recreate it with CREATE OR REPLACE MATERIALIZED VIEW"
            } else {
                return None;
            };
            let msg = format!("permission denied: materialized view `{}` {reason}", view.name);
            Some((view.name, msg))
        })
        .collect())
}

fn require_role_tier(user: &str, role: Role, needed: Role, stmt: &str) -> Result<(), String> {
    if role >= needed {
        Ok(())
    } else {
        Err(format!(
            "principal=`{user}` role=`{role:?}` cannot issue {stmt} (requires {needed:?})"
        ))
    }
}

fn checked_while_it_runs(expr: &QueryExpr) -> bool {
    use QueryExpr as Q;
    match expr {
        Q::Explain(e) => checked_while_it_runs(&e.inner),
        Q::SetConfig { .. }
        | Q::ShowConfig { .. }
        | Q::SetSecret { .. }
        | Q::DeleteSecret { .. }
        | Q::ShowSecrets { .. }
        | Q::SetKv { .. }
        | Q::DeleteKv { .. }
        | Q::SetTenant { .. }
        | Q::CopyFrom { .. }
        | Q::VcsCommand { .. }
        | Q::KvCommand { .. }
        | Q::ConfigCommand { .. } => true,
        _ => false,
    }
}

fn statement_family(expr: &QueryExpr) -> &'static str {
    use QueryExpr as Q;
    match expr {
        Q::Scrub { .. } => "SCRUB",
        Q::MaintenanceCommand { .. } => "a maintenance command",
        Q::EventsBackfill { .. } => "EVENTS BACKFILL",
        Q::ForkStore { .. } => "FORK STORE",
        Q::PromoteFork { .. } => "PROMOTE FORK",
        Q::DropFork { .. } => "DROP FORK",
        Q::ShowSecrets { .. } => "SHOW SECRETS",
        Q::CreateVcsRef { .. } => "CREATE REF",
        Q::DropVcsRef { .. } => "DROP REF",
        _ => "this statement",
    }
}

struct StatementAuth<'a> {
    rt: &'a RedDBRuntime,
    st: &'a Arc<AuthStore>,
    p: &'a UserId,
    r: Role,
    t: Option<&'a str>,
    u: &'a str,
}

impl<'a> StatementAuth<'a> {
    fn ddl(&self, a: &str, k: &str, n: &str, min: Role) -> Result<(), String> {
        self.rt
            .check_ddl_object_privilege(self.st, self.p, self.r, self.t, self.u, a, k, n, min)
    }
    fn ddl_col(&self, a: &str, n: &str) -> Result<(), String> {
        self.ddl(a, "collection", n, Role::Write)
    }
    fn schema_admin(&self, n: &str) -> Result<(), String> {
        self.ddl("schema:admin", "schema", n, Role::Admin)
    }
    fn schema_write(&self, n: &str) -> Result<(), String> {
        self.ddl("schema:write", "schema", n, Role::Write)
    }
    fn policy(&self, a: &str, n: &str) -> Result<(), String> {
        self.rt
            .check_policy_management_privilege(self.st, self.p, self.r, self.t, a, "policy", n)
    }
    fn queue(&self, a: &str, n: &str) -> Result<(), String> {
        self.rt
            .check_queue_op_privilege(self.st, self.p, self.r, self.t, a, n)
    }
    fn graph(&self, a: &str) -> Result<(), String> {
        self.rt
            .check_graph_op_privilege(self.st, self.p, self.r, self.t, a)
    }
    fn vector(&self, col: &str) -> Result<(), String> {
        self.rt
            .check_vector_op_privilege(self.st, self.p, self.r, self.t, "vector:search", col)
    }
    fn dlq(&self, q: &str) -> Result<(), String> {
        self.rt
            .check_dead_letter_queue(self.st, self.p, self.r, self.t, self.u, q)
    }
    fn keyed(
        &self,
        ctx: &AuthzContext<'_>,
        a: Action,
        col: &str,
        also: Option<(&str, ResourceRef)>,
        req: bool,
    ) -> Result<(), String> {
        self.rt
            .check_keyed_privilege(self.st, ctx, a, col, also, req)
    }
    fn check_iam_legacy(
        &self,
        a: Action,
        res: &Resource,
    ) -> Result<(&'static str, EvalContext), String> {
        let act = legacy_action_to_iam(a);
        let iam_res = legacy_resource_to_iam(res, self.t);
        let ctx = runtime_iam_context(self.r, self.p, self.t);
        crate::bail_if!(
            denied_under_other_name(self.st, self.p, self.r, act, &iam_res)
                || !self
                    .st
                    .check_policy_authz_with_role(self.p, act, &iam_res, &ctx, self.r),
            iam_denied(self.u, act, &iam_res.kind, &iam_res.name)
        );
        Ok((act, ctx))
    }
    fn check_cols(
        &self,
        action: &str,
        req: crate::auth::ColumnAccessRequest,
        ctx: &EvalContext,
    ) -> Result<(), String> {
        let out = self.st.check_column_projection_authz(self.p, &req, ctx);
        if let Some(d) = out.first_denied_column() {
            return Err(format!(
                "principal=`{}` action=`{action}` resource=`{}:{}` denied by IAM column policy",
                self.u, d.resource.kind, d.resource.name
            ));
        }
        crate::bail_if!(
            !out.allowed(),
            iam_denied(
                self.u,
                action,
                &out.table_resource.kind,
                &out.table_resource.name
            )
        );
        Ok(())
    }
}

impl RedDBRuntime {
    pub(crate) fn admit_row_insert(&self, collection: &str) -> RedDBResult<()> {
        self.check_write(crate::runtime::write_gate::WriteKind::Dml)?;
        self.check_collection_privilege(PolicyAction::Insert, collection)?;
        self.check_legacy_uuid_writable(collection)?;
        if SqlInsertScope::covers(collection) {
            return Ok(());
        }
        let db = self.db();
        crate::bail_if!(
            crate::runtime::blockchain_kind::try_is_chain_for_db(&db, collection)?
                || crate::runtime::signed_writes_kind::try_is_signed(&db.store(), collection)?,
            InvalidOperation,
            "collection '{collection}' is a ledger or needs signed rows; use SQL INSERT, which seals and verifies each row"
        );
        Ok(())
    }

    pub(crate) fn check_insert_columns<'a>(
        &self,
        collection: &str,
        columns: impl Iterator<Item = &'a str>,
    ) -> RedDBResult<()> {
        if SqlInsertScope::covers(collection) {
            return Ok(());
        }
        if current_auth_identity().is_some() {
            self.check_collection_privilege(PolicyAction::Insert, collection)?;
        }
        self.refuse_denied_columns("insert", collection, || {
            columns
                .collect::<BTreeSet<_>>()
                .into_iter()
                .map(str::to_string)
                .collect()
        })
    }

    pub(in crate::runtime) fn check_update_columns(
        &self,
        collection: &str,
        columns: &BTreeSet<String>,
    ) -> RedDBResult<()> {
        self.refuse_denied_columns("update", collection, || columns.iter().cloned().collect())
    }

    fn refuse_denied_columns(
        &self,
        action: &str,
        collection: &str,
        columns: impl FnOnce() -> Vec<String>,
    ) -> RedDBResult<()> {
        let Some((u, out)) = self.write_column_outcome(action, collection, columns) else {
            return Ok(());
        };
        match out.columns.iter().find(|c| is_deny(&c.raw_decision)) {
            Some(d) => Err(RedDBError::Query(iam_denied(
                &u,
                action,
                &d.resource.kind,
                &d.resource.name,
            ))),
            None => Ok(()),
        }
    }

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
        let req = crate::auth::ColumnAccessRequest {
            action: action.to_string(),
            schema: None,
            table: table.to_string(),
            columns: columns(),
        };
        let ctx = runtime_iam_context(role, &principal, current_tenant().as_deref());
        Some((
            username,
            auth_store.check_column_projection_authz(&principal, &req, &ctx),
        ))
    }

    pub(crate) fn check_collection_privilege(
        &self,
        action: PolicyAction,
        collection: &str,
    ) -> RedDBResult<()> {
        crate::bail_if!(
            crate::runtime::impl_kv::is_retired_config_alias(collection),
            crate::runtime::impl_kv::retired_config_alias_error()
        );
        let collection =
            reddb_engine::storage::system_collection_names::canonical_or_self(collection);
        crate::bail_if!(
            VisitorInsert::active()
                && (action != PolicyAction::Insert || !VisitorInsert::permits(collection)),
            RedDBError::query("visitor operation denied by IAM policy")
        );
        if !is_red_config_name(collection) {
            check_system_catalog_access(collection, action != PolicyAction::Select)
                .map_err(RedDBError::Query)?;
            self.check_stored_lists(collection)
                .map_err(RedDBError::Query)?;
        }
        self.check_view_tenant(&[collection])
            .map_err(RedDBError::Query)?;
        self.check_masked_views(&[collection])
            .map_err(perm_denied)?;
        let Some((username, role)) = current_auth_identity() else {
            crate::bail_if!(
                anonymous_request_active() && is_red_config_name(collection),
                RedDBError::query("permission denied: an anonymous caller cannot access system collection `red.config`; authenticate first")
            );
            return Ok(());
        };
        if is_red_config_name(collection) {
            return match action {
                PolicyAction::Select if caller_is_platform_admin() => Ok(()),
                PolicyAction::Select => Err(crate::err!(Query, "permission denied: principal=`{username}` cannot read system collection `red.config`; use SHOW CONFIG or the /config API")),
                _ => Err(crate::err!(Query, "permission denied: principal=`{username}` cannot write system collection `red.config`; use SET CONFIG or the /config API")),
            };
        }
        let (action_name, allowed) = match action {
            PolicyAction::Select => ("select", role.can_read()),
            PolicyAction::Insert => ("insert", role.can_write()),
            PolicyAction::Update => ("update", role.can_write()),
            PolicyAction::Delete => ("delete", role.can_write()),
        };
        crate::bail_if!(
            !allowed,
            Query,
            "principal=`{username}` role=`{role:?}` cannot {action_name} collection `{collection}`"
        );
        self.check_collection_iam_privilege(action_name, collection, &username, role)?;
        if action == PolicyAction::Select {
            self.check_config_entries(&[collection])
                .map_err(RedDBError::Query)?;
        }
        Ok(())
    }

    pub(in crate::runtime) fn check_stored_lists(&self, name: &str) -> Result<(), String> {
        let name = reddb_engine::storage::system_collection_names::canonical_or_self(name);
        let is_name = |list: &&str| list.eq_ignore_ascii_case(name);
        let mut lists = NAME_LISTS.iter().chain(&SERIES_LISTS).chain([&VALUE_LIST]);
        crate::bail_if!(
            lists.any(&is_name) && self.closed_stored_lists().iter().any(is_name),
            format!("permission denied: `{name}` shows names or values of many collections, and you may not read all of them")
        );
        Ok(())
    }

    pub(in crate::runtime) fn closed_stored_lists(&self) -> Vec<&'static str> {
        if current_auth_identity().is_none() {
            return Vec::new();
        }
        let db = self.inner.db.snapshot();
        let is_series = |name: &str| {
            db.collection_contract_arc(name)
                .is_some_and(|c| matches!(c.declared_model, CollectionModel::TimeSeries(_)))
        };
        let (mut names, mut values, mut series) = (false, false, false);
        for col in &db.store().list_collections() {
            if is_system_schema_name(col) {
                continue;
            }
            let closed = self
                .check_collection_privilege(PolicyAction::Select, col)
                .is_err();
            let part = closed
                || crate::runtime::rls_injection::rls_is_enabled(self, col)
                || self.masking_plan_for_caller(col).is_some()
                || self.denied_columns(col).is_some();
            names |= closed;
            values |= part;
            series |= part && !series && is_series(col);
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

    fn check_config_entries(&self, collections: &[&str]) -> Result<(), String> {
        let (Some(auth_store), Some((username, role))) = (
            self.inner.auth_store.read().clone(),
            current_auth_identity(),
        ) else {
            return Ok(());
        };
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }
        let tenant = current_tenant();
        let principal = caller_account(&username);
        let policies = auth_store.effective_policies(&principal);
        let refs: Vec<&Policy> = policies.iter().map(AsRef::as_ref).collect();
        let denies_reads = refs
            .iter()
            .flat_map(|p| &p.statements)
            .filter(|s| s.effect == Effect::Deny)
            .flat_map(|s| &s.actions)
            .any(|a| {
                matches!(a, ActionPattern::Wildcard)
                    || matches!(a, ActionPattern::Exact(x) if x == "config:read")
                    || matches!(a, ActionPattern::Prefix(p) if p == "config")
            });
        if !denies_reads {
            return Ok(());
        }
        let ctx = runtime_iam_context(role, &principal, tenant.as_deref());
        let db = self.inner.db.snapshot();
        for col in collections {
            if is_red_config_name(col)
                || db
                    .collection_contract_arc(col)
                    .is_none_or(|c| c.declared_model != CollectionModel::CONFIG)
            {
                continue;
            }
            let Some(mgr) = db.store().get_collection(col) else {
                continue;
            };
            let (mut keys, mut denied) = (HashSet::new(), false);
            mgr.try_for_each_entity(usize::MAX, |entity| {
                let key = match &entity.data {
                    EntityData::Row(row) => match row.get_field("key") {
                        Some(Value::Text(k)) => Some(k.to_string()),
                        _ => None,
                    },
                    _ => None,
                };
                denied = key.is_none_or(|key| {
                    if !keys.insert(key.clone()) {
                        return false;
                    }
                    let entry = scoped_res("config", format!("{col}.{key}"), tenant.as_deref());
                    is_deny(&evaluate(&refs, "config:read", &entry, &ctx))
                });
                !denied
            })
            .map_err(|e| e.to_string())?;
            crate::bail_if!(
                denied,
                format!("principal=`{username}` action=`config:read` resource=`config:{col}.*` denied by IAM policy for at least one entry; LIST CONFIG {col} returns the permitted ones")
            );
        }
        Ok(())
    }

    fn check_view_tenant(&self, names: &[&str]) -> Result<(), String> {
        if self.authentication_enabled().is_none() {
            return Ok(());
        }
        let _views = self.inner.views.hold();
        refused_views(self.inner.db.snapshot().store().as_ref(), Some(names))
            .map_err(|e| e.to_string())?
            .into_iter()
            .next()
            .map_or(Ok(()), |(_, reason)| Err(reason))
    }

    fn check_keyed_privilege(
        &self,
        auth_store: &AuthStore,
        ctx: &AuthzContext<'_>,
        action: Action,
        collection: &str,
        also: Option<(&str, ResourceRef)>,
        require_grant: bool,
    ) -> Result<(), String> {
        let resource = Resource::table_from_name(collection);
        if !auth_store.iam_authorization_enabled() {
            return auth_store
                .check_grant(ctx, action, &resource)
                .map_err(|e| e.to_string());
        }
        let act = legacy_action_to_iam(action);
        match collection_verdict(
            auth_store,
            &caller_account(ctx.principal),
            ctx.effective_role,
            current_tenant().as_deref(),
            act,
            collection,
            also,
        ) {
            CollectionVerdict::Allowed => Ok(()),
            CollectionVerdict::Unstated if !require_grant => Ok(()),
            _ => Err(iam_denied(ctx.principal, act, "collection", collection)),
        }
    }

    pub(crate) fn authorize_graph_command(&self, command: GraphCommand) -> RedDBResult<()> {
        self.check_query_privilege(&QueryExpr::GraphCommand(command))
            .map_err(perm_denied)
    }

    pub(crate) fn authorize_graph_traversal(&self) -> RedDBResult<()> {
        self.authorize_graph_command(GraphCommand::Neighborhood {
            source: String::new(),
            depth: 0,
            direction: String::new(),
            edge_labels: None,
        })
    }

    pub(in crate::runtime) fn retain_graph_readable(&self, collections: &mut Vec<String>) {
        let (Some(auth), Some((username, role))) = (
            self.inner.auth_store.read().clone(),
            current_auth_identity(),
        ) else {
            return;
        };
        let (tenant, principal) = (current_tenant(), caller_account(&username));
        if !auth.iam_authorization_enabled() {
            let ctx = AuthzContext::of(&principal, role);
            collections.retain(|n| {
                auth.check_grant(&ctx, Action::Select, &Resource::table_from_name(n))
                    .is_ok()
            });
            return;
        }
        let whole = ["graph:read", "graph:traverse", "graph:algorithm:run"]
            .into_iter()
            .any(|a| {
                self.check_graph_op_privilege(&auth, &principal, role, tenant.as_deref(), a)
                    .is_ok()
            });
        collections.retain(|name| {
            let g = ResourceRef::new("graph", name.as_str());
            match collection_verdict(
                &auth,
                &principal,
                role,
                tenant.as_deref(),
                "select",
                name,
                Some(("select", g)),
            ) {
                CollectionVerdict::Allowed => true,
                CollectionVerdict::Unstated => whole,
                CollectionVerdict::Denied => false,
            }
        });
    }

    fn materializes_universal_source(&self, expr: &QueryExpr) -> bool {
        use crate::runtime::impl_core_result_cache_scopes::{
            collect_table_refs, reads_universal_source,
        };
        let views = self.inner.views.read();
        let mut pending: Vec<&QueryExpr> = match expr {
            QueryExpr::CreateView(v) if v.materialized => vec![&v.query],
            QueryExpr::RefreshMaterializedView(r) => views
                .get(&r.name)
                .map(|v| v.query.as_ref())
                .into_iter()
                .collect(),
            _ => return false,
        };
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

    pub(in crate::runtime) fn universal_collection_reader(
        &self,
        collection: &str,
    ) -> Option<UniversalCollectionReader> {
        if crate::runtime::execution_context::system_collections_hidden_from_current_caller()
            && is_system_schema_name(collection)
        {
            return None;
        }
        let db = self.inner.db.snapshot();
        let model = db
            .collection_contract_arc(collection)
            .map(|c| c.declared_model);
        if model == Some(CollectionModel::VAULT)
            || self
                .check_query_privilege(&QueryExpr::Table(TableQuery::new(collection)))
                .is_err()
        {
            return None;
        }
        let mut columns = None;
        if let (Some(auth_store), Some((username, role))) = (
            self.inner.auth_store.read().clone(),
            current_auth_identity(),
        ) {
            if auth_store.iam_authorization_enabled() {
                let (tenant, principal) = (current_tenant(), caller_account(&username));
                if collection_verdict(
                    &auth_store,
                    &principal,
                    role,
                    tenant.as_deref(),
                    "select",
                    collection,
                    None,
                ) != CollectionVerdict::Allowed
                {
                    return None;
                }
                columns = Some(ColumnGate {
                    auth_store,
                    principal,
                    role,
                    tenant,
                    config: model == Some(CollectionModel::CONFIG),
                    decided: Default::default(),
                });
            }
        }
        let denied = self.check_whole_rows(collection).ok()?;
        if let Err(error) = self.prepare_row_policies(collection, &[PolicyAction::Select]) {
            tracing::error!(%error, collection, "row policy could not be checked");
            return None;
        }
        Some(UniversalCollectionReader {
            runtime: self.clone(),
            collection: collection.to_string(),
            schema: db
                .store()
                .get_collection(collection)
                .and_then(|m| m.column_schema()),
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
        role: Role,
    ) -> RedDBResult<()> {
        let Some(auth) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        if !auth.iam_authorization_enabled() {
            return Ok(());
        }
        let (tenant, principal) = (current_tenant(), caller_account(username));
        let resource = scoped_res("collection", collection, tenant.as_deref());
        let ctx = runtime_iam_context(role, &principal, tenant.as_deref());
        let policies = auth.effective_policies(&principal);
        let refs: Vec<&Policy> = policies.iter().map(AsRef::as_ref).collect();
        let mut decisions = vec![evaluate(&refs, action_name, &resource, &ctx)];
        let is_table = self
            .db()
            .collection_contract_arc(collection)
            .is_some_and(|c| c.declared_model == CollectionModel::TABLE);
        let table = scoped_res("table", collection, tenant.as_deref());
        let table_dec = evaluate(&refs, action_name, &table, &ctx);
        if is_table || is_deny(&table_dec) {
            decisions.push(table_dec);
        }
        let deny_err = || {
            RedDBError::Query(iam_denied(
                &principal,
                action_name,
                "collection",
                collection,
            ))
        };
        crate::bail_if!(decisions.iter().any(is_deny), deny_err());
        if decisions.iter().any(is_allow)
            || auth.check_policy_authz_with_role(&principal, action_name, &resource, &ctx, role)
        {
            Ok(())
        } else {
            Err(deny_err())
        }
    }

    pub(in crate::runtime) fn validate_vault_table_access(
        &self,
        expr: &QueryExpr,
    ) -> RedDBResult<()> {
        use QueryExpr as Q;
        let mut tables = Vec::new();
        collect_nested_read_tables(expr, &mut tables);
        if matches!(
            expr,
            Q::Table(_)
                | Q::Join(_)
                | Q::Hybrid(_)
                | Q::Vector(_)
                | Q::Graph(_)
                | Q::Path(_)
                | Q::Insert(_)
                | Q::Update(_)
                | Q::Delete(_)
        ) {
            tables.extend(crate::runtime::impl_core::collect_table_refs(expr));
        }
        let db = self.inner.db.snapshot();
        crate::bail_if!(
            tables.iter().any(|t| db
                .collection_contract_arc(t)
                .is_some_and(|c| c.declared_model == CollectionModel::VAULT)),
            RedDBError::query("access vault entries through $secrets or VAULT commands")
        );
        Ok(())
    }

    pub(crate) fn importing_dump(&self, table: &str) -> bool {
        DUMP_IMPORT.with(|slot| slot.borrow().as_ref().is_some_and(|row| row.0 == table))
    }

    pub(crate) fn importing_own_expiry(&self, table: &str) -> bool {
        DUMP_IMPORT.with(|slot| {
            slot.borrow()
                .as_ref()
                .is_some_and(|row| row.0 == table && row.1)
        })
    }

    pub fn import_dump_row(
        &self,
        row: InsertQuery,
        own_expiry: bool,
    ) -> RedDBResult<crate::runtime::RuntimeQueryResult> {
        struct Reset(Option<(String, bool)>);
        impl Drop for Reset {
            fn drop(&mut self) {
                DUMP_IMPORT.with(|slot| *slot.borrow_mut() = self.0.take());
            }
        }
        crate::bail_if!(
            current_auth_identity().is_some() || anonymous_request_active(),
            RedDBError::query("permission denied: only an offline restore can import dumped rows")
        );
        let _reset = Reset(DUMP_IMPORT.with(|s| s.replace(Some((row.table.clone(), own_expiry)))));
        self.execute_query_expr(QueryExpr::Insert(row))
    }

    pub(crate) fn authorize_statement(&self, expr: &QueryExpr) -> RedDBResult<()> {
        self.check_query_privilege(expr).map_err(perm_denied)
    }

    pub(crate) fn check_query_privilege(&self, expr: &QueryExpr) -> Result<(), String> {
        self.check_statement_privilege(expr)?;
        self.check_masked_columns(expr)
    }

    pub(crate) fn check_plan_privilege(&self, expr: &QueryExpr) -> Result<(), String> {
        self.check_query_privilege(expr)?;
        crate::bail_if!(
            checked_while_it_runs(expr) && !caller_is_platform_admin(),
            "only an administrator without a tenant can see the plan of this statement".into()
        );
        Ok(())
    }

    fn check_administrator_statement(
        &self,
        auth_store: &AuthStore,
        expr: &QueryExpr,
    ) -> Result<(), String> {
        if caller_is_platform_admin() {
            return Ok(());
        }
        crate::bail_if!(
            current_auth_identity().is_none() && needs_a_login(expr),
            "this needs a login".into()
        );
        crate::bail_if!(
            credential_tenant().is_some() && reaches_beyond_a_tenant(expr),
            "this reaches beyond one tenant; only an administrator without a tenant can do it"
                .into()
        );
        crate::bail_if!(
            credential_tenant().is_some() && changes_a_group(expr),
            "groups belong to the whole server; only an administrator without a tenant can change who is in them".into()
        );
        let Some((action, collections)) = changed_collections(expr) else {
            return match extended_collection(expr) {
                Some((a, name)) => {
                    self.check_guarded_change(auth_store, a, &[name], Change::Extends)
                }
                None => Ok(()),
            };
        };
        let change = match expr {
            QueryExpr::CreatePolicy(_) | QueryExpr::DropPolicy(_) => Change::RowPolicy,
            QueryExpr::AlterTable(q)
                if q.operations.iter().any(|op| {
                    matches!(
                        op,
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

    pub(in crate::runtime) fn check_guarded_change(
        &self,
        auth_store: &AuthStore,
        action: &str,
        collections: &[&str],
        change: Change,
    ) -> Result<(), String> {
        if caller_is_platform_admin() {
            return Ok(());
        }
        let (identity, own_tenant, db) = (current_auth_identity(), credential_tenant(), self.db());
        for &name in collections {
            let owner_of_view = || {
                let store = db.store();
                crate::runtime::continuous_materialized_view::view_ownership(
                    store.as_ref(),
                    Some(&[name]),
                )
                .ok()?
                .into_iter()
                .find_map(|v| v.tenant)
            };
            let owner = own_tenant.as_ref().and_then(|_| {
                crate::runtime::red_schema::collection_creator(&db, name)
                    .or_else(|| owner_of_view().map(Some))
            });
            let (recorded, shared, restricted) = (
                owner.is_some(),
                own_tenant.is_some() && owner.flatten() != own_tenant,
                self.is_rls_enabled(name),
            );
            let exists = || {
                db.store().get_collection(name).is_some()
                    || db.collection_contract_arc(name).is_some()
            };
            let checked = match change {
                Change::Extends => shared && (restricted || recorded),
                Change::Alters => restricted || shared && exists(),
                Change::Restricts => restricted || shared,
                Change::RowPolicy => true,
            };
            if !checked {
                continue;
            }
            let allowed = auth_store.iam_authorization_enabled()
                && identity.as_ref().is_some_and(|(username, role)| {
                    let (tenant, user) = (current_tenant(), caller_account(username));
                    let res = scoped_res("collection", name, tenant.as_deref());
                    let ctx = runtime_iam_context(*role, &user, tenant.as_deref());
                    auth_store.check_policy_authz(&user, action, &res, &ctx)
                        && (!shared
                            || allowed_for_every_tenant(
                                &auth_store.effective_policies(&user),
                                action,
                                &res,
                                &ctx,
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

    fn check_statement_privilege(&self, expr: &QueryExpr) -> Result<(), String> {
        use QueryExpr as Q;
        let auth_store = self.inner.auth_store.read().clone();
        let identity = current_auth_identity();
        let table_refs = super::super::impl_core_result_cache_scopes::collect_table_refs(expr);
        crate::bail_if!(
            table_refs
                .iter()
                .any(|t| crate::runtime::impl_kv::is_retired_config_alias(t)),
            crate::runtime::impl_kv::retired_config_alias_error().to_string()
        );
        let config_surface = matches!(expr, Q::ConfigCommand(_));
        let vault_surface = matches!(
            expr,
            Q::KvCommand(
                KvCommand::Reveal { .. }
                    | KvCommand::History { .. }
                    | KvCommand::Rotate { .. }
                    | KvCommand::Purge { .. }
                    | KvCommand::Put {
                        model: CollectionModel::VAULT,
                        ..
                    }
                    | KvCommand::Delete {
                        model: CollectionModel::VAULT,
                        ..
                    }
                    | KvCommand::Get {
                        model: CollectionModel::VAULT,
                        ..
                    }
                    | KvCommand::List {
                        model: CollectionModel::VAULT,
                        ..
                    }
                    | KvCommand::Watch {
                        model: CollectionModel::VAULT,
                        ..
                    }
            )
        );
        if auth_store.is_some()
            && !config_surface
            && !caller_is_platform_admin()
            && table_refs.iter().any(|t| is_red_config_name(t))
        {
            let caller = match identity.as_ref() {
                Some((u, r)) => format!("principal=`{u}` role=`{r:?}`"),
                None => "an anonymous caller".to_string(),
            };
            return Err(format!(
                "permission denied: {caller} cannot read system collection `red.config`; use SHOW CONFIG or the /config API"
            ));
        }
        crate::bail_if!(
            statement_write_targets(expr).into_iter().any(|name| {
                is_system_schema_name(name)
                    && !crate::runtime::retention_sweeper::is_retention_delete(name)
                    && !self.importing_dump(name)
            }),
            crate::runtime::red_schema::READ_ONLY_ERROR.into()
        );
        if auth_store.is_some() && !config_surface {
            let mut read = Vec::new();
            collect_nested_read_tables(expr, &mut read);
            for table in table_refs.iter().chain(&read) {
                if !(is_red_config_name(table)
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
            let own_reads = matches!(
                expr,
                Q::Table(_)
                    | Q::Join(_)
                    | Q::Path(_)
                    | Q::Vector(_)
                    | Q::Hybrid(_)
                    | Q::SearchCommand(_)
                    | Q::Ask(_)
                    | Q::CreateView(_)
                    | Q::Update(_)
                    | Q::Delete(_)
            ) || matches!(expr, Q::Insert(i) if i.returning.is_some());
            let reads: Vec<&str> = own_reads
                .then_some(&table_refs)
                .into_iter()
                .flatten()
                .chain(&read)
                .map(String::as_str)
                .collect();
            self.check_config_entries(&reads)?;
        }
        crate::bail_if!(
            VisitorInsert::active()
                && (identity.is_none()
                    || !auth_store
                        .as_ref()
                        .is_some_and(|s| s.iam_authorization_enabled())
                    || !matches!(expr, Q::Insert(q) if VisitorInsert::permits(&q.table) && q.returning.is_none())),
            "visitor operation denied by IAM policy".into()
        );
        if let Some(auth_store) = &auth_store {
            self.check_administrator_statement(auth_store, expr)?;
        }
        crate::bail_if!(
            auth_store.as_ref().is_some_and(|s| s.is_enabled())
                && self.materializes_universal_source(expr),
            "a materialized view cannot read the universal source while authentication is enabled; name its collections".into()
        );
        let (Some(auth_store), Some((username, role))) = (auth_store, identity) else {
            return Ok(());
        };
        let tenant = current_tenant();
        let principal_id = caller_account(&username);
        let ctx = AuthzContext::of(&principal_id, role);
        let auth = StatementAuth {
            rt: self,
            st: &auth_store,
            p: &principal_id,
            r: role,
            t: tenant.as_deref(),
            u: &username,
        };
        let is_caller = |u: &PolicyUserRef| {
            u.username == principal_id.username
                && u.tenant.as_deref().or(tenant.as_deref()) == principal_id.tenant.as_deref()
        };
        let admin_only = |what: &str| {
            if role == Role::Admin {
                Ok(())
            } else {
                Err(format!(
                    "principal=`{username}` role=`{role:?}` cannot issue {what}"
                ))
            }
        };

        let (action, resource) = match expr {
            Q::Function(cmd) => {
                use reddb_rql::stored_function::FunctionCommand as F;
                match cmd.as_ref() {
                    F::Call { name, .. } => {
                        let (schema, name) =
                            name.split_once('.').map_or((None, name.clone()), |(s, n)| {
                                (Some(s.to_string()), n.to_string())
                            });
                        (Action::Execute, Resource::Function { schema, name })
                    }
                    F::Show { .. } => return Ok(()),
                    F::Create {
                        definition,
                        replace,
                    } => {
                        let verb = if *replace { "alter" } else { "create" };
                        return auth.ddl(verb, "function", &definition.name, Role::Write);
                    }
                    F::Drop { name, .. } => return auth.ddl("drop", "function", name, Role::Write),
                }
            }
            Q::Table(t) if super::super::query_exec::table_query_is_storage_free(t) => {
                return Ok(())
            }
            Q::Table(t) => {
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
            Q::RankOf(_) | Q::ApproxRankOf(_) | Q::RankRange(_) | Q::Join(_) | Q::Ask { .. } => {
                (Action::Select, Resource::Database)
            }
            Q::QueueSelect(q) => return auth.queue("queue:peek", &q.queue),
            Q::QueueCommand(cmd) => {
                use QueueCommand as QC;
                let (queue, verb) = match cmd {
                    QC::Push { queue, .. } | QC::PushBatch { queue, .. } => {
                        (queue.as_str(), "queue:enqueue")
                    }
                    QC::Pop { queue, .. }
                    | QC::GroupRead { queue, .. }
                    | QC::Claim { queue, .. }
                    | QC::GroupCreate { queue, .. } => (queue.as_str(), "queue:read"),
                    QC::Peek { queue, .. } | QC::Len { queue } | QC::Pending { queue, .. } => {
                        (queue.as_str(), "queue:peek")
                    }
                    QC::Ack { queue, .. }
                    | QC::AckBatch { queue, .. }
                    | QC::Extend { queue, .. }
                    | QC::GroupSeek { queue, .. } => (queue.as_str(), "queue:ack"),
                    QC::Nack {
                        queue, delay_ms, ..
                    } => (
                        queue.as_str(),
                        if delay_ms.is_some() {
                            "queue:retry"
                        } else {
                            "queue:nack"
                        },
                    ),
                    QC::Purge { queue } => (queue.as_str(), "queue:purge"),
                    QC::Move { source, .. } => (source.as_str(), "queue:dlq:move"),
                };
                if let QC::Move { destination, .. } = cmd {
                    auth.queue("queue:enqueue", destination)?;
                }
                return auth.queue(verb, queue);
            }
            Q::StreamCommand(cmd) => {
                use StreamCommand as SC;
                let (stream, min_role, verb) = match cmd {
                    SC::Read {
                        stream,
                        group: None,
                        auto_commit: false,
                        ..
                    }
                    | SC::GetOffset { stream, .. }
                    | SC::Len { stream, .. } => (stream.as_str(), Role::Read, "select"),
                    SC::Trim { stream, .. } => (stream.as_str(), Role::Write, "delete"),
                    SC::Append { stream, .. }
                    | SC::AppendBatch { stream, .. }
                    | SC::Read { stream, .. }
                    | SC::CommitOffset { stream, .. }
                    | SC::Seek { stream, .. }
                    | SC::GroupCreate { stream, .. }
                    | SC::GroupDrop { stream, .. } => (stream.as_str(), Role::Write, "insert"),
                };
                return auth.ddl(verb, "collection", stream, min_role);
            }
            Q::Graph(g) => {
                auth.graph("graph:traverse")?;
                if auth_store.iam_authorization_enabled() {
                    self.check_graph_property_projection_privilege(
                        &auth_store,
                        &principal_id,
                        role,
                        tenant.as_deref(),
                        g,
                    )?;
                }
                return Ok(());
            }
            Q::Path(_) => return auth.graph("graph:traverse"),
            Q::GraphCommand(cmd) => {
                use GraphCommand as GC;
                let verb = match cmd {
                    GC::Properties { .. } => "graph:read",
                    GC::Neighborhood { .. } | GC::Traverse { .. } | GC::ShortestPath { .. } => {
                        "graph:traverse"
                    }
                    GC::Centrality { .. }
                    | GC::Community { .. }
                    | GC::Components { .. }
                    | GC::Cycles { .. }
                    | GC::Clustering
                    | GC::TopologicalSort => "graph:algorithm:run",
                };
                return auth.graph(verb);
            }
            Q::Vector(v) => {
                if auth_store.iam_authorization_enabled() {
                    auth.vector(&v.collection)?;
                    self.check_table_like_column_projection_privilege(
                        &auth_store,
                        &principal_id,
                        role,
                        tenant.as_deref(),
                        &v.collection,
                        &["content".to_string()],
                    )?;
                }
                return Ok(());
            }
            Q::SearchCommand(cmd) => {
                if let Some((col, column)) = spatial_target(cmd) {
                    self.check_spatial_search(col, column)
                        .map_err(gate_reason)?;
                    return if auth_store.iam_authorization_enabled() {
                        Ok(())
                    } else {
                        auth_store
                            .check_grant(&ctx, Action::Select, &Resource::table_from_name(col))
                            .map_err(|e| e.to_string())
                    };
                }
                if auth_store.iam_authorization_enabled() {
                    if let SearchCommand::Similar { collection, .. }
                    | SearchCommand::Hybrid { collection, .. } = cmd
                    {
                        auth.vector(collection)?;
                    }
                }
                return Ok(());
            }
            Q::Hybrid(h) => {
                self.check_query_privilege(&h.structured)?;
                if auth_store.iam_authorization_enabled() {
                    auth.vector(&h.vector.collection)?;
                }
                return Ok(());
            }
            Q::Insert(i) => {
                self.check_upsert_privilege(i, auth_store.iam_authorization_enabled())?;
                (Action::Insert, Resource::table_from_name(&i.table))
            }
            Q::Update(u) => (Action::Update, Resource::table_from_name(&u.table)),
            Q::Delete(d) => (Action::Delete, Resource::table_from_name(&d.table)),
            Q::Grant(_) | Q::Revoke(_) | Q::AlterUser(_) | Q::CreateUser(_) => {
                return admin_only("ACL/auth DDL")
            }
            Q::CreateIamPolicy { id, .. } => return auth.policy("policy:put", id),
            Q::DropIamPolicy { id } => return auth.policy("policy:drop", id),
            Q::AttachPolicy { policy_id, .. } => return auth.policy("policy:attach", policy_id),
            Q::DetachPolicy { policy_id, .. } => return auth.policy("policy:detach", policy_id),
            Q::ShowPolicies { filter }
                if role == Role::Admin
                    || matches!(filter, Some(PolicyPrincipalRef::User(u)) if is_caller(u)) =>
            {
                return Ok(())
            }
            Q::ShowEffectivePermissions { user, .. } if role == Role::Admin || is_caller(user) => {
                return Ok(())
            }
            Q::ShowPolicies { .. }
            | Q::ShowEffectivePermissions { .. }
            | Q::SimulatePolicy { .. }
            | Q::LintPolicy { .. } => return auth.policy("policy:simulate", "*"),
            Q::MigratePolicyMode { dry_run, .. } => {
                let act = if *dry_run {
                    "policy:simulate"
                } else {
                    "policy:put"
                };
                return auth.policy(act, "*");
            }
            Q::DropTable(q) => return auth.ddl_col("drop", &q.name),
            Q::DropGraph(q) => return auth.ddl_col("drop", &q.name),
            Q::DropVector(q) => return auth.ddl_col("drop", &q.name),
            Q::DropDocument(q) => return auth.ddl_col("drop", &q.name),
            Q::DropKv(q) => return auth.ddl_col("drop", &q.name),
            Q::DropCollection(q) => return auth.ddl_col("drop", &q.name),
            Q::Truncate(q) => return auth.ddl_col("truncate", &q.name),
            Q::CreateTable(q) => return auth.ddl_col("create", &q.name),
            Q::CreateCollection(q) => return auth.ddl_col("create", &q.name),
            Q::CreateVector(q) => return auth.ddl_col("create", &q.name),
            Q::AlterTable(q) => return auth.ddl_col("alter", &q.name),
            Q::CreateIndex(q) => return auth.ddl_col("create", &q.table),
            Q::DropIndex(q) => return auth.ddl_col("drop", &q.table),
            Q::CreateSchema(q) => return auth.schema_admin(&q.name),
            Q::DropSchema(q) => return auth.schema_admin(&q.name),
            Q::CreateSequence(q) => return auth.ddl_col("create", &q.name),
            Q::DropSequence(q) => return auth.ddl_col("drop", &q.name),
            Q::CreateView(q) => {
                if q.materialized {
                    let body = self
                        .rewrite_view_refs((*q.query).clone())
                        .map_err(|e| e.to_string())?;
                    self.check_query_privilege(&body)?;
                }
                return auth.ddl_col("create", &q.name);
            }
            Q::DropView(q) => return auth.ddl_col("drop", &q.name),
            Q::RefreshMaterializedView(q) => return auth.ddl_col("alter", &q.name),
            Q::CreatePolicy(q) => return auth.ddl_col("create", &q.table),
            Q::DropPolicy(q) => return auth.ddl_col("drop", &q.table),
            Q::CreateServer(_) | Q::DropServer(_) if !caller_is_platform_admin() => {
                return Err(format!(
                    "principal=`{username}` role=`{role:?}` cannot create or drop a foreign server: only a platform administrator can"
                ));
            }
            Q::CreateServer(q) => return auth.schema_admin(&q.name),
            Q::DropServer(q) => return auth.schema_admin(&q.name),
            Q::CreateForeignTable(q) => return auth.schema_write(&q.name),
            Q::DropForeignTable(q) => return auth.schema_write(&q.name),
            Q::CreateTimeSeries(q) => return auth.ddl_col("create", &q.name),
            Q::CreateMetric(q) => return auth.ddl_col("create", &q.path),
            Q::AlterMetric(q) => return auth.ddl_col("alter", &q.path),
            Q::CreateSlo(q) => return auth.ddl_col("create", &q.path),
            Q::DropTimeSeries(q) => return auth.ddl_col("drop", &q.name),
            Q::CreateQueue(q) => {
                let exists = self.db().store().get_collection(&q.name).is_some();
                if let Some(dlq) = q.dlq.as_ref().filter(|_| !exists) {
                    auth.dlq(dlq)?;
                }
                return auth.ddl_col("create", &q.name);
            }
            Q::AlterQueue(q) => {
                if let Some(dlq) = &q.dlq {
                    auth.dlq(dlq)?;
                }
                return auth.ddl_col("alter", &q.name);
            }
            Q::DropQueue(q) => return auth.ddl_col("drop", &q.name),
            Q::CreateStream(s) => return auth.ddl_col("create", &s.name),
            Q::AlterStream(s) => return auth.ddl_col("alter", &s.name),
            Q::DropStream(s) => return auth.ddl_col("drop", &s.name),
            Q::CreateTree(q) => return auth.ddl_col("create", &q.collection),
            Q::DropTree(q) => return auth.ddl_col("drop", &q.collection),
            Q::CreateMigration(q) => return auth.schema_write(&q.name),
            Q::ApplyMigration(_) | Q::RollbackMigration(_) => {
                return admin_only("APPLY/ROLLBACK MIGRATION")
            }
            Q::ExplainMigration(_) => {
                return check_system_catalog_access(
                    crate::application::migration_collections::MIGRATIONS,
                    false,
                );
            }
            Q::Explain(e) => return self.check_query_privilege(&e.inner),
            Q::ExplainAlter(e) => (Action::Select, Resource::table_from_name(&e.target.name)),
            Q::Scrub { .. }
            | Q::MaintenanceCommand { .. }
            | Q::EventsBackfill { .. }
            | Q::ForkStore { .. }
            | Q::PromoteFork { .. }
            | Q::DropFork { .. } => {
                return require_role_tier(&username, role, Role::Admin, statement_family(expr))
            }
            Q::CreateVcsRef { .. } | Q::DropVcsRef { .. } => {
                return require_role_tier(&username, role, Role::Write, statement_family(expr))
            }
            Q::TreeCommand(cmd) => {
                let (act, col) = match cmd {
                    TreeCommand::Insert { collection, .. } => (PolicyAction::Insert, collection),
                    TreeCommand::Move { collection, .. }
                    | TreeCommand::Rebalance { collection, .. } => {
                        (PolicyAction::Update, collection)
                    }
                    TreeCommand::Delete { collection, .. } => (PolicyAction::Delete, collection),
                    TreeCommand::Validate { collection, .. } => (PolicyAction::Select, collection),
                };
                return self
                    .check_collection_privilege(act, col)
                    .map_err(|e| match e {
                        RedDBError::Query(m) => m,
                        other => other.to_string(),
                    });
            }
            Q::ProbabilisticCommand(cmd) => {
                use ProbabilisticCommand as P;
                let (act, name, sources): (Action, &String, &[String]) = match cmd {
                    P::CreateHll { name, .. }
                    | P::CreateSketch { name, .. }
                    | P::CreateFilter { name, .. } => return auth.ddl_col("create", name),
                    P::DropHll { name, .. }
                    | P::DropSketch { name, .. }
                    | P::DropFilter { name, .. } => return auth.ddl_col("drop", name),
                    P::HllCount { names } => {
                        for name in names {
                            auth.keyed(&ctx, Action::Select, name, None, true)?;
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
                if act != Action::Select {
                    require_role_tier(
                        &username,
                        role,
                        Role::Write,
                        "probabilistic structure command",
                    )?;
                }
                for src in sources {
                    auth.keyed(&ctx, Action::Select, src, None, true)?;
                }
                return auth.keyed(&ctx, act, name, None, true);
            }
            Q::KvCommand(cmd) => {
                use KvCommand as K;
                if matches!(
                    cmd,
                    K::Put { .. } | K::InvalidateTags { .. } | K::Rotate { .. }
                ) {
                    require_role_tier(&username, role, Role::Write, "KV command")?;
                }
                let (act, col) = match cmd {
                    K::Reveal { .. } | K::Rotate { .. } | K::History { .. } | K::Purge { .. } => {
                        return Ok(())
                    }
                    K::Put { model, .. }
                    | K::Get { model, .. }
                    | K::List { model, .. }
                    | K::Watch { model, .. }
                    | K::Delete { model, .. }
                    | K::Incr { model, .. }
                    | K::Cas { model, .. }
                        if *model == CollectionModel::VAULT =>
                    {
                        return Ok(())
                    }
                    K::Get { collection, .. }
                    | K::List { collection, .. }
                    | K::Watch { collection, .. } => (Action::Select, collection),
                    K::Put { collection, .. } => (Action::Insert, collection),
                    K::Incr { collection, .. } | K::Cas { collection, .. } => {
                        (Action::Update, collection)
                    }
                    K::Delete { collection, .. } | K::InvalidateTags { collection, .. } => {
                        (Action::Delete, collection)
                    }
                };
                if matches!(
                    cmd,
                    K::Put {
                        if_not_exists: false,
                        ..
                    }
                ) {
                    auth.keyed(&ctx, Action::Update, col, None, false)?;
                }
                return auth.keyed(&ctx, act, col, None, act == Action::Select);
            }
            Q::ConfigCommand(cmd) => {
                use ConfigCommand as C;
                if matches!(cmd, C::Put { .. } | C::Rotate { .. }) {
                    require_role_tier(&username, role, Role::Write, "config command")?;
                }
                let (act, col, key) = match cmd {
                    C::Get { collection, key }
                    | C::Resolve { collection, key }
                    | C::History { collection, key }
                    | C::Watch {
                        collection, key, ..
                    } => (Action::Select, collection, Some(key)),
                    C::List { collection, .. } => (Action::Select, collection, None),
                    C::Put { collection, .. } => (Action::Insert, collection, None),
                    C::Rotate { collection, .. } => (Action::Update, collection, None),
                    C::Delete { collection, .. } => (Action::Delete, collection, None),
                    C::InvalidVolatileOperation { .. } => return Ok(()),
                };
                if is_red_config_name(col) {
                    return Ok(());
                }
                if matches!(cmd, C::Put { .. }) {
                    auth.keyed(&ctx, Action::Update, col, None, false)?;
                }
                return auth.keyed(
                    &ctx,
                    act,
                    col,
                    key.map(|k| ("config:read", config_entry_resource(col, k))),
                    key.is_some(),
                );
            }
            Q::EventsBackfillStatus { .. }
            | Q::ShowTenant
            | Q::TransactionControl { .. }
            | Q::SetConfig { .. }
            | Q::ShowConfig { .. }
            | Q::SetSecret { .. }
            | Q::DeleteSecret { .. }
            | Q::ShowSecrets { .. }
            | Q::SetKv { .. }
            | Q::DeleteKv { .. }
            | Q::SetTenant { .. }
            | Q::CopyFrom { .. }
            | Q::VcsCommand { .. } => return Ok(()),
        };

        let mut nested_tables = Vec::new();
        collect_nested_read_tables(expr, &mut nested_tables);
        for table in nested_tables {
            let nested = Resource::table_from_name(&table);
            if auth_store.iam_authorization_enabled() {
                auth.check_iam_legacy(Action::Select, &nested)?;
            } else {
                auth_store
                    .check_grant(&ctx, Action::Select, &nested)
                    .map_err(|e| e.to_string())?;
            }
        }
        if matches!(expr, Q::Table(t) if t.table.starts_with("__subq_")) {
            return Ok(());
        }
        if !auth_store.iam_authorization_enabled() {
            return auth_store
                .check_grant(&ctx, action, &resource)
                .map_err(|e| e.to_string());
        }
        let (iam_action, iam_ctx) = auth.check_iam_legacy(action, &resource)?;
        if let Q::Table(table) = expr {
            self.check_table_column_projection_privilege(
                &auth_store,
                &principal_id,
                &iam_ctx,
                table,
            )?;
        }
        self.check_write_read_columns(expr).map_err(gate_reason)?;
        if let Q::Update(update) = expr {
            let columns = update_set_target_columns(update);
            if !columns.is_empty() {
                let req = column_access_request_for_table_update(&update.table, columns);
                auth.check_cols(iam_action, req, &iam_ctx)?;
                self.check_update_fields(update).map_err(gate_reason)?;
            }
            if let Some(columns) = update_returning_columns_for_policy(self, update) {
                let req = column_access_request_for_table_select(&update.table, columns);
                auth.check_cols("select", req, &iam_ctx)?;
            }
        }
        Ok(())
    }

    fn check_upsert_privilege(&self, insert: &InsertQuery, iam: bool) -> Result<(), String> {
        let Some(update) = update_of_upsert(insert) else {
            return Ok(());
        };
        self.check_statement_privilege(&QueryExpr::Update(update))?;
        let Some(returning) = insert.returning.as_ref().filter(|_| iam) else {
            return Ok(());
        };
        let columns = returning
            .iter()
            .filter_map(|item| match item {
                reddb_rql::ast::ReturningItem::Column(c) => Some(c.clone()),
                reddb_rql::ast::ReturningItem::All => None,
            })
            .collect();
        self.check_insert_conflict_select_columns(&insert.table, columns)
            .map_err(|e| e.to_string())
    }

    pub(crate) fn check_table_column_projection_privilege(
        &self,
        auth_store: &Arc<AuthStore>,
        principal: &UserId,
        ctx: &EvalContext,
        table: &TableQuery,
    ) -> Result<(), String> {
        let mut cols: BTreeSet<String> = requested_table_columns_for_policy(table)
            .into_iter()
            .collect();
        if cols.is_empty() {
            return Ok(());
        }
        let whole = cols.take("*");
        self.check_denied_columns(&table.table, table.alias.as_deref(), &cols, false, &[])
            .map_err(gate_reason)?;
        cols.extend(whole);

        let req = crate::auth::ColumnAccessRequest::select(table.table.clone(), cols);
        let out = auth_store.check_column_projection_authz(principal, &req, ctx);
        if out.allowed() {
            return Ok(());
        }
        crate::bail_if!(
            !is_allow(&out.table_decision),
            iam_denied(
                principal,
                "select",
                &out.table_resource.kind,
                &out.table_resource.name
            )
        );
        match out
            .first_denied_column()
            .filter(|d| d.effective == crate::auth::ColumnDecisionEffect::Denied)
        {
            Some(d) => Err(iam_denied(
                principal,
                "select",
                &d.resource.kind,
                &d.resource.name,
            )),
            None => Ok(()),
        }
    }

    pub(crate) fn check_graph_property_projection_privilege(
        &self,
        auth_store: &Arc<AuthStore>,
        principal: &UserId,
        role: Role,
        tenant: Option<&str>,
        query: &reddb_rql::ast::GraphQuery,
    ) -> Result<(), String> {
        let read = graph_query_properties(query);
        let db = self.inner.db.snapshot();
        let graphs = db.store().list_collections().into_iter().filter(|n| {
            db.collection_contract_arc(n)
                .is_some_and(|c| c.declared_model.is_graph())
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
        auth_store: &Arc<AuthStore>,
        principal: &UserId,
        role: Role,
        tenant: Option<&str>,
        table: &str,
        columns: &[String],
    ) -> Result<(), String> {
        let ctx = runtime_iam_context(role, principal, tenant);
        let req =
            crate::auth::ColumnAccessRequest::select(table.to_string(), columns.iter().cloned());
        let out = auth_store.check_column_projection_authz(principal, &req, &ctx);
        if out.allowed() {
            return Ok(());
        }
        let denied = out
            .first_denied_column()
            .map(|d| d.resource.name.clone())
            .unwrap_or_else(|| format!("{table}.<unknown>"));
        Err(iam_denied(principal, "select", "column", &denied))
    }

    pub(crate) fn check_policy_management_privilege(
        &self,
        auth_store: &Arc<AuthStore>,
        principal: &UserId,
        role: Role,
        tenant: Option<&str>,
        action: &str,
        resource_kind: &str,
        resource_name: &str,
    ) -> Result<(), String> {
        if !auth_store.iam_authorization_enabled() {
            return if role == Role::Admin {
                Ok(())
            } else {
                Err(format!(
                    "principal=`{principal}` role=`{role:?}` cannot issue ACL/auth DDL"
                ))
            };
        }
        if resource_kind == "policy"
            && matches!(
                action,
                "policy:put" | "policy:drop" | "policy:attach" | "policy:detach"
            )
            && self
                .inner
                .config_registry
                .get_active(resource_name)
                .is_some_and(|e| {
                    e.managed
                        && e.resource_type == crate::auth::managed_policy::RESOURCE_TYPE_POLICY
                })
        {
            return Ok(());
        }
        check_iam_res(
            auth_store,
            principal,
            role,
            tenant,
            action,
            resource_kind,
            resource_name,
        )
    }

    pub(crate) fn check_managed_config_write_for_set_config(&self, key: &str) -> RedDBResult<()> {
        let Some(auth) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let (u, role) = current_auth_identity().unwrap_or_else(|| ("anonymous".into(), Role::Read));
        let (tenant, principal) = (current_tenant(), caller_account(&u));
        let ctx = runtime_iam_context(role, &principal, tenant.as_deref());
        let gate = ManagedConfigGate::new(self.inner.config_registry.as_ref());
        match gate.check_red_config_write(&auth, &principal, &ctx, key) {
            ManagedConfigDecision::PassThrough { .. } | ManagedConfigDecision::Allow { .. } => {
                Ok(())
            }
            ManagedConfigDecision::Deny { reason, .. } => Err(crate::err!(
                Query,
                "permission denied: managed config mutation blocked for `{key}`: {reason}"
            )),
        }
    }

    pub(crate) fn check_secret_write_privilege(
        &self,
        auth_store: &Arc<AuthStore>,
        key: &str,
    ) -> RedDBResult<()> {
        let Some((u, role)) = current_auth_identity() else {
            return check_login("write a secret");
        };
        let (t, p) = (current_tenant(), caller_account(&u));
        check_iam_res(
            auth_store,
            &p,
            role,
            t.as_deref(),
            "secret:write",
            "secret",
            key,
        )
        .map_err(perm_denied)
    }

    pub(crate) fn check_config_write_privilege(&self, key: &str) -> RedDBResult<()> {
        self.check_config_write_privilege_on(key, key)
    }

    pub(crate) fn check_config_write_privilege_on(
        &self,
        key: &str,
        iam_resource: &str,
    ) -> RedDBResult<()> {
        crate::bail_if!(
            key == super::super::function_catalog::REGISTRY_KEY,
            RedDBError::query("function catalog is managed through CREATE/ALTER/DROP FUNCTION")
        );
        super::super::engine_config_keys::check_engine_config_write(key)?;
        let Some(auth) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let Some((u, role)) = current_auth_identity() else {
            crate::bail_if!(
                anonymous_request_active(),
                Query,
                "permission denied: an anonymous caller cannot write config key `{key}`; authenticate first"
            );
            return Ok(());
        };
        let lowered = key.to_ascii_lowercase();
        const ADMIN_PREFIXES: &[&str] = &[
            "auth.",
            "ai.",
            "backup.",
            "wal.",
            "secret.",
            "iam.",
            "acl.",
            "policy.",
            "replication.",
            "routing.",
            "grpc.",
            "redwire.",
            "logging.",
            "durability.",
            "storage.time_series.max_series_per_collection",
        ];
        let admin_only = ADMIN_PREFIXES
            .iter()
            .any(|p| lowered.starts_with(p) || lowered == p.trim_end_matches('.'));
        crate::bail_if!(
            credential_tenant().is_some()
                && (admin_only || super::super::engine_config_keys::is_server_setting(key)),
            Query,
            "permission denied: config key `{key}` applies to every tenant; only an administrator without a tenant can write it"
        );
        if auth.iam_authorization_enabled() {
            let (t, p) = (current_tenant(), caller_account(&u));
            return check_iam_res(
                &auth,
                &p,
                role,
                t.as_deref(),
                "config:write",
                "config",
                iam_resource,
            )
            .map_err(perm_denied);
        }
        if if admin_only {
            role.can_admin()
        } else {
            role.can_write()
        } {
            Ok(())
        } else {
            Err(crate::err!(
                Query,
                "permission denied: principal=`{u}` role=`{role:?}` cannot SET CONFIG `{key}`"
            ))
        }
    }

    pub(crate) fn check_config_read_privilege(&self) -> RedDBResult<()> {
        let Some(auth) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        if !auth.iam_authorization_enabled() {
            return Ok(());
        }
        let Some((u, role)) = current_auth_identity() else {
            return Ok(());
        };
        let (t, p) = (current_tenant(), caller_account(&u));
        check_iam_res(&auth, &p, role, t.as_deref(), "config:read", "config", "*")
            .map_err(perm_denied)
    }

    pub(crate) fn check_vcs_command_privilege(
        &self,
        command: &super::super::vcs_command::RuntimeVcsCommand,
    ) -> RedDBResult<()> {
        use super::super::vcs_command::RuntimeVcsCommand as V;
        if self.inner.auth_store.read().is_none() {
            return Ok(());
        }
        self.check_version_control_scope()?;
        let Some((u, role)) = current_auth_identity() else {
            return Ok(());
        };
        let (verb, allowed) = match command {
            V::Reset { .. } => ("RESET", role.can_admin()),
            V::Checkpoint { .. } => ("CHECKPOINT", role.can_write()),
            V::Checkout { .. } => ("CHECKOUT", role.can_write()),
            V::Merge { .. } => ("MERGE", role.can_write()),
            V::AbortMerge => ("MERGE ABORT", role.can_write()),
            V::CherryPick { .. } => ("CHERRY PICK", role.can_write()),
            V::Revert { .. } => ("REVERT", role.can_write()),
            V::ResolveConflict { .. } => ("RESOLVE CONFLICT", role.can_write()),
        };
        if allowed {
            Ok(())
        } else {
            Err(crate::err!(
                Query,
                "permission denied: principal=`{u}` role=`{role:?}` cannot issue {verb}"
            ))
        }
    }

    pub(crate) fn check_version_control_scope(&self) -> RedDBResult<()> {
        check_login("use version control")?;
        crate::bail_if!(
            self.inner.auth_store.read().is_some() && credential_tenant().is_some(),
            RedDBError::query("permission denied: version control works on the rows of every tenant; only a user without a tenant can use it")
        );
        Ok(())
    }

    pub(crate) fn check_server_administrator(&self, what: &str) -> RedDBResult<()> {
        if self.inner.auth_store.read().is_none() || caller_is_platform_admin() {
            return Ok(());
        }
        Err(crate::err!(
            Query,
            "permission denied: only an administrator without a tenant can {what}"
        ))
    }

    pub(crate) fn check_copy_from_privilege(&self, table: &str) -> RedDBResult<()> {
        if self.inner.auth_store.read().is_none() || caller_is_platform_admin() {
            return Ok(());
        }
        Err(crate::err!(Query, "permission denied: cannot COPY `{table}` FROM a server file; only an administrator without a tenant can"))
    }

    pub(crate) fn check_set_tenant_privilege(&self, target: Option<&str>) -> RedDBResult<()> {
        self.check_scope_tenant_privilege(target)
    }

    pub(crate) fn check_scope_override_privilege(&self, scope: &ScopeOverride) -> RedDBResult<()> {
        use crate::runtime::within_clause::FieldOverride as FO;
        match &scope.tenant {
            FO::Set(target) => self.check_scope_tenant_privilege(Some(target))?,
            FO::Clear => self.check_scope_tenant_privilege(None)?,
            FO::Inherit => {}
        }
        let Some((_, role)) = current_auth_identity() else {
            if matches!(scope.user, FO::Set(_)) || matches!(scope.role, FO::Set(_)) {
                check_named_scope_without_login()?;
            }
            return Ok(());
        };
        let Some(p) = current_auth_principal() else {
            return Ok(());
        };
        let user_changes = match &scope.user {
            FO::Inherit => false,
            FO::Set(u) => u != &p.username,
            FO::Clear => true,
        };
        let role_changes = match &scope.role {
            FO::Inherit => false,
            FO::Set(c) => Role::from_str(c).is_none_or(|c| c != role),
            FO::Clear => true,
        };
        if !user_changes && !role_changes {
            return Ok(());
        }
        crate::bail_if!(
            p.tenant.is_some(),
            Query,
            "permission denied: principal=`{p}` cannot override credential user or role"
        );
        let Some(auth) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let target = match &scope.user {
            FO::Set(u) => u.as_str(),
            _ => p.username.as_str(),
        };
        check_iam_res(
            &auth,
            &p,
            role,
            p.tenant.as_deref(),
            "identity:assume",
            "user",
            target,
        )
        .map_err(perm_denied)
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
        let Some(p) = current_auth_principal() else {
            return Ok(());
        };
        if let Some(own) = p.tenant.as_deref() {
            if target == Some(own) {
                return Ok(());
            }
            crate::bail!(
                Query,
                "permission denied: principal=`{p}` role=`{role:?}` is scoped to tenant `{own}` and cannot switch tenant"
            );
        }
        let Some(auth) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        check_iam_res(
            &auth,
            &p,
            role,
            None,
            "tenant:assume",
            "tenant",
            target.unwrap_or("platform"),
        )
        .map_err(perm_denied)
    }

    pub(crate) fn check_kv_write_privilege(
        &self,
        auth_store: &Arc<AuthStore>,
        key: &str,
    ) -> RedDBResult<()> {
        let Some((u, role)) = current_auth_identity() else {
            return Ok(());
        };
        let (t, p) = (current_tenant(), caller_account(&u));
        check_iam_res(auth_store, &p, role, t.as_deref(), "kv:write", "kv", key)
            .map_err(perm_denied)
    }

    pub(crate) fn check_queue_op_privilege(
        &self,
        auth_store: &Arc<AuthStore>,
        principal: &UserId,
        role: Role,
        tenant: Option<&str>,
        action: &str,
        queue: &str,
    ) -> Result<(), String> {
        if !auth_store.iam_authorization_enabled() {
            return if auth_store.role_permits(role, action) {
                Ok(())
            } else {
                Err(format!(
                    "principal=`{principal}` role=`{role:?}` cannot use `{action}` on queue `{queue}`"
                ))
            };
        }
        check_iam_res(auth_store, principal, role, tenant, action, "queue", queue)
    }

    fn check_dead_letter_queue(
        &self,
        auth: &Arc<AuthStore>,
        p: &UserId,
        role: Role,
        tenant: Option<&str>,
        user: &str,
        queue: &str,
    ) -> Result<(), String> {
        self.check_queue_op_privilege(auth, p, role, tenant, "queue:enqueue", queue)?;
        if self.db().store().get_collection(queue).is_some() {
            return Ok(());
        }
        self.check_ddl_collection_privilege(auth, p, role, tenant, user, "create", queue)
    }

    pub(crate) fn check_graph_op_privilege(
        &self,
        auth_store: &Arc<AuthStore>,
        principal: &UserId,
        role: Role,
        tenant: Option<&str>,
        action: &str,
    ) -> Result<(), String> {
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }
        check_iam_res(auth_store, principal, role, tenant, action, "graph", "*")
    }

    pub(crate) fn check_vector_op_privilege(
        &self,
        auth_store: &Arc<AuthStore>,
        principal: &UserId,
        role: Role,
        tenant: Option<&str>,
        action: &str,
        collection: &str,
    ) -> Result<(), String> {
        if !auth_store.iam_authorization_enabled() {
            return Ok(());
        }
        check_iam_res(
            auth_store, principal, role, tenant, action, "vector", collection,
        )
    }

    pub(crate) fn check_ddl_collection_privilege(
        &self,
        auth_store: &Arc<AuthStore>,
        principal: &UserId,
        role: Role,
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
            Role::Write,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn check_ddl_object_privilege(
        &self,
        auth_store: &Arc<AuthStore>,
        principal: &UserId,
        role: Role,
        tenant: Option<&str>,
        username: &str,
        action: &str,
        resource_kind: &str,
        resource_name: &str,
        min_role: Role,
    ) -> Result<(), String> {
        let audit = |st| {
            self.inner.audit_log.record(
                action,
                username,
                resource_name,
                st,
                crate::json::Value::Null,
            );
        };
        if role < min_role {
            audit("denied");
            return Err(format!(
                "principal=`{username}` role=`{role:?}` cannot issue DDL action=`{action}` resource=`{resource_kind}:{resource_name}`"
            ));
        }
        if !auth_store.iam_authorization_enabled() {
            audit("ok");
            return Ok(());
        }
        let res = scoped_res(resource_kind, resource_name, tenant);
        let ctx = runtime_iam_context(role, principal, tenant);
        if auth_store.check_policy_authz_with_role(principal, action, &res, &ctx, role) {
            audit("ok");
            Ok(())
        } else {
            audit("denied");
            Err(iam_denied(username, action, resource_kind, resource_name))
        }
    }
}

#[cfg(test)]
mod test_support {
    pub(super) use super::*;
    pub(super) use crate::auth::enforcement_mode::PolicyEnforcementMode;
    pub(super) use crate::auth::store::PrincipalRef;
    pub(super) use crate::auth::AuthConfig;
    pub(super) use crate::runtime::execution_context::{
        with_snapshot_bundle, RequestPeer, SnapshotBundle,
    };

    pub(super) const ALL: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;

    pub(super) fn except(actions: &str, resources: &str) -> String {
        format!(r#"{ALL},{{"effect":"deny","actions":[{actions}],"resources":[{resources}]}}"#)
    }

    pub(super) fn bundle(tenant: Option<&str>, user: &str, role: Role) -> SnapshotBundle {
        SnapshotBundle {
            auth: Some((user.to_string(), role)),
            auth_principal: Some(UserId::from_parts(tenant, user)),
            tenant: tenant.map(str::to_string),
            peer: RequestPeer::Unknown,
            ..Default::default()
        }
    }

    pub(super) struct Env {
        pub(super) rt: RedDBRuntime,
        pub(super) auth: Arc<AuthStore>,
    }

    impl Env {
        pub(super) fn new(policy_only: bool) -> Self {
            Self::seeded(policy_only, &[])
        }
        pub(super) fn from_rt(rt: RedDBRuntime, policy_only: bool) -> Self {
            let auth = Arc::new(AuthStore::new(AuthConfig {
                enabled: true,
                require_auth: true,
                ..AuthConfig::default()
            }));
            if policy_only {
                auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
            }
            rt.set_auth_store(Arc::clone(&auth));
            Self { rt, auth }
        }
        pub(super) fn seeded(policy_only: bool, sqls: &[&str]) -> Self {
            let rt = RedDBRuntime::mem();
            for s in sqls {
                rt.exec(s);
            }
            Self::from_rt(rt, policy_only)
        }
        pub(super) fn policy(&self, tenant: Option<&str>, user: &str, stmts: &str) {
            let id = format!("p_{user}");
            let json = format!(r#"{{"id":"{id}","version":1,"statements":[{stmts}]}}"#);
            self.auth
                .put_policy(Policy::from_json_str(&json).expect("policy"))
                .expect("put");
            self.auth
                .attach_policy(PrincipalRef::User(UserId::from_parts(tenant, user)), &id)
                .expect("attach");
        }
        pub(super) fn user(
            &self,
            tenant: Option<&str>,
            user: &str,
            role: Role,
            stmts: Option<&str>,
        ) {
            self.auth
                .create_user_in_tenant(tenant, user, "pw", role)
                .expect("user");
            if let Some(s) = stmts {
                self.policy(tenant, user, s);
            }
        }
        pub(super) fn writer(&self, user: &str, stmts: &str) {
            self.user(None, user, Role::Write, Some(stmts));
        }
        pub(super) fn with<R>(
            &self,
            t: Option<&str>,
            u: &str,
            r: Role,
            f: impl FnOnce() -> R,
        ) -> R {
            with_snapshot_bundle(&bundle(t, u, r), f)
        }
        pub(super) fn run(
            &self,
            t: Option<&str>,
            u: &str,
            r: Role,
            sql: &str,
        ) -> Result<String, String> {
            self.with(t, u, r, || self.rt.execute_query(sql))
                .map(|res| format!("{:?}", res.result))
                .map_err(|e| e.to_string())
        }
        pub(super) fn wt(&self, t: Option<&str>, u: &str, sql: &str) -> Result<String, String> {
            self.run(t, u, Role::Write, sql)
        }
        pub(super) fn w(&self, u: &str, sql: &str) -> Result<String, String> {
            self.wt(None, u, sql)
        }
        pub(super) fn ok(&self, u: &str, sql: &str) -> String {
            self.w(u, sql).unwrap_or_else(|e| panic!("{u}: {sql}: {e}"))
        }
        pub(super) fn err(&self, u: &str, sql: &str) -> String {
            self.w(u, sql).expect_err(sql)
        }
    }
}

#[cfg(test)]
mod collection_boundary_tests {
    use super::test_support::*;
    use crate::application::ports::RuntimeEntityPort;

    #[test]
    fn system_collection_alias_cannot_bypass_prefix_deny() {
        let e = Env::new(false);
        let p = r#"{"effect":"allow","actions":["select"],"resources":["collection:*","table:*"]},{"effect":"deny","actions":["select"],"resources":["collection:red.*","table:red.*"]}"#;
        e.user(None, "reader", Role::Read, Some(p));
        e.with(None, "reader", Role::Read, || {
            assert!(e.rt.scan_collection("red.config", None, 10).is_err());
            assert!(e.rt.scan_collection("red_config", None, 10).is_err());
            assert!(e
                .rt
                .check_query_privilege(&QueryExpr::Table(TableQuery::new("red_config")))
                .is_err());
        });
    }

    #[test]
    fn shared_collection_boundary_enforces_role_and_tenant_aware_iam() {
        let e = Env::seeded(
            false,
            &[
                "CREATE TABLE secret_rows (id INT, value TEXT)",
                "INSERT INTO secret_rows (id, value) VALUES (1, 'seed')",
            ],
        );
        let p = r#"{"effect":"deny","actions":["select","insert"],"resources":["collection:tenant/acme/secret_rows"]}"#;
        e.user(Some("acme"), "alice", Role::Write, Some(p));
        e.with(Some("acme"), "alice", Role::Write, || {
            assert!(e.rt.scan_collection("secret_rows", None, 10).is_err());
            assert!(e
                .rt
                .create_rows_batch_prevalidated_columnar(
                    "secret_rows".into(),
                    Arc::new(vec!["id".into(), "value".into()]),
                    vec![vec![Value::Integer(2), Value::text("blocked")]],
                )
                .is_err());
        });
        e.with(None, "reader", Role::Read, || {
            let err =
                e.rt.create_rows_batch_prevalidated_columnar(
                    "role_floor".into(),
                    Arc::new(vec!["id".into()]),
                    vec![vec![Value::Integer(1)]],
                )
                .expect_err("read role must not bulk insert");
            assert!(err.to_string().contains("cannot insert"));
        });
        assert_eq!(
            e.rt.scan_collection("secret_rows", None, 10)
                .expect("")
                .total,
            1
        );
    }
}

#[cfg(test)]
mod b155_tests {
    use super::test_support::*;

    const CANARY: &str = "B155_PRIVATE_CANARY";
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

    fn seed(policy_only: bool) -> Env {
        Env::seeded(
            policy_only,
            &[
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
            ],
        )
    }

    fn assert_refused(e: &Env, tenant: Option<&str>, user: &str) {
        for s in VALUE_READS {
            let seen = e.ok("writer", s);
            assert!(seen.contains(CANARY), "writer: {s}: {seen}");
            if let Ok(seen) = e.wt(tenant, user, s) {
                assert!(!seen.contains(CANARY), "{user}: {s} leaked: {seen}");
            }
        }
        for s in GATED {
            let err = match e.wt(tenant, user, s) {
                Err(err) => err,
                Ok(seen) => panic!("{user}: {s} was allowed: {seen}"),
            };
            assert!(
                err.contains("denied") || err.contains("lacks"),
                "{user}: {s}: {err}"
            );
        }
    }

    #[test]
    fn b155_keyed_and_probabilistic_commands_follow_the_collection_policy() {
        let e = seed(true);
        let dc = except(
            r#""*""#,
            r#""collection:b155_kv","collection:b155_cfg","collection:b155_hll","collection:b155_sketch","collection:b155_filter""#,
        );
        let dt = except(
            r#""select","insert","update","delete""#,
            r#""table:b155_kv","table:b155_cfg","table:b155_hll","table:b155_sketch","table:b155_filter""#,
        );
        for (u, p) in [
            ("writer", ALL),
            ("deny_collection", dc.as_str()),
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
            ("deny_table", dt.as_str()),
        ] {
            e.writer(u, p);
        }
        e.user(None, "no_policy", Role::Write, None);
        e.user(Some("acme"), "outsider", Role::Write, None);

        assert_refused(&e, None, "deny_collection");
        assert_refused(&e, None, "no_policy");
        assert_refused(&e, Some("acme"), "outsider");
        for s in GATED.iter().filter(|s| !s.starts_with("DROP ")) {
            assert!(e.w("deny_table", s).is_err());
        }
        for s in VALUE_READS {
            assert!(!e.w("deny_table", s).unwrap_or_default().contains(CANARY));
        }
        let cfg_reads = [
            "GET CONFIG b155_cfg token",
            "LIST CONFIG b155_cfg",
            "SELECT KV('b155_cfg', 'token')",
        ];
        for (u, reads) in [
            ("table_reader", &VALUE_READS[..7]),
            ("collection_reader", &VALUE_READS[..7]),
            ("config_reader", &cfg_reads[..]),
        ] {
            for s in reads {
                assert!(e.ok(u, s).contains(CANARY));
            }
            assert!(e.err(u, "KV PUT b155_kv.other = 'x'").contains("denied"));
        }
        assert!(e.w("config_reader", "KV GET b155_kv.token").is_err());
        for s in ["HLL COUNT b155_hll", "KV PUT b155_kv.counter = 1"]
            .iter()
            .chain(GATED.iter().filter(|s| !s.starts_with("KV CAS")))
        {
            e.ok("writer", s);
        }
    }

    #[test]
    fn b808_a_subquery_in_any_part_needs_the_rights_on_its_table() {
        use crate::auth::privileges::GrantPrincipal;

        let sub = "(SELECT max(pin) FROM b808_secret)";
        let asks = format!("CASE WHEN {sub} > 5 THEN id ELSE 0 END");
        let reads = [
            format!("SELECT DISTINCT ON (id + {sub}) id FROM b808_open"),
            format!("SELECT DISTINCT ON ({asks}) id FROM b808_open"),
            format!("SELECT count(*) FROM b808_open GROUP BY GROUPING SETS ((id + {sub}))"),
            format!("SELECT count(*) FROM b808_open GROUP BY GROUPING SETS (({asks}), ())"),
            format!("SELECT * FROM (SELECT DISTINCT ON ({asks}) id FROM b808_open) s"),
            format!("SELECT id FROM b808_open WHERE id IN (SELECT DISTINCT ON ({asks}) id FROM b808_open)"),
            format!("SELECT id + {sub} FROM b808_open"),
            format!("SELECT id FROM b808_open WHERE id < {sub}"),
            format!("SELECT count(*) FROM b808_open GROUP BY id + {sub}"),
            format!("SELECT id FROM b808_open ORDER BY id + {sub}"),
        ];
        for policies in [false, true] {
            let e = Env::seeded(
                policies,
                &[
                    "CREATE TABLE b808_open (id INT)",
                    "INSERT INTO b808_open (id) VALUES (1), (2), (3)",
                    "CREATE TABLE b808_secret (pin INT)",
                    "INSERT INTO b808_secret (pin) VALUES (7)",
                ],
            );
            for (u, tables) in [
                ("writer", &["b808_open", "b808_secret"][..]),
                ("reader", &["b808_open"][..]),
            ] {
                if policies {
                    let res = tables
                        .iter()
                        .map(|t| format!(r#""table:{t}""#))
                        .collect::<Vec<_>>()
                        .join(",");
                    e.writer(u, &format!(r#"{{"effect":"allow","actions":["select","insert"],"resources":[{res}]}}"#));
                    continue;
                }
                e.user(None, u, Role::Write, None);
                for t in tables {
                    e.auth
                        .grant(
                            &UserId::platform("root"),
                            Role::Admin,
                            GrantPrincipal::User(UserId::platform(u)),
                            Resource::table_from_name(t),
                            vec![Action::Select, Action::Insert],
                            false,
                            None,
                        )
                        .expect("grant");
                }
            }
            e.ok("reader", "SELECT DISTINCT ON (id) id FROM b808_open");
            for sql in &reads {
                e.ok("writer", sql);
                match e.w("reader", sql) {
                    Ok(seen) => panic!("policies {policies}: {sql} was allowed: {seen}"),
                    Err(err) => assert!(
                        err.contains("denied") || err.contains("lacks"),
                        "policies {policies}: {sql}: {err}"
                    ),
                }
            }
            assert!(e
                .w(
                    "writer",
                    &format!("INSERT INTO b808_open (id) VALUES ({sub})")
                )
                .is_err());
        }
    }

    #[test]
    fn b312_rankings_and_analytics_sources_follow_the_rights_on_their_table() {
        let e = Env::new(true);
        e.writer("owner", ALL);
        e.writer(
            "limited",
            &except(r#""*""#, r#""collection:b312_hidden","table:b312_hidden""#),
        );
        for t in ["b312_hidden", "b312_open"] {
            e.rt.exec(&format!(
                "CREATE TABLE {t} (id INTEGER PRIMARY KEY, at INTEGER, score INTEGER)"
            ));
        }
        let ranking = |n: &str, t: &str| format!("CREATE RANKING {n} ON {t} (score) TOP 5");
        let source = |n: &str, t: &str| {
            format!(
                "CREATE ANALYTICS SOURCE {n} ON {t} TIME FIELD at EVENT FIELD score ACTOR FIELD id"
            )
        };
        for s in [
            ranking("r_first", "b312_hidden"),
            source("s_first", "b312_hidden"),
        ] {
            assert!(e.err("limited", &s).contains("denied"));
            e.ok("owner", &s);
        }
        for s in [
            ranking("r_open", "b312_open"),
            source("s_open", "b312_open"),
        ] {
            e.ok("limited", &s);
        }
        let all = e.ok("owner", "SHOW RANKINGS");
        assert!(all.contains("r_first") && all.contains("r_open"));
        let own = e.ok("limited", "SHOW RANKINGS");
        assert!(own.contains("r_open") && !own.contains("r_first") && !own.contains("b312_hidden"));
    }

    #[test]
    fn b339_a_put_needs_the_right_to_change_what_is_there() {
        use crate::application::entity::CreateKvInput;
        use crate::application::ports::RuntimeEntityPort;
        use crate::runtime::impl_kv::KvAtomicOps;

        let allow = |a: &str| {
            format!(
                r#"{{"effect":"allow","actions":[{a}],"resources":["collection:b339_kv","table:b339_kv"]}}"#
            )
        };
        let e = Env::new(true);
        let keeper = except(
            r#""update","delete""#,
            r#""table:b339_kv","table:b339_cfg""#,
        );
        for (u, p) in [
            ("adder", allow(r#""select","insert""#)),
            ("changer", allow(r#""select","insert","update""#)),
            ("reader", allow(r#""select""#)),
            (
                "nobody",
                r#"{"effect":"allow","actions":["select"],"resources":["collection:b339_other"]}"#
                    .into(),
            ),
            ("keeper", keeper),
            ("owner", ALL.into()),
        ] {
            e.writer(u, &p);
        }
        for s in [
            "CREATE KV b339_kv",
            "KV PUT b339_kv.old = 'first'",
            "KV PUT b339_kv.hits = 700001",
            "CREATE CONFIG b339_cfg",
            "PUT CONFIG b339_cfg mode = 'first'",
        ] {
            e.ok("owner", s);
        }
        let calls = |user: &str, key: &str| -> Vec<Result<(), String>> {
            let val = || Value::text("second");
            e.with(None, user, Role::Write, || {
                vec![
                    e.rt.execute_query(&format!("KV PUT b339_kv.{key} = 'second'"))
                        .map(drop),
                    e.rt.execute_query(&format!(
                        "INSERT INTO b339_kv KV (key, value) VALUES ('{key}', 'second')"
                    ))
                    .map(drop),
                    KvAtomicOps::new(&e.rt)
                        .set_with_tags("b339_kv", key, val(), None, &[], false)
                        .map(drop),
                    e.rt.create_kv(CreateKvInput {
                        collection: "b339_kv".into(),
                        key: key.into(),
                        value: val(),
                        metadata: Vec::new(),
                    })
                    .map(drop),
                ]
            })
            .into_iter()
            .map(|r| r.map_err(|err| err.to_string()))
            .collect()
        };
        let stored = |key: &str| e.ok("changer", &format!("KV GET b339_kv.{key}"));
        let refused = calls("adder", "old");
        for r in &refused {
            let err = r.as_ref().expect_err("adder");
            assert!(err.contains("action=`update`"), "{err}");
        }
        assert_eq!(refused, calls("adder", "new"));
        assert!(stored("old").contains("first") && !stored("new").contains("second"));
        for s in [
            "KV INCR b339_kv.hits",
            "KV INCR b339_kv.fresh",
            "KV CAS b339_kv.old EXPECT 'first' SET 'second'",
            "KV CAS b339_kv.old EXPECT 'other' SET 'second'",
        ] {
            assert!(e.err("adder", s).contains("action=`update`"));
        }
        assert!(stored("hits").contains("700001") && stored("old").contains("first"));
        assert!(e
            .err("keeper", "PUT CONFIG b339_cfg mode = 'second'")
            .contains("action=`update`"));
        let err = e
            .with(None, "keeper", Role::Write, || {
                KvAtomicOps::new(&e.rt).invalidate_tags("b339_kv", &["t".to_string()])
            })
            .expect_err("keeper: tags")
            .to_string();
        assert!(err.contains("action=`delete`"), "{err}");
        for u in ["reader", "nobody"] {
            let put = |k: &str| e.err(u, &format!("KV PUT b339_kv.{k} = 'second' IF NOT EXISTS"));
            assert!(put("old").contains("action=`insert`"));
            assert_eq!(put("old"), put("new"), "{u}");
        }
        for k in ["old", "new"] {
            e.ok(
                "adder",
                &format!("KV PUT b339_kv.{k} = 'added' IF NOT EXISTS"),
            );
        }
        assert!(stored("old").contains("first") && stored("new").contains("added"));
        for (i, r) in calls("changer", "old").into_iter().enumerate() {
            r.unwrap_or_else(|err| panic!("changer: call {i}: {err}"));
        }
        assert!(stored("old").contains("second"));
        e.ok("changer", "KV INCR b339_kv.hits");
        assert!(stored("hits").contains("700002"));
    }

    #[test]
    fn b155_keyed_reads_follow_table_grants_without_policies() {
        use crate::auth::privileges::GrantPrincipal;

        let e = seed(false);
        for u in ["writer", "stranger"] {
            e.user(None, u, Role::Write, None);
        }
        assert!(e.ok("stranger", "KV GET b155_kv.token").contains(CANARY));
        e.auth
            .grant(
                &UserId::platform("root"),
                Role::Admin,
                GrantPrincipal::User(UserId::platform("writer")),
                Resource::table_from_name("b155_kv"),
                vec![Action::Select],
                false,
                None,
            )
            .expect("");
        e.rt.invalidate_result_cache();
        for s in ["KV GET b155_kv.token", "SELECT KV('b155_kv', 'token')"] {
            assert!(e.ok("writer", s).contains(CANARY));
            assert!(!e.w("stranger", s).unwrap_or_default().contains(CANARY));
        }
    }
}

#[cfg(test)]
mod b163_tests {
    use super::test_support::*;
    use crate::application::{
        GraphNeighborhoodInput, GraphPropertiesInput, GraphShortestPathInput,
        GraphTopologicalSortInput, GraphUseCases,
    };
    use crate::runtime::{RuntimeGraphDirection, RuntimeGraphPathAlgorithm};

    const HIDDEN: &str = "b163_hidden_node";
    const OPEN: &str = "b163_open_node";

    fn call_as<T>(
        e: &Env,
        t: Option<&str>,
        u: &str,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> Result<T, String> {
        e.with(t, u, Role::Write, f).map_err(|err| err.to_string())
    }

    fn reads(
        e: &Env,
        t: Option<&str>,
        u: &str,
        (from, to): &(String, String),
    ) -> Vec<(String, Result<String, String>)> {
        let mut out: Vec<_> = [
            "MATCH (n) RETURN n".into(),
            "MATCH (a)-[e]->(b) RETURN a.secret, b.secret".into(),
            format!("GRAPH NEIGHBORHOOD '{from}' DEPTH 2"),
            format!("GRAPH TRAVERSE '{from}' DEPTH 2"),
            format!("GRAPH PROPERTIES '{from}'"),
            format!("GRAPH PROPERTIES '{HIDDEN}'"),
        ]
        .into_iter()
        .map(|s| {
            let r = e.wt(t, u, &s);
            (s, r)
        })
        .collect();
        let g = GraphUseCases::new(&e.rt);
        out.push((
            "native neighborhood".into(),
            call_as(e, t, u, || {
                g.neighborhood(GraphNeighborhoodInput {
                    node: from.clone(),
                    direction: RuntimeGraphDirection::Both,
                    max_depth: 2,
                    edge_labels: None,
                    projection: None,
                })
            })
            .map(|r| format!("{r:?}")),
        ));
        for bidir in [false, true] {
            out.push((
                format!("native shortest path, bidirectional={bidir}"),
                call_as(e, t, u, || {
                    g.shortest_path_for_transport(
                        GraphShortestPathInput {
                            source: from.clone(),
                            target: to.clone(),
                            direction: RuntimeGraphDirection::Both,
                            algorithm: RuntimeGraphPathAlgorithm::Bfs,
                            edge_labels: None,
                            projection: None,
                        },
                        bidir,
                    )
                })
                .map(|r| format!("{r:?}")),
            ));
        }
        out.push((
            "native topological sort".into(),
            call_as(e, t, u, || {
                g.topological_sort(GraphTopologicalSortInput { projection: None })
            })
            .map(|r| format!("{r:?}")),
        ));
        out
    }

    fn node_count(e: &Env, u: &str) -> Result<usize, String> {
        call_as(e, None, u, || {
            GraphUseCases::new(&e.rt).properties(GraphPropertiesInput { projection: None })
        })
        .map(|r| r.node_count)
    }

    #[test]
    fn b163_graph_reads_follow_the_collection_policy() {
        let rt = RedDBRuntime::mem();
        for s in [
            "CREATE GRAPH b163_hidden",
            "CREATE GRAPH b163_open",
            &format!("INSERT INTO b163_hidden NODE (label, node_type, secret) VALUES ('{HIDDEN}', 'person', '{HIDDEN}')"),
            &format!("INSERT INTO b163_hidden NODE (label, node_type, secret) VALUES ('{HIDDEN}_2', 'person', '{HIDDEN}')"),
            &format!("INSERT INTO b163_open NODE (label, node_type) VALUES ('{OPEN}', 'person')"),
        ] {
            rt.exec(s);
        }
        let id = |l: &str| {
            crate::runtime::graph_dsl::resolve_graph_node_properties(&rt, l)
                .expect(l)
                .logical_id()
                .raw()
                .to_string()
        };
        let pair = (id(HIDDEN), id(&format!("{HIDDEN}_2")));
        rt.exec(&format!(
            "INSERT INTO b163_hidden EDGE (label, from, to, weight) VALUES ('knows', {}, {}, 1.0)",
            pair.0, pair.1
        ));
        let e = Env::from_rt(rt, true);
        for (u, p) in [
            ("full", ALL.to_string()),
            ("graph_only", r#"{"effect":"allow","actions":["graph:traverse","graph:read"],"resources":["graph:*"]}"#.into()),
            ("deny_collection", except(r#""select""#, r#""collection:b163_hidden""#)),
            ("deny_table", except(r#""select""#, r#""table:b163_hidden""#)),
            ("deny_graph", except(r#""select""#, r#""graph:b163_hidden""#)),
            ("deny_verbs", except(r#""graph:*""#, r#""graph:*""#)),
        ] {
            e.writer(u, &p);
        }
        e.user(None, "no_policy", Role::Write, None);

        for (read, seen) in reads(&e, None, "full", &pair) {
            let seen = seen.unwrap_or_else(|err| panic!("{read} {err}"));
            assert!(seen.contains(if read.contains("topological") {
                pair.0.as_str()
            } else {
                HIDDEN
            }));
        }
        assert_eq!(node_count(&e, "full"), Ok(3));
        assert!(e.ok("graph_only", "MATCH (n) RETURN n").contains(HIDDEN));
        for u in ["deny_collection", "deny_table", "deny_graph"] {
            for (_, seen) in reads(&e, None, u, &pair) {
                assert!(!seen
                    .unwrap_or_else(|err| err.replace(HIDDEN, ""))
                    .contains(HIDDEN));
            }
            assert!(e.ok(u, "MATCH (n) RETURN n").contains(OPEN));
            assert_eq!(node_count(&e, u), Ok(1));
        }
        for (t, u) in [
            (None, "deny_verbs"),
            (None, "no_policy"),
            (Some("acme"), "full"),
        ] {
            for (read, seen) in reads(&e, t, u, &pair) {
                assert!(seen.expect_err(&format!("{u} {read}")).contains("denied"));
            }
        }
    }
}

#[cfg(test)]
mod b186_tests {
    use super::test_support::*;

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

    fn callers() -> Vec<(Option<&'static str>, &'static str, Option<String>)> {
        let d = |res: &str| Some(except(r#""select""#, res));
        vec![
            (None, "full", Some(ALL.into())),
            (None, "deny_table", d(r#""table:b186_plain","table:b186_docs","table:b186_kv","table:b186_cfg""#)),
            (None, "deny_collection", d(r#""collection:b186_plain","collection:b186_docs","collection:b186_kv""#)),
            (None, "deny_column", d(r#""column:b186_plain.note","column:b186_docs.*""#)),
            (None, "deny_any_note", d(r#""column:*.note""#)),
            (None, "deny_config", Some(except(r#""config:read""#, r#""config:b186_cfg.*""#))),
            (None, "only_universal", Some(r#"{"effect":"allow","actions":["select"],"resources":["table:any","table:ANY","table:Any","table:_any","table:all","table:entity","table:universal","table:UNIVERSAL","table:mixed"]}"#.into())),
            (None, "no_policy", None),
            (Some("acme"), "recipe", Some(r#"{"effect":"allow","actions":["select"],"resources":["table:*"],"condition":{"tenant_match":true}}"#.into())),
        ]
    }

    fn seed() -> Env {
        let e = Env::seeded(
            true,
            &[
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
            ],
        );
        for (t, u, p) in callers() {
            e.user(t, u, Role::Write, p.as_deref());
        }
        e
    }

    #[test]
    fn b186_universal_reads_show_what_the_direct_reads_show() {
        let e = seed();
        for (t, u, _) in callers() {
            let direct: Vec<&str> = COLLECTIONS
                .iter()
                .filter(|(n, m)| {
                    (u != "deny_config" || *m != "MARKCFG")
                        && e.wt(t, u, &format!("SELECT * FROM {n}"))
                            .is_ok_and(|s| s.contains(m))
                })
                .map(|(_, m)| *m)
                .collect();
            let mut answered = 0;
            for stmt in UNIVERSAL {
                let _ = e.w("full", stmt);
                let Ok(seen) = e.wt(t, u, stmt) else {
                    continue;
                };
                answered += 1;
                let univ: Vec<&str> = COLLECTIONS
                    .iter()
                    .map(|(_, m)| *m)
                    .filter(|m| seen.contains(m))
                    .collect();
                assert_eq!(univ, direct);
            }
            match u {
                "no_policy" => assert_eq!(answered, 0),
                _ => assert!(answered >= UNIVERSAL.len() - 1),
            }
            assert!(!direct.contains(&"MARKSSN"));
            match u {
                "full" => assert_eq!(direct, ["MARKPLAIN", "MARKDOCS", "MARKKV", "MARKCFG"]),
                "recipe" => assert_eq!(
                    direct,
                    ["MARKPLAIN", "MARKDOCS", "MARKKV", "MARKCFG", "MARKACME"]
                ),
                "deny_table" | "only_universal" | "no_policy" => assert!(direct.is_empty()),
                "deny_config" => assert_eq!(direct, ["MARKPLAIN", "MARKDOCS", "MARKKV"]),
                _ => assert!(!direct.contains(&"MARKPLAIN")),
            }
        }
        assert!(e.ok("full", "SELECT * FROM any").contains("MARKSHOWN"));
    }

    #[test]
    fn b186_filters_joins_and_groups_over_the_universal_source_are_scoped() {
        let e = seed();
        for stmt in [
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
            for (t, u) in [(Some("acme"), "recipe"), (None, "deny_table"), (None, "only_universal")] {
                let Ok(seen) = e.wt(t, u, stmt) else {
                    continue;
                };
                let hidden: &[&str] = if u == "recipe" {
                    &["\"MARKVICTIM\"", "\"MARKRLS\""]
                } else {
                    &["\"MARKPLAIN\"", "\"MARKDOCS\"", "\"MARKVICTIM\"", "\"MARKRLS\""]
                };
                for m in hidden {
                    assert!(!seen.contains(m), "{u}: {stmt}: {seen}");
                }
                if stmt.contains("EXISTS") {
                    assert!(!seen.contains("MARKPLAIN"), "{u}: {stmt}: {seen}");
                }
            }
        }
        assert!(e
            .ok("full", "SELECT * WHERE note = 'MARKPLAIN'")
            .contains("MARKPLAIN"));
    }

    #[test]
    fn b186_universal_results_are_not_cached() {
        let e = seed();
        let s = "SELECT * FROM any WHERE note = 'MARKPLAIN'";
        assert!(e.ok("full", s).contains("MARKPLAIN"));
        e.policy(
            None,
            "full",
            &except(r#""select""#, r#""table:b186_plain""#),
        );
        assert!(!e.ok("full", s).contains("MARKPLAIN"));
        let s = "SELECT * FROM any WHERE id = 77";
        assert!(!e.ok("deny_any_note", s).contains("77"));
        e.rt.exec("CREATE TABLE b186_late (id INTEGER)");
        e.rt.exec("INSERT INTO b186_late (id) VALUES (77)");
        assert!(e.ok("deny_any_note", s).contains("77"));
    }

    #[test]
    fn b186_a_materialized_view_cannot_store_the_universal_source() {
        let e = seed();
        e.ok("full", "CREATE VIEW b186_view AS SELECT * FROM ANY");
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
            assert!(e
                .err(
                    "full",
                    &format!("CREATE MATERIALIZED VIEW b186_mv{n} AS {body}")
                )
                .contains("universal source"));
        }
        e.ok(
            "full",
            "CREATE MATERIALIZED VIEW b186_mv_scalar AS SELECT 1 AS one",
        );
        let e2 = Env::seeded(
            false,
            &[
                "CREATE TABLE b186_plain (id INTEGER, note TEXT)",
                "INSERT INTO b186_plain (id, note) VALUES (1, 'MARKPLAIN')",
                "CREATE VIEW b186_view AS SELECT * FROM any",
                "CREATE MATERIALIZED VIEW b186_old AS SELECT * FROM any",
                "CREATE MATERIALIZED VIEW b186_chained AS SELECT * FROM b186_view",
            ],
        );
        for v in ["b186_old", "b186_chained"] {
            assert!(e2
                .rt
                .exec_err(&format!("REFRESH MATERIALIZED VIEW {v}"))
                .to_string()
                .contains("universal source"));
        }
    }

    #[test]
    fn b186_scalars_need_no_grant_and_a_scan_needs_a_statement() {
        let e = seed();
        for u in ["no_policy", "full"] {
            for stmt in [
                "SELECT 1 AS one",
                "SELECT * FROM (SELECT 1 AS one) s",
                "SELECT * FROM (SELECT * FROM (SELECT 1 AS one) a) b",
            ] {
                let rows = e.with(None, u, Role::Write, || e.rt.exec(stmt));
                assert_eq!(rows.result.records.len(), 1);
            }
        }
        let err = crate::runtime::record_search::scan_runtime_universal_source_records_limited(
            &e.rt.db(),
            None,
            None,
        )
        .expect_err("no statement context");
        assert!(err.to_string().contains("inside a statement"));
    }
}

#[cfg(test)]
mod b187_tests {
    use super::test_support::*;

    fn run(e: &Env, t: Option<&str>, u: &str, sql: &str) -> Result<String, String> {
        e.run(
            t,
            u,
            if u == "root" {
                Role::Admin
            } else {
                Role::Write
            },
            sql,
        )
    }

    fn seed() -> Env {
        let e = Env::seeded(
            true,
            &[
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
            ],
        );
        let wp = except(
            r#""select""#,
            r#""table:b187_secret","table:b187_kv","table:b187_cfg""#,
        );
        for (t, u, p) in [
            (None, "root", ALL),
            (None, "writer", wp.as_str()),
            (Some("acme"), "ann", ALL),
            (Some("victim"), "vic", ALL),
        ] {
            e.user(t, u, Role::Write, Some(p));
        }
        e
    }

    fn refresh(e: &Env, v: &str) -> Result<(), String> {
        e.rt.execute_query(&format!("REFRESH MATERIALIZED VIEW {v}"))
            .map(drop)
            .map_err(|err| err.to_string())
    }

    #[test]
    fn b187_creating_a_view_needs_the_rights_to_read_its_sources() {
        let e = seed();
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
            let s = format!("CREATE MATERIALIZED VIEW b187_mv{n} AS {body} REFRESH EVERY 1 s");
            assert!(e.err("writer", &s).contains("denied"));
            assert!(refresh(&e, &format!("b187_mv{n}")).is_err());
        }
        e.ok(
            "writer",
            "CREATE MATERIALIZED VIEW b187_ok AS SELECT * FROM b187_open",
        );
        refresh(&e, "b187_ok").expect("");
        assert!(e.ok("writer", "SELECT * FROM b187_ok").contains("MARKOPEN"));
    }

    #[test]
    fn b187_every_refresh_uses_the_current_rights_of_the_owner() {
        let e = seed();
        let read = |v: &str| run(&e, None, "root", &format!("SELECT * FROM {v}")).expect("");
        for (v, body) in [
            ("b187_mask", "SELECT * FROM b187_pii"),
            ("b187_expr", "SELECT KV('b187_kv', 'k') AS v"),
            ("b187_live", "SELECT * FROM b187_open"),
        ] {
            e.ok("writer", &format!("CREATE MATERIALIZED VIEW {v} AS {body}"));
            refresh(&e, v).unwrap_or_else(|err| panic!("{v}: {err}"));
            run(&e, None, "root", &format!("REFRESH MATERIALIZED VIEW {v}"))
                .unwrap_or_else(|err| panic!("{v}: {err}"));
        }
        assert!(!read("b187_mask").contains("MARKSSN"));
        assert!(!read("b187_expr").contains("MARKKV"));
        assert!(read("b187_live").contains("MARKOPEN"));
        run(
            &e,
            None,
            "root",
            "CREATE VIEW b187_src AS SELECT * FROM b187_open",
        )
        .expect("");
        e.ok(
            "writer",
            "CREATE MATERIALIZED VIEW b187_over AS SELECT * FROM b187_src",
        );
        run(
            &e,
            None,
            "root",
            "CREATE OR REPLACE VIEW b187_src AS SELECT * FROM b187_secret",
        )
        .expect("");
        assert!(refresh(&e, "b187_over")
            .expect_err("replaced source")
            .contains("denied"));
        assert!(!read("b187_over").contains("MARKSECRET"));
        e.policy(
            None,
            "writer",
            &except(r#""select""#, r#""table:b187_secret","table:b187_open""#),
        );
        e.rt.exec("INSERT INTO b187_open (id, note) VALUES (2, 'MARKLATER')");
        assert!(refresh(&e, "b187_live")
            .expect_err("revoked")
            .contains("denied"));
        let seen = read("b187_live");
        assert!(seen.contains("MARKOPEN") && !seen.contains("MARKLATER"));
        e.policy(None, "writer", ALL);
        refresh(&e, "b187_live").expect("");
        assert!(read("b187_live").contains("MARKLATER"));
        e.auth.delete_user("writer").expect("");
        assert!(refresh(&e, "b187_live")
            .expect_err("no owner")
            .contains("no longer an enabled user"));
    }

    #[test]
    fn b187_a_tenant_view_holds_only_its_owners_rows() {
        let e = seed();
        run(
            &e,
            Some("acme"),
            "ann",
            "CREATE MATERIALIZED VIEW b187_mine AS SELECT * FROM b187_orders",
        )
        .expect("");
        let check = || {
            let seen = run(&e, None, "root", "SELECT * FROM b187_mine").expect("");
            assert!(seen.contains("MARKACME") && !seen.contains("MARKVICTIM"));
        };
        refresh(&e, "b187_mine").expect("");
        check();
        let r = "REFRESH MATERIALIZED VIEW b187_mine";
        for (t, u, s) in [
            (Some("victim"), "vic", r.to_string()),
            (None, "root", r.to_string()),
            (None, "root", format!("WITHIN TENANT 'victim' {r}")),
        ] {
            let _ = run(&e, t, u, &s);
            check();
        }
    }

    #[test]
    fn b187_a_refresh_has_no_more_than_the_role_of_the_creating_credential() {
        let e = seed();
        e.user(None, "boss", Role::Admin, Some(ALL));
        e.ok(
            "boss",
            "CREATE MATERIALIZED VIEW b187_role AS SELECT CURRENT_ROLE() AS r",
        );
        refresh(&e, "b187_role").expect("");
        let seen = run(&e, None, "root", "SELECT * FROM b187_role").expect("");
        assert!(seen.contains("\"write\"") && !seen.contains("\"admin\""));
    }

    #[test]
    fn b187_a_replaced_view_never_runs_with_the_previous_owners_rights() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let e = seed();
        let create = |t: &str, u: &str| {
            run(&e, Some(t), u, &format!("CREATE OR REPLACE MATERIALIZED VIEW b187_race AS SELECT note, 'BY{t}' AS made FROM b187_orders")).expect("");
        };
        create("acme", "ann");
        let (done, refreshed) = (AtomicBool::new(false), AtomicUsize::new(0));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let drop_v = |t: &str, u: &str| {
                    run(&e, Some(t), u, "DROP MATERIALIZED VIEW b187_race").expect("");
                };
                let began = std::time::Instant::now();
                for round in 0.. {
                    if round >= 150
                        && !(refreshed.load(Ordering::Acquire) == 0
                            && began.elapsed().as_secs() < 60)
                    {
                        break;
                    }
                    drop_v("acme", "ann");
                    create("victim", "vic");
                    drop_v("victim", "vic");
                    create("acme", "ann");
                }
                done.store(true, Ordering::Release);
            });
            while !done.load(Ordering::Acquire) {
                refreshed.fetch_add(
                    usize::from(refresh(&e, "b187_race").is_ok()),
                    Ordering::AcqRel,
                );
                let Ok(seen) = run(&e, None, "root", "SELECT * FROM b187_race") else {
                    continue;
                };
                for (owner, hidden) in [("BYacme", "MARKVICTIM"), ("BYvictim", "MARKACME")] {
                    assert!(!(seen.contains(owner) && seen.contains(hidden)));
                }
            }
            assert!(refreshed.load(Ordering::Acquire) > 0);
        });
    }

    #[test]
    fn b187_a_view_without_a_recorded_owner_stops_refreshing_until_recreated() {
        let e = Env::seeded(
            true,
            &[
                "CREATE TABLE b187_t (id INTEGER, note TEXT)",
                "INSERT INTO b187_t (id, note) VALUES (1, 'MARKOLD')",
                "CREATE MATERIALIZED VIEW b187_legacy AS SELECT * FROM b187_t",
                "REFRESH MATERIALIZED VIEW b187_legacy",
                "INSERT INTO b187_t (id, note) VALUES (2, 'MARKNEW')",
            ],
        );
        e.writer("root", ALL);
        assert!(refresh(&e, "b187_legacy")
            .expect_err("no owner")
            .contains("no recorded owner"));
        assert!(
            run(&e, None, "root", "REFRESH MATERIALIZED VIEW b187_legacy")
                .expect_err("no owner")
                .contains("CREATE OR REPLACE")
        );
        let seen = run(&e, None, "root", "SELECT * FROM b187_legacy").expect("");
        assert!(seen.contains("MARKOLD") && !seen.contains("MARKNEW"));
        run(
            &e,
            None,
            "root",
            "CREATE OR REPLACE MATERIALIZED VIEW b187_legacy AS SELECT * FROM b187_t",
        )
        .expect("");
        refresh(&e, "b187_legacy").expect("");
        assert!(run(&e, None, "root", "SELECT * FROM b187_legacy")
            .expect("")
            .contains("MARKNEW"));
    }
}

#[cfg(test)]
mod b192_tests {
    use super::test_support::*;
    use crate::application::{CreateRowInput, EntityUseCases};

    const CATALOG: &str = "red.materialized_view.definitions";

    fn seed() -> Env {
        let e = Env::seeded(
            true,
            &[
                "CREATE TABLE b192_t (id INTEGER, note TEXT)",
                "INSERT INTO b192_t (id, note) VALUES (1, 'MARKROW')",
                "CREATE MATERIALIZED VIEW b192_view AS SELECT * FROM b192_t",
            ],
        );
        for (u, r, t) in [
            ("writer", Role::Write, None),
            ("boss", Role::Admin, None),
            ("member", Role::Write, Some("acme")),
        ] {
            e.user(t, u, r, Some(ALL));
        }
        e
    }

    fn stored(e: &Env) -> String {
        let mut rows = Vec::new();
        e.rt.db()
            .store()
            .get_collection(CATALOG)
            .expect("catalog")
            .try_for_each_entity(usize::MAX, |ent| {
                rows.push(format!("{:?}", ent.data));
                true
            })
            .expect("scan");
        rows.join("\n")
    }

    #[test]
    fn b192_a_refused_keyed_write_leaves_no_collection() {
        use crate::runtime::impl_kv::KvAtomicOps;

        let e = seed();
        let ops = KvAtomicOps::new(&e.rt);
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
        let before = e.rt.db().collections();
        for (u, r, name) in [
            ("writer", Role::Write, "red.b192_new"),
            ("writer", Role::Write, "RED.MIGRATION.B192"),
            ("boss", Role::Admin, "Red.b192_new"),
            ("boss", Role::Admin, "__red_schema_b192"),
            ("nobody", Role::Write, "b192_kv"),
            ("reader", Role::Read, "b192_kv"),
        ] {
            for res in e.with(None, u, r, || writes(name)) {
                assert!(res.is_err());
            }
            assert_eq!(e.rt.db().collections(), before);
        }
        for res in e
            .with(None, "writer", Role::Write, || writes("b192_kv"))
            .into_iter()
            .take(2)
        {
            res.expect("");
        }
        assert!(e.rt.db().collections().contains(&"b192_kv".to_string()));
    }

    #[test]
    fn b192_only_an_offline_restore_imports_system_rows() {
        let e = seed();
        let row = |table: &str, name: &str| {
            let expr = reddb_rql::parser::parse(&format!(
                "INSERT INTO b192_t (name, note) VALUES ('{name}', 'dumped')"
            ))
            .expect("insert")
            .query;
            let QueryExpr::Insert(mut insert) = expr else {
                panic!("not an insert")
            };
            insert.table = table.into();
            insert
        };
        let before = stored(&e);
        for (u, r) in [("writer", Role::Write), ("boss", Role::Admin)] {
            let err = e
                .with(None, u, r, || {
                    e.rt.import_dump_row(row(CATALOG, "forged"), false)
                })
                .expect_err(u);
            assert!(err.to_string().contains("offline restore"), "{err}");
        }
        e.rt.execute_query_expr(QueryExpr::Insert(row(CATALOG, "forged")))
            .expect_err("statement");
        assert_eq!(stored(&e), before);
        e.rt.import_dump_row(row(CATALOG, "restored"), false)
            .expect("offline restore");
        assert!(stored(&e).contains("restored"));
        e.rt.execute_query_expr(QueryExpr::Insert(row(CATALOG, "forged")))
            .expect_err("statement");
        assert!(!stored(&e).contains("forged"));
    }

    #[test]
    fn b192_vault_commands_keep_their_own_gate() {
        use CollectionModel as M;
        use KvCommand as K;

        let e = seed();
        let kv = |c: K| QueryExpr::KvCommand(c);
        let put = |model, col: &str| {
            kv(K::Put {
                model,
                collection: col.into(),
                key: "k".into(),
                value: Value::Integer(1),
                ttl_ms: None,
                tags: vec![],
                if_not_exists: false,
            })
        };
        let get = |model, col: &str| {
            kv(K::Get {
                model,
                collection: col.into(),
                key: "k".into(),
            })
        };
        let del = |model| {
            kv(K::Delete {
                model,
                collection: "red.vault".into(),
                key: "k".into(),
            })
        };
        let rot = |col: &str| {
            kv(K::Rotate {
                collection: col.into(),
                key: "k".into(),
                value: Value::Integer(1),
                tags: vec![],
            })
        };
        let purge = |col: &str| {
            kv(K::Purge {
                collection: col.into(),
                key: "k".into(),
            })
        };
        let list = |model| {
            kv(K::List {
                model,
                collection: "red.vault".into(),
                prefix: None,
                limit: None,
                offset: 0,
                as_json: false,
            })
        };
        let hist = |col: &str| {
            kv(K::History {
                collection: col.into(),
                key: "k".into(),
            })
        };
        let check = |expr: &QueryExpr| {
            e.with(None, "writer", Role::Write, || {
                e.rt.check_query_privilege(expr)
            })
        };
        for expr in [
            get(M::VAULT, "red.vault"),
            list(M::VAULT),
            hist("red.vault"),
            put(M::VAULT, "red.vault"),
            del(M::VAULT),
            rot("red.vault"),
            purge("red.vault"),
        ] {
            check(&expr).unwrap_or_else(|err| panic!("{expr:?}: {err}"));
        }
        for expr in [
            get(M::KV, "red.vault"),
            get(M::VAULT, CATALOG),
            list(M::KV),
            hist(CATALOG),
            put(M::KV, "red.vault"),
            put(M::VAULT, CATALOG),
            del(M::KV),
            rot(CATALOG),
            purge(CATALOG),
            QueryExpr::Table(TableQuery::new("red.vault")),
        ] {
            let err = check(&expr).expect_err(&format!("{expr:?}"));
            assert!(err.contains("platform administrator") || err.contains("read-only"));
        }
    }

    #[test]
    fn b192_no_request_writes_a_system_collection() {
        let e = seed();
        let before = stored(&e);
        assert!(before.contains("b192_view"), "{before}");
        let mut unexpected = Vec::new();
        for (u, r) in [("writer", Role::Write), ("boss", Role::Admin)] {
            for name in [
                CATALOG.to_string(),
                CATALOG.to_ascii_uppercase(),
                "Red.materialized_view.definitions".into(),
                "red.vault".into(),
                "red.users".into(),
                "red.b192_new".into(),
                "__red_schema_users".into(),
            ] {
                for stmt in [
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
                    for s in [stmt.replace('"', ""), stmt] {
                        let err = e.run(None, u, r, &s).expect_err(&s);
                        let cfg_key =
                            s.starts_with("KV") && !s.contains('"') && err.contains("`red.config`");
                        let wrong = ["KV", "PUT CONFIG", "DELETE CONFIG"]
                            .iter()
                            .any(|c| s.starts_with(c))
                            && err.contains("model mismatch");
                        if !(err.contains("read-only")
                            || cfg_key
                            || wrong
                            || name == "red.vault" && err.contains("VAULT commands")
                            || name.contains('.') && err.contains("Parse error"))
                        {
                            unexpected.push(format!("{u}: {s}: {err}"));
                        }
                    }
                }
                let err = e
                    .with(None, u, r, || {
                        EntityUseCases::new(&e.rt).create_row(CreateRowInput {
                            collection: name.clone(),
                            fields: vec![("name".into(), Value::text("forged"))],
                            ..Default::default()
                        })
                    })
                    .expect_err(&name);
                assert!(err.to_string().contains("read-only"), "{u}: {name}: {err}");
            }
        }
        assert!(unexpected.is_empty(), "{}", unexpected.join("\n"));
        assert_eq!(stored(&e), before);
        assert!(e.rt.db().store().get_collection("red.b192_new").is_none());
    }

    #[test]
    fn b192_only_an_administrator_reads_what_the_catalogs_store() {
        let e = seed();
        for s in [
            format!("SELECT * FROM {CATALOG}"),
            format!("SELECT * FROM \"{CATALOG}\""),
            format!("SELECT * FROM (SELECT * FROM \"{CATALOG}\") s"),
            format!("SELECT (SELECT source_sql FROM \"{CATALOG}\" WHERE name = 'b192_view') AS v"),
            format!("SELECT * FROM b192_t WHERE note IN (SELECT name FROM \"{CATALOG}\")"),
            format!("INSERT INTO b192_t (note) SELECT source_sql FROM \"{CATALOG}\""),
        ] {
            assert!(e.err("writer", &s).contains("platform administrator"));
        }
        for (u, r) in [("writer", Role::Write), ("boss", Role::Admin)] {
            e.with(None, u, r, || e.rt.authorize_index_maintenance(None))
                .expect("");
        }
        assert!(e
            .run(
                None,
                "boss",
                Role::Admin,
                &format!("SELECT * FROM \"{CATALOG}\"")
            )
            .expect("")
            .contains("b192_view"));
        for v in ["red.collections", "red.materialized_views", "red.tables"] {
            e.wt(Some("acme"), "member", &format!("SELECT * FROM {v}"))
                .unwrap_or_else(|err| panic!("{v}: {err}"));
        }
        let err = e
            .with(None, "writer", Role::Write, || {
                e.rt.check_collection_privilege(PolicyAction::Select, "red.control_events")
            })
            .expect_err("stored control events");
        assert!(err.to_string().contains("platform administrator"));
    }
}

#[cfg(test)]
mod b196_tests {
    use super::test_support::*;

    type User = (&'static str, Option<&'static str>, Role);
    const ANN: User = ("ann", Some("acme"), Role::Write);
    const BOB: User = ("bob", Some("acme"), Role::Read);
    const VIC: User = ("vic", Some("victim"), Role::Write);
    const CHIEF: User = ("chief", Some("victim"), Role::Admin);
    const PLAIN: User = ("plain", None, Role::Write);
    const ROOT: User = ("root", None, Role::Admin);

    fn run(e: &Env, (u, t, r): User, s: &str) -> Result<String, String> {
        e.run(t, u, r, s)
    }

    fn ok(e: &Env, u: User, s: &str) -> String {
        run(e, u, s).unwrap_or_else(|err| panic!("{}: {s}: {err}", u.0))
    }

    fn seed(mode: PolicyEnforcementMode) -> Env {
        let e = Env::new(false);
        for (u, t, r) in [ANN, BOB, VIC, CHIEF, PLAIN, ROOT] {
            e.user(t, u, r, Some(ALL));
        }
        e.auth.set_enforcement_mode(mode);
        for (u, s) in [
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
            ok(&e, u, s);
        }
        e.auth.invalidate_visible_collections_cache();
        e
    }

    #[test]
    fn b196_only_the_owners_tenant_and_platform_admins_use_a_view() {
        for mode in [
            PolicyEnforcementMode::PolicyOnly,
            PolicyEnforcementMode::LegacyRbac,
        ] {
            let e = seed(mode);
            let read = "SELECT * FROM b196_mv";
            for u in [ANN, BOB, ROOT] {
                let s = ok(&e, u, read);
                assert!(s.contains("MARKACME") && !s.contains("MARKVICTIM"));
            }
            let src = ok(&e, VIC, "SELECT * FROM b196_src");
            assert!(src.contains("MARKVICTIM") && !src.contains("MARKACME"));
            for u in [VIC, CHIEF, PLAIN] {
                for s in [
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
                    let err = run(&e, u, s).expect_err(s);
                    assert!(
                        err.contains("another tenant")
                            || s.starts_with("WITHIN") && err.contains("denied")
                    );
                }
                for act in [
                    PolicyAction::Select,
                    PolicyAction::Insert,
                    PolicyAction::Update,
                    PolicyAction::Delete,
                ] {
                    let err = e
                        .with(u.1, u.0, u.2, || {
                            e.rt.check_collection_privilege(act, "b196_mv")
                        })
                        .expect_err("gate");
                    assert!(err.to_string().contains("another tenant"));
                }
            }
            let anon = SnapshotBundle {
                anonymous: true,
                peer: RequestPeer::Unknown,
                ..Default::default()
            };
            assert!(with_snapshot_bundle(&anon, || e.rt.execute_query(read)).is_err());
            ok(&e, ANN, "CREATE VIEW b196_chain AS SELECT * FROM b196_mv");
            assert!(ok(&e, BOB, "SELECT * FROM b196_chain").contains("MARKACME"));
            assert!(run(&e, VIC, "SELECT * FROM b196_chain")
                .expect_err("chain")
                .contains("another tenant"));
            assert!(ok(&e, BOB, read).contains("MARKACME"));
        }
    }

    #[test]
    fn b196_listings_and_the_universal_source_leave_out_another_tenants_view() {
        let e = seed(PolicyEnforcementMode::PolicyOnly);
        assert!(ok(&e, ANN, "SELECT * FROM any").contains("MARKACME"));
        let seen = ok(&e, VIC, "SELECT * FROM any");
        assert!(seen.contains("MARKVICTIM") && !seen.contains("MARKACME"));
        let stored = "SELECT * FROM \"red.materialized_view.definitions\"";
        for u in [ANN, CHIEF] {
            assert!(run(&e, u, stored)
                .expect_err("stored")
                .contains("platform administrator"));
        }
        assert!(ok(&e, ROOT, stored).contains("b196_mv"));
        let checks = [(ANN, true), (ROOT, true), (VIC, false), (CHIEF, false)];
        for (u, vis) in checks {
            let names = e
                .with(u.1, u.0, u.2, || e.rt.ai_scope())
                .visible_collections
                .expect("");
            assert_eq!(names.contains("b196_mv"), vis);
        }
        for v in [
            "red.collections",
            "red.materialized_views",
            "red.tables",
            "red.stats",
        ] {
            let s = format!("SELECT * FROM {v}");
            for (u, vis) in checks {
                assert_eq!(ok(&e, u, &s).contains("b196_mv"), vis);
            }
        }
    }

    #[test]
    fn b198_statistics_carry_no_values_of_rows_the_caller_cannot_read() {
        let e = seed(PolicyEnforcementMode::PolicyOnly);
        for s in [
            "CREATE TABLE b198_masked (id INTEGER, ssn TEXT MASKED WITH DEFAULT)",
            "INSERT INTO b198_masked (id, ssn) VALUES (1, 'MARKMASK')",
            "INSERT INTO b198_masked (id, ssn) VALUES (2, 'MARKMASK')",
        ] {
            ok(&e, ROOT, s);
        }
        for s in [
            "SELECT * FROM red.stats",
            "SELECT value FROM red.stats WHERE metric = 'most_common_values'",
            "SHOW STATS b196_src",
            "SHOW STATS b198_masked",
        ] {
            for u in [VIC, CHIEF] {
                let seen = ok(&e, u, s);
                assert!(!seen.contains("MARKACME") && !seen.contains("MARKMASK"));
            }
        }
        let seen = ok(&e, VIC, "SHOW STATS b196_src");
        assert!(
            seen.contains("current_lsn")
                && !seen.contains("row_count")
                && !seen.contains("distinct_count")
        );
        let all = ok(&e, ROOT, "SHOW STATS b196_src");
        assert!(
            !all.contains("MARKACME")
                && all.contains("row_count")
                && all.contains("distinct_count")
        );
        assert!(ok(&e, ROOT, "SHOW STATS b198_masked").contains("MARKMASK"));
    }

    #[test]
    fn b196_stored_rows_do_not_outlive_their_definition_or_owner() {
        let read = "SELECT * FROM b196_mv";
        for (u, s) in [
            (
                ROOT,
                "CREATE OR REPLACE MATERIALIZED VIEW b196_mv AS SELECT * FROM b196_src",
            ),
            (
                ANN,
                "CREATE OR REPLACE MATERIALIZED VIEW b196_mv AS SELECT id FROM b196_src",
            ),
        ] {
            let e = seed(PolicyEnforcementMode::PolicyOnly);
            ok(&e, u, s);
            for caller in [ANN, VIC, ROOT] {
                assert!(!run(&e, caller, read)
                    .unwrap_or_default()
                    .contains("MARKACME"));
            }
        }
        let e = seed(PolicyEnforcementMode::PolicyOnly);
        let again = "CREATE OR REPLACE MATERIALIZED VIEW b196_mv AS SELECT * FROM b196_src";
        ok(&e, ANN, again);
        ok(&e, ANN, "REFRESH MATERIALIZED VIEW b196_mv");
        ok(&e, ANN, again);
        assert!(ok(&e, BOB, read).contains("MARKACME"));
        ok(&e, ANN, "DROP MATERIALIZED VIEW b196_mv");
        ok(
            &e,
            VIC,
            "CREATE MATERIALIZED VIEW b196_mv AS SELECT * FROM b196_src",
        );
        assert!(!ok(&e, VIC, read).contains("MARKACME"));
        ok(&e, VIC, "REFRESH MATERIALIZED VIEW b196_mv");
        assert!(ok(&e, VIC, read).contains("MARKVICTIM"));
        assert!(run(&e, ANN, read).is_err());
    }

    #[test]
    fn b196_no_tenant_uses_a_view_without_a_recorded_owner() {
        use crate::runtime::continuous_materialized_view::{load_all, persist_descriptor};

        let e = seed(PolicyEnforcementMode::PolicyOnly);
        let store = e.rt.db().store();
        for mut v in load_all(&store).expect("") {
            v.owner = None;
            persist_descriptor(&store, &v).expect("");
        }
        let replace = "CREATE OR REPLACE MATERIALIZED VIEW b196_mv AS SELECT * FROM b196_src";
        for u in [ANN, VIC, CHIEF] {
            for s in [
                "SELECT * FROM b196_mv",
                "REFRESH MATERIALIZED VIEW b196_mv",
                "DROP MATERIALIZED VIEW b196_mv",
                replace,
            ] {
                assert!(run(&e, u, s).expect_err(s).contains("no recorded owner"));
            }
        }
        assert!(run(&e, BOB, "SELECT * FROM b196_mv").is_err());
        for u in [PLAIN, ROOT] {
            assert!(ok(&e, u, "SELECT * FROM b196_mv").contains("MARKACME"));
        }
        ok(&e, ROOT, replace);
        assert!(!ok(&e, VIC, "SELECT * FROM b196_mv").contains("MARKACME"));
    }

    #[test]
    fn b196_a_view_cannot_take_over_a_collection_and_platform_views_stay_shared() {
        let e = seed(PolicyEnforcementMode::PolicyOnly);
        assert!(run(
            &e,
            VIC,
            "CREATE MATERIALIZED VIEW b196_other AS SELECT * FROM b196_src"
        )
        .expect_err("exists")
        .contains("already exists"));
        ok(
            &e,
            ANN,
            "INSERT INTO b196_other (id, note) VALUES (1, 'MARKSHARED')",
        );
        ok(
            &e,
            ROOT,
            "CREATE MATERIALIZED VIEW b196_shared AS SELECT * FROM b196_other",
        );
        ok(&e, ROOT, "REFRESH MATERIALIZED VIEW b196_shared");
        for u in [ANN, VIC, PLAIN] {
            assert!(ok(&e, u, "SELECT * FROM b196_shared").contains("MARKSHARED"));
        }
    }
}

#[cfg(test)]
mod b189_tests {
    use super::test_support::*;

    const CANARY: &str = "MARKCONFIG";

    #[test]
    fn b189_a_denied_entry_is_not_readable_as_a_table() {
        let e = Env::seeded(
            true,
            &[
                "CREATE CONFIG b189_cfg",
                &format!("PUT CONFIG b189_cfg secret = '{CANARY}'"),
                "PUT CONFIG b189_cfg open = 'MARKOPEN'",
                "CREATE CONFIG b189_free",
                "PUT CONFIG b189_free open = 'MARKFREE'",
                "CREATE TABLE b189_t (id INTEGER, note TEXT)",
                "INSERT INTO b189_t (id, note) VALUES (1, 'x')",
            ],
        );
        for (u, p) in [
            ("full", ALL.to_string()),
            (
                "one",
                except(r#""config:read""#, r#""config:b189_cfg.secret""#),
            ),
            ("all", except(r#""config:read""#, r#""config:b189_cfg.*""#)),
            ("verbs", except(r#""config:*""#, r#""config:b189_cfg.*""#)),
        ] {
            e.writer(u, &p);
        }
        assert!(e.ok("full", "SELECT * FROM b189_cfg").contains(CANARY));
        for u in ["one", "all", "verbs"] {
            for s in [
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
                assert!(e.err(u, s).contains("config:read"));
            }
            assert!(!e.ok(u, "SELECT * FROM any").contains(CANARY));
            e.with(None, u, Role::Write, || {
                e.rt.check_collection_privilege(PolicyAction::Select, "b189_cfg")
            })
            .expect_err("collection gate");
            assert!(!e.ok(u, "LIST CONFIG b189_cfg").contains(CANARY));
            assert!(e.ok(u, "SELECT * FROM b189_free").contains("MARKFREE"));
            e.ok(u, "SELECT * FROM b189_t");
        }
        assert!(e.ok("one", "GET CONFIG b189_cfg open").contains("MARKOPEN"));
        assert!(e.w("one", "GET CONFIG b189_cfg secret").is_err());
    }
}

#[cfg(test)]
mod b204_tests {
    use super::test_support::*;

    type Caller = (&'static str, Option<&'static str>, Role);
    const ROOT: Caller = ("root", None, Role::Admin);
    const CHIEF: Caller = ("chief", Some("acme"), Role::Admin);
    const WRITER: Caller = ("writer", None, Role::Write);

    fn run(e: &Env, (u, t, r): Caller, s: &str) -> Result<String, String> {
        e.run(t, u, r, s)
    }

    #[test]
    fn b204_a_foreign_table_stays_inside_the_directory_of_its_server() {
        let root = tempfile::tempdir().expect("directory");
        let base = root.path().join("allowed");
        std::fs::create_dir(&base).expect("base");
        std::fs::write(base.join("inside.csv"), "id,note\n1,MARKINSIDE\n").expect("csv");
        std::fs::write(root.path().join("outside.csv"), "id,note\n2,MARKOUTSIDE\n").expect("csv");
        let slashes = |p: &std::path::Path| p.display().to_string().replace('\\', "/");

        let e = Env::new(true);
        for (u, t, r) in [ROOT, CHIEF, WRITER] {
            e.user(t, u, r, Some(ALL));
        }
        let server =
            |n: &str, o: &str| format!("CREATE SERVER {n} FOREIGN DATA WRAPPER csv OPTIONS ({o})");
        let files = server("b204_files", &format!("base_path '{}'", slashes(&base)));
        for c in [CHIEF, WRITER] {
            assert!(run(&e, c, &files)
                .expect_err("server")
                .contains("administrator"));
        }
        run(&e, ROOT, &server("b204_open", "header 'true'")).expect_err("no base_path");
        run(&e, ROOT, &files).expect("server");
        for c in [CHIEF, WRITER] {
            run(&e, c, "DROP SERVER b204_files").expect_err("drop server");
        }
        let table = |n: &str, p: &str| {
            format!("CREATE FOREIGN TABLE {n} (id INT, note TEXT) SERVER b204_files OPTIONS (path '{p}', header 'true')")
        };
        run(&e, WRITER, &table("b204_inside", "inside.csv")).expect("inside");
        assert!(run(&e, WRITER, "SELECT * FROM b204_inside")
            .expect("read")
            .contains("MARKINSIDE"));
        for c in [WRITER, ROOT] {
            for p in [
                slashes(&root.path().join("outside.csv")),
                "../outside.csv".into(),
            ] {
                run(&e, c, &table("b204_outside", &p)).expect_err(&p);
                assert!(!format!("{:?}", run(&e, c, "SELECT * FROM b204_outside"))
                    .contains("MARKOUTSIDE"));
            }
        }
        run(&e, ROOT, "DROP SERVER b204_files").expect("drop server");
    }
}
