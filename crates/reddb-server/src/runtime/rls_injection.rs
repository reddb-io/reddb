//! Row-Level-Security policy injection & foreign-table filtering.
//!
//! Extracted verbatim from `impl_core.rs` (impl_core slice 4/10, issue #1625).
//! Houses the RLS injection family that PRD #1619 keeps out of the central
//! dispatch file:
//!
//! - **Policy-filter free fns** — `rls_policy_filter`,
//!   `rls_policy_filter_for_kind`, `rls_is_enabled`, `node_passes_rls`,
//!   `edge_passes_rls`, the query-rewrite injectors (`inject_rls_filters`,
//!   `inject_rls_into_join`, `collect_join_side_policy`), and
//!   `apply_foreign_table_filters`.
//! - **Runtime accessor methods** — `is_rls_enabled`, `matching_rls_policies`,
//!   `matching_rls_policies_for_kind`, and the coupled FDW accessor
//!   `foreign_tables`.
//!
//! Names, signatures and visibility are preserved so the central dispatch and
//! sibling-file callers (including `crate::runtime::impl_core::rls_*` paths)
//! need no edits; `impl_core` re-exports the externally-referenced fns.
use super::execution_context::{current_auth_identity, current_tenant, row_policies_limit_caller};
use super::impl_core_outer_scope::{written_table, OuterScope};
use super::where_subquery::{any_expr, contains_subquery};
use super::*;
use reddb_rql::ast::{CreatePolicyQuery, Expr, Filter, PolicyAction, PolicyTargetKind};
use std::cell::RefCell;

/// A policy whose subqueries already ran, and the caller they ran for.
struct ResolvedPolicy {
    policy: Arc<CreatePolicyQuery>,
    identity: Option<(String, crate::auth::Role)>,
    tenant: Option<String>,
    /// The error message, when a subquery failed.
    using: Result<Filter, String>,
}

thread_local! {
    static RESOLVED: RefCell<Vec<Vec<ResolvedPolicy>>> = const { RefCell::new(Vec::new()) };
    static RESOLVING: RefCell<Vec<Arc<CreatePolicyQuery>>> = const { RefCell::new(Vec::new()) };
}

/// Keeps the results of policy subqueries for one statement, so that each
/// subquery runs once and every row is tested against the same result.
pub(crate) struct RowPolicyScope(());

impl RowPolicyScope {
    pub(crate) fn enter() -> Self {
        RESOLVED.with(|scopes| scopes.borrow_mut().push(Vec::new()));
        Self(())
    }
}

impl Drop for RowPolicyScope {
    fn drop(&mut self) {
        RESOLVED.with(|scopes| scopes.borrow_mut().pop());
    }
}

struct ResolvingPolicy;

impl ResolvingPolicy {
    /// `None` when this policy is already being resolved on this thread.
    fn enter(policy: &Arc<CreatePolicyQuery>) -> Option<Self> {
        RESOLVING.with(|active| {
            let mut active = active.borrow_mut();
            if active.iter().any(|other| Arc::ptr_eq(other, policy)) {
                return None;
            }
            active.push(Arc::clone(policy));
            Some(Self)
        })
    }
}

impl Drop for ResolvingPolicy {
    fn drop(&mut self) {
        RESOLVING.with(|active| active.borrow_mut().pop());
    }
}

fn filter_has_subquery(filter: &Filter) -> bool {
    any_expr(filter, &contains_subquery)
}

/// Decide the lists that a policy's subqueries filled. No rows means nothing
/// is listed: `NOT IN` is true, so a block list that is still empty does not
/// stop the table. Rows without a value, as from a misspelled column, are an
/// error.
fn settle_lists(expr: Expr) -> RedDBResult<Expr> {
    let settle = |part: Box<Expr>| settle_lists(*part).map(Box::new);
    Ok(match expr {
        Expr::BinaryOp { op, lhs, rhs, span } => Expr::BinaryOp {
            op,
            lhs: settle(lhs)?,
            rhs: settle(rhs)?,
            span,
        },
        Expr::UnaryOp { op, operand, span } => Expr::UnaryOp {
            op,
            operand: settle(operand)?,
            span,
        },
        Expr::InList {
            values, negated, ..
        } if values.is_empty() => Expr::lit(reddb_types::Value::Boolean(negated)),
        Expr::InList { ref values, .. }
            if values
                .iter()
                .all(|value| matches!(value, Expr::Literal { value, .. } if value.is_null())) =>
        {
            return Err(RedDBError::Query(
                "the list of a row policy has rows but no value".to_string(),
            ))
        }
        other => other,
    })
}

fn any_of(policies: Vec<Filter>) -> Option<Filter> {
    policies
        .into_iter()
        .reduce(|acc, f| Filter::Or(Box::new(acc), Box::new(f)))
}

/// The condition by which a query may read rows of `table`. `None` when no
/// policy admits this role.
fn select_policy(
    runtime: &RedDBRuntime,
    table: &str,
    role: Option<&str>,
) -> RedDBResult<Option<Filter>> {
    Ok(any_of(runtime.select_rls_policies(table, role)?)
        .map(|policy| super::masking::keep_row_policy(table, policy)))
}

/// The same for a read that runs without a nested statement. `None` too when a
/// policy has a subquery, which such a read cannot test.
pub(crate) fn plain_select_policy(
    runtime: &RedDBRuntime,
    table: &str,
) -> RedDBResult<Option<Filter>> {
    let role = current_auth_identity().map(|(_, role)| role.as_str().to_string());
    let policy = select_policy(runtime, table, role.as_deref())?;
    Ok(policy.filter(|policy| !filter_has_subquery(policy)))
}

/// Whether a condition only tests columns against literals. These conditions also
/// name the index to use.
fn is_plain(condition: &Filter) -> bool {
    match condition {
        Filter::And(left, right) | Filter::Or(left, right) => is_plain(left) && is_plain(right),
        Filter::Not(inner) => is_plain(inner),
        Filter::Compare { .. }
        | Filter::In { .. }
        | Filter::Between { .. }
        | Filter::IsNull(_)
        | Filter::IsNotNull(_)
        | Filter::Like { .. }
        | Filter::StartsWith { .. }
        | Filter::EndsWith { .. }
        | Filter::Contains { .. } => true,
        _ => false,
    }
}

/// Join a row policy to the condition of a statement: first the plain conditions
/// at its start, then the policy, then the rest in the order of the caller.
pub(crate) fn with_row_policy(condition: Option<Filter>, policy: Filter) -> Filter {
    fn split(filter: Filter, conditions: &mut Vec<Filter>) {
        match filter {
            Filter::And(left, right) => {
                split(*left, conditions);
                split(*right, conditions);
            }
            other => conditions.push(other),
        }
    }
    let and = |left, right| Filter::And(Box::new(left), Box::new(right));
    let Some(condition) = condition else {
        return policy;
    };
    if is_plain(&condition) {
        return and(condition, policy);
    }
    let mut conditions = Vec::new();
    split(condition, &mut conditions);
    let first = conditions
        .iter()
        .position(|condition| !is_plain(condition))
        .unwrap_or(0);
    conditions.insert(first, policy);
    conditions
        .into_iter()
        .reduce(and)
        .expect("it holds the policy")
}

/// The caller's role as policies name it.
fn policy_role() -> Option<String> {
    if super::execution_context::VisitorInsert::active() {
        Some("visitor".to_string())
    } else {
        current_auth_identity().map(|(_, role)| role.as_str().to_string())
    }
}

/// For row tests that cannot return an error: hide the rows and say so.
pub(crate) fn admitted<T: Default>(result: RedDBResult<T>) -> T {
    result.unwrap_or_else(|error| {
        tracing::error!(%error, "row policy could not be checked; its rows are hidden");
        T::default()
    })
}

/// Combine matching RLS policies for a table + action into a single
/// `Filter` suitable for AND-ing into a caller's `WHERE` clause.
///
/// Returns `None` when RLS is disabled or no policy admits the caller's
/// role — callers use that to short-circuit the mutation (for DELETE /
/// UPDATE we simply skip the operation, which PG expresses as "no rows
/// match the policy + predicate combination").
pub(crate) fn rls_policy_filter(
    runtime: &RedDBRuntime,
    table: &str,
    action: reddb_rql::ast::PolicyAction,
) -> RedDBResult<Option<reddb_rql::ast::Filter>> {
    rls_policy_filter_for_kind(
        runtime,
        table,
        action,
        reddb_rql::ast::PolicyTargetKind::Table,
    )
}

/// Kind-aware policy filter combiner (Phase 2.5.5 RLS universal).
/// Graph / vector / queue / timeseries scans pass the concrete kind;
/// policies targeting other kinds are ignored. Legacy Table-scoped
/// policies still apply cross-kind — callers register auto-tenancy
/// policies as Table today.
pub(crate) fn rls_policy_filter_for_kind(
    runtime: &RedDBRuntime,
    table: &str,
    action: reddb_rql::ast::PolicyAction,
    kind: reddb_rql::ast::PolicyTargetKind,
) -> RedDBResult<Option<reddb_rql::ast::Filter>> {
    if !rls_is_enabled(runtime, table) {
        return Ok(None);
    }
    runtime
        .resolved_rls_policies(table, policy_role().as_deref(), action, kind, false)
        .map(any_of)
}

/// Returns true when the table has RLS enforcement enabled. Convenience
/// shortcut so DML paths can gate the AND-combine work without reaching
/// into `runtime.inner.rls_enabled_tables` directly.
pub(crate) fn rls_is_enabled(runtime: &RedDBRuntime, table: &str) -> bool {
    if runtime
        .inner
        .rls_enabled_count
        .load(std::sync::atomic::Ordering::Acquire)
        == 0
    {
        return false;
    }
    runtime.inner.rls_enabled_tables.read().contains(table)
}

/// Whether the caller reads only a part of the rows of `table`. Listings and
/// plans then leave out what they count or take from all its rows: counting
/// with the policy would read the whole table each time.
pub(crate) fn caller_reads_a_part(runtime: &RedDBRuntime, table: &str) -> bool {
    !super::authz::privilege::caller_is_platform_admin() && rls_is_enabled(runtime, table)
}

pub(crate) fn entity_passes_rls_action(
    runtime: &RedDBRuntime,
    collection: &str,
    action: reddb_rql::ast::PolicyAction,
    entity: &crate::storage::unified::entity::UnifiedEntity,
) -> RedDBResult<bool> {
    if !row_policies_limit_caller() || !rls_is_enabled(runtime, collection) {
        return Ok(true);
    }
    let kind = entity_policy_target_kind(runtime, collection, entity);
    let Some(filter) = rls_policy_filter_for_kind(runtime, collection, action, kind)? else {
        return Ok(false);
    };
    Ok(crate::runtime::query_exec::evaluate_entity_filter_with_db(
        Some(&runtime.inner.db.snapshot()),
        entity,
        &filter,
        collection,
        collection,
    ))
}

/// Whether a policy lets the caller store this vector with this metadata.
pub(crate) fn vector_passes_rls(
    runtime: &RedDBRuntime,
    collection: &str,
    action: reddb_rql::ast::PolicyAction,
    vector: &crate::storage::unified::entity::UnifiedEntity,
    metadata: &crate::storage::Metadata,
) -> RedDBResult<bool> {
    if !row_policies_limit_caller() || !rls_is_enabled(runtime, collection) {
        return Ok(true);
    }
    let kind = reddb_rql::ast::PolicyTargetKind::Vectors;
    let Some(filter) = rls_policy_filter_for_kind(runtime, collection, action, kind)? else {
        return Ok(false);
    };
    Ok(crate::runtime::query_exec::evaluate_vector_filter(
        Some(&runtime.inner.db.snapshot()),
        vector,
        metadata,
        &filter,
        collection,
        collection,
    )
    .unwrap_or(false))
}

/// Whether a policy lets the caller store `entity` as the changed version of
/// `previous`. `metadata` is the new metadata, if the change touches it.
pub(crate) fn changed_entity_passes_rls(
    runtime: &RedDBRuntime,
    collection: &str,
    entity: &crate::storage::unified::entity::UnifiedEntity,
    previous: crate::storage::EntityId,
    metadata: Option<&crate::storage::Metadata>,
) -> RedDBResult<bool> {
    let action = reddb_rql::ast::PolicyAction::Update;
    if !matches!(entity.data, crate::storage::EntityData::Vector(_)) {
        return entity_passes_rls_action(runtime, collection, action, entity);
    }
    if !row_policies_limit_caller() || !rls_is_enabled(runtime, collection) {
        return Ok(true);
    }
    // The store still has the old metadata, under the number of the old version.
    let kept;
    let metadata = match metadata {
        Some(metadata) => metadata,
        None => {
            kept = runtime
                .db()
                .store()
                .try_get_metadata(collection, previous, usize::MAX)?
                .unwrap_or_default();
            &kept
        }
    };
    vector_passes_rls(runtime, collection, action, entity, metadata)
}

pub(super) fn entity_policy_target_kind(
    runtime: &RedDBRuntime,
    collection: &str,
    entity: &crate::storage::unified::entity::UnifiedEntity,
) -> reddb_rql::ast::PolicyTargetKind {
    use crate::storage::unified::entity::EntityKind;
    use reddb_rql::ast::PolicyTargetKind;

    match &entity.kind {
        EntityKind::GraphNode(_) => PolicyTargetKind::Nodes,
        EntityKind::GraphEdge(_) => PolicyTargetKind::Edges,
        EntityKind::Vector { .. } => PolicyTargetKind::Vectors,
        EntityKind::TimeSeriesPoint(_) => PolicyTargetKind::Points,
        EntityKind::QueueMessage { .. } => PolicyTargetKind::Messages,
        EntityKind::TableRow { .. }
            if runtime
                .db()
                .collection_contract_arc(collection)
                .is_some_and(|contract| {
                    contract.declared_model == crate::catalog::CollectionModel::Document
                }) =>
        {
            PolicyTargetKind::Documents
        }
        EntityKind::TableRow { .. } => PolicyTargetKind::Table,
    }
}

pub(crate) fn kv_watch_event_passes_rls(
    runtime: &RedDBRuntime,
    event: &crate::replication::cdc::KvWatchEvent,
) -> RedDBResult<bool> {
    use crate::storage::unified::entity::{EntityData, EntityKind, RowData, UnifiedEntity};
    use crate::storage::EntityId;
    use reddb_rql::ast::PolicyAction;
    use reddb_types::Value;
    use std::sync::Arc;

    if !row_policies_limit_caller() || !rls_is_enabled(runtime, &event.collection) {
        return Ok(true);
    }

    let table: Arc<str> = Arc::from(event.collection.as_str());
    let visible = |value: &crate::json::Value| {
        let Ok(value) = crate::application::entity::json_to_storage_value(value) else {
            return Ok(false);
        };
        let entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TableRow {
                table: Arc::clone(&table),
                row_id: 0,
            },
            EntityData::Row(RowData::with_names(
                vec![Value::text(event.key.clone()), value],
                vec!["key".to_string(), "value".to_string()],
            )),
        );
        entity_passes_rls_action(runtime, &event.collection, PolicyAction::Select, &entity)
    };

    if event.before.is_none() && event.after.is_none() {
        return Ok(false);
    }
    for value in event.before.iter().chain(event.after.iter()) {
        if !visible(value)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Per-entity gate used by the graph materialiser for `GraphNode`
/// entities. RLS is checked against the source collection with
/// `kind = Nodes`, which `matching_rls_policies_for_kind` resolves to
/// either `Nodes`-targeted policies or legacy `Table`-targeted ones
/// (for back-compat with auto-tenancy declarations). Cached per
/// collection so big graphs only resolve the policy chain once.
pub(crate) fn node_passes_rls(
    runtime: &RedDBRuntime,
    collection: &str,
    role: Option<&str>,
    cache: &mut std::collections::HashMap<String, Option<reddb_rql::ast::Filter>>,
    entity: &crate::storage::unified::entity::UnifiedEntity,
) -> RedDBResult<bool> {
    graph_entity_passes_rls(
        runtime,
        collection,
        role,
        cache,
        entity,
        PolicyTargetKind::Nodes,
    )
}

/// Edge counterpart of `node_passes_rls`. Same caching strategy with
/// `kind = Edges`.
pub(crate) fn edge_passes_rls(
    runtime: &RedDBRuntime,
    collection: &str,
    role: Option<&str>,
    cache: &mut std::collections::HashMap<String, Option<reddb_rql::ast::Filter>>,
    entity: &crate::storage::unified::entity::UnifiedEntity,
) -> RedDBResult<bool> {
    graph_entity_passes_rls(
        runtime,
        collection,
        role,
        cache,
        entity,
        PolicyTargetKind::Edges,
    )
}

fn graph_entity_passes_rls(
    runtime: &RedDBRuntime,
    collection: &str,
    role: Option<&str>,
    cache: &mut std::collections::HashMap<String, Option<Filter>>,
    entity: &crate::storage::unified::entity::UnifiedEntity,
    kind: PolicyTargetKind,
) -> RedDBResult<bool> {
    if !runtime.inner.rls_enabled_tables.read().contains(collection) {
        return Ok(true);
    }
    if !cache.contains_key(collection) {
        let policies =
            runtime.resolved_rls_policies(collection, role, PolicyAction::Select, kind, false)?;
        cache.insert(collection.to_string(), any_of(policies));
    }
    let Some(Some(filter)) = cache.get(collection) else {
        return Ok(false);
    };
    Ok(crate::runtime::query_exec::evaluate_entity_filter_with_db(
        Some(&runtime.inner.db.snapshot()),
        entity,
        filter,
        collection,
        collection,
    ))
}

/// RLS policy injection (Phase 2.5.2 PG parity).
///
/// Fetch every matching policy for the current thread-local role and
/// fold them into the query's filter. Semantics mirror PostgreSQL:
///
/// * Multiple policies on the same table combine with **OR** — a row is
///   visible if *any* policy admits it.
/// * The combined policy predicate is **AND**-ed into the caller's
///   existing `WHERE` clause so explicit predicates continue to trim
///   the policy-allowed set.
/// * No matching policies + RLS enabled = zero rows (PG's
///   restrictive-default). Callers get `None` and return an empty
///   `UnifiedResult` without ever dispatching the scan.
///
/// This runs only when `RuntimeInner::rls_enabled_tables` already
/// contains the table name — callers gate the hot path upfront to
/// avoid the lock acquisition on tables without RLS.
///
/// Returns `None` when no policy admits the current role; returns
/// `Some(mutated_table)` with policy filters folded in otherwise.
pub(crate) fn inject_rls_filters(
    runtime: &RedDBRuntime,
    frame: &dyn super::statement_frame::ReadFrame,
    mut table: reddb_rql::ast::TableQuery,
) -> RedDBResult<Option<reddb_rql::ast::TableQuery>> {
    // `None` role falls through to policies with no `TO role` clause.
    let role = frame.identity().map(|(_, role)| role);
    let role_str = role.map(|r| r.as_str().to_string());

    // Combine policy predicates with OR (PG's permissive default).
    let Some(combined) = select_policy(runtime, &table.table, role_str.as_deref())? else {
        // RLS enabled + no policy match = deny everything. Signal the
        // caller to short-circuit with an empty result set.
        return Ok(None);
    };

    fold_policy(&mut table, combined);
    Ok(Some(table))
}

fn fold_policy(table: &mut reddb_rql::ast::TableQuery, combined: Filter) {
    // AND into the caller's existing predicate. The predicate may live
    // in `where_expr` rather than `filter`: `resolve_table_expr_subqueries`
    // nulls `filter` whenever `where_expr` is present (the case for a
    // view body rewritten into `SELECT … WHERE …`). Folding only into
    // `filter` here would silently drop that `where_expr` predicate at
    // eval time because `effective_table_filter` prefers `filter` —
    // e.g. `WITHIN TENANT … SELECT * FROM <view>` would apply the
    // tenant policy but lose the view's own WHERE (#635).
    use reddb_rql::sql_lowering::{expr_to_filter, filter_to_expr};
    let had_where_expr = table.where_expr.is_some();
    let existing = table
        .filter
        .take()
        .or_else(|| table.where_expr.as_ref().map(expr_to_filter));
    let new_filter = with_row_policy(existing, combined);
    // Keep `where_expr` in lock-step with the merged `filter` so
    // whichever the executor consults sees the full predicate.
    if had_where_expr {
        table.where_expr = Some(filter_to_expr(&new_filter));
    }
    table.filter = Some(new_filter);
}

/// Apply per-table RLS to a `JoinQuery` by folding each side's policy
/// predicate into the join's outer filter. Walking the merged record
/// at the join layer (rather than mutating the per-side scan filter)
/// keeps the planner's strategy choice and per-side index selection
/// undisturbed — the policy predicate uses the qualified `t.col` form
/// that resolves cleanly against the merged record's keys. A policy that
/// looks for other spellings of a column needs the row of its own table, so
/// it stays with the scan of that side.
///
/// The side of an outer join that may be absent keeps its policy out of the
/// join: there it would also remove the rows without a match, whose columns of
/// that side are `NULL`. Every join strategy reads a table with a policy
/// through that policy, so a hidden row is the same as a missing one.
///
/// Returns `None` when a leaf that has to match has RLS enabled and no policy
/// admits the caller — the join short-circuits to an empty result.
pub(crate) fn inject_rls_into_join(
    runtime: &RedDBRuntime,
    frame: &dyn super::statement_frame::ReadFrame,
    mut join: reddb_rql::ast::JoinQuery,
) -> RedDBResult<Option<reddb_rql::ast::JoinQuery>> {
    let mut policy_filters: Vec<Filter> = Vec::new();
    if !collect_join_policies(runtime, frame, &mut join, &mut policy_filters)? {
        return Ok(None);
    }

    if policy_filters.is_empty() {
        return Ok(Some(join));
    }

    let combined = policy_filters
        .into_iter()
        .reduce(|acc, f| Filter::And(Box::new(acc), Box::new(f)))
        .expect("policy_filters non-empty");

    join.filter = Some(with_row_policy(join.filter.take(), combined));

    Ok(Some(join))
}

/// Collect the policies of the sides that must match.
fn collect_join_policies(
    runtime: &RedDBRuntime,
    frame: &dyn super::statement_frame::ReadFrame,
    join: &mut reddb_rql::ast::JoinQuery,
    out: &mut Vec<reddb_rql::ast::Filter>,
) -> RedDBResult<bool> {
    use reddb_rql::ast::JoinType;
    let (left, right) = match join.join_type {
        JoinType::Inner | JoinType::Cross => (true, true),
        JoinType::LeftOuter => (true, false),
        JoinType::RightOuter => (false, true),
        JoinType::FullOuter => (false, false),
    };
    Ok(
        (!left || collect_join_side_policy(runtime, frame, join.left.as_mut(), out)?)
            && (!right || collect_join_side_policy(runtime, frame, join.right.as_mut(), out)?),
    )
}

/// For each `Table` leaf reachable through nested joins, append the
/// RLS-policy filter (combined with OR across that side's matching
/// policies) into `out`. Returns `false` when a side has RLS enabled
/// but no policy admits the caller — the join must short-circuit.
fn collect_join_side_policy(
    runtime: &RedDBRuntime,
    frame: &dyn super::statement_frame::ReadFrame,
    expr: &mut reddb_rql::ast::QueryExpr,
    out: &mut Vec<reddb_rql::ast::Filter>,
) -> RedDBResult<bool> {
    use reddb_rql::ast::QueryExpr;
    match expr {
        QueryExpr::Table(t) => {
            if matches!(
                t.source,
                Some(
                    reddb_rql::ast::TableSource::Values { .. }
                        | reddb_rql::ast::TableSource::Unnest { .. }
                        | reddb_rql::ast::TableSource::Recursive { .. }
                )
            ) || !runtime.inner.rls_enabled_tables.read().contains(&t.table)
            {
                return Ok(true);
            }
            let role = frame.identity().map(|(_, role)| role);
            let role_str = role.map(|r| r.as_str().to_string());
            let Some(combined) = select_policy(runtime, &t.table, role_str.as_deref())? else {
                return Ok(false);
            };
            if super::rule_columns::needs_own_row(&combined) {
                fold_policy(t, combined);
            } else {
                out.push(combined);
            }
            Ok(true)
        }
        QueryExpr::Join(inner) => collect_join_policies(runtime, frame, inner, out),
        _ => Ok(true),
    }
}

/// Foreign-table post-scan filter application (Phase 3.2.2 PG parity).
///
/// Phase 3.2 FDW wrappers don't advertise filter pushdown, so the runtime
/// applies `WHERE` / `ORDER BY` / `LIMIT` / `OFFSET` after the wrapper
/// materialises all rows. Projections are best-effort — when the query
/// lists explicit columns we keep only those; a `SELECT *` keeps every
/// wrapper-emitted field verbatim.
///
/// When a wrapper later opts into pushdown (`supports_pushdown = true`)
/// the runtime will pass the compiled filter down instead of post-filtering.
pub(crate) fn apply_foreign_table_filters(
    records: Vec<crate::storage::query::unified::UnifiedRecord>,
    query: &reddb_rql::ast::TableQuery,
) -> crate::storage::query::unified::UnifiedResult {
    use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
    use reddb_rql::sql_lowering::{effective_table_filter, effective_table_projections};

    let filter = effective_table_filter(query);
    let projections = effective_table_projections(query);

    // Step 1 — WHERE. Reuse the cross-store evaluator so the semantics
    // match native-collection queries (same operators, same NULL handling).
    let mut filtered: Vec<_> = records
        .into_iter()
        .filter(|record| match &filter {
            Some(f) => {
                super::join_filter::evaluate_runtime_filter_with_db(None, record, f, None, None)
            }
            None => true,
        })
        .collect();

    // Step 2 — LIMIT / OFFSET. Applied after filter to match SQL semantics.
    if let Some(offset) = query.offset {
        let offset = offset as usize;
        if offset >= filtered.len() {
            filtered.clear();
        } else {
            filtered.drain(0..offset);
        }
    }
    if let Some(limit) = query.limit {
        filtered.truncate(limit as usize);
    }

    // Step 3 — columns list. `SELECT *` (no explicit projections) keeps
    // the wrapper's column set; an explicit list trims to those names.
    let columns: Vec<String> = if projections.is_empty() {
        // The columns of the first row in its order, then those that only
        // later rows have.
        let first = filtered.first().map(|row| row.column_names());
        let mut columns: Vec<String> = first
            .iter()
            .flatten()
            .map(|name| name.to_string())
            .collect();
        for name in UnifiedRecord::names_of_all(&filtered) {
            if !columns.contains(&name) {
                columns.push(name);
            }
        }
        columns
    } else {
        projections
            .iter()
            .map(super::join_filter::projection_name)
            .collect()
    };

    let mut result = UnifiedResult::empty();
    result.columns = columns;
    result.records = filtered;
    result
}

impl RedDBRuntime {
    /// SELECT and JOIN use the relational AST for both tables and documents.
    /// Resolve the policy kind from the declared collection model.
    fn select_rls_policies(
        &self,
        table: &str,
        role: Option<&str>,
    ) -> RedDBResult<Vec<reddb_rql::ast::Filter>> {
        let kind = if self
            .db()
            .collection_contract_arc(table)
            .is_some_and(|contract| {
                contract.declared_model == crate::catalog::CollectionModel::Document
            }) {
            PolicyTargetKind::Documents
        } else {
            PolicyTargetKind::Table
        };
        self.resolved_rls_policies(table, role, PolicyAction::Select, kind, true)
    }

    /// Whether a row policy with a subquery, a secret or an embedding was ever
    /// loaded. Its result depends on more than the tables that the statement
    /// names, so results are not cached.
    pub(crate) fn has_subquery_policies(&self) -> bool {
        self.inner
            .rls_subquery_policies
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(super) fn note_subquery_policy(&self, policy: &CreatePolicyQuery) {
        if filter_has_subquery(&policy.using)
            || any_expr(&policy.using, &super::statement_values::needs_preparation)
        {
            self.inner
                .rls_subquery_policies
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    /// A scope for a loop that tests rows outside of a SQL statement.
    pub(crate) fn row_policy_scope(&self) -> Option<RowPolicyScope> {
        (self.has_subquery_policies() && RESOLVED.with(|scopes| scopes.borrow().is_empty()))
            .then(RowPolicyScope::enter)
    }

    /// Run the subqueries of the policies that `actions` on `table` will check.
    /// Call it before taking locks or scanning, and keep the scope until the
    /// last row is tested.
    pub(crate) fn prepare_row_policies(
        &self,
        table: &str,
        actions: &[PolicyAction],
    ) -> RedDBResult<Option<RowPolicyScope>> {
        if !self.has_subquery_policies() || !self.is_rls_enabled(table) {
            return Ok(None);
        }
        let scope = self.row_policy_scope();
        let role = policy_role();
        let policies: Vec<_> = self
            .inner
            .rls_policies
            .read()
            .iter()
            .filter(|((collection, _), policy)| {
                collection == table
                    && policy
                        .role
                        .as_deref()
                        .is_none_or(|r| Some(r) == role.as_deref())
                    && actions
                        .iter()
                        .any(|action| policy.action.is_none_or(|a| a == *action))
            })
            .map(|(_, policy)| Arc::clone(policy))
            .collect();
        for policy in &policies {
            self.resolved_rls_policy(policy, false)?;
        }
        Ok(scope)
    }

    /// [`Self::prepare_row_policies`] for paths that test rows with
    /// [`entity_passes_rls_action`], which admits a caller whom no policy limits.
    pub(crate) fn prepare_entity_policies(
        &self,
        table: &str,
        actions: &[PolicyAction],
    ) -> RedDBResult<Option<RowPolicyScope>> {
        if !self.has_subquery_policies() || !row_policies_limit_caller() {
            return Ok(None);
        }
        self.prepare_row_policies(table, actions)
    }

    /// [`Self::prepare_row_policies`] for reads of many collections, as far as
    /// the caller may read them. A policy that fails is an error when the caller
    /// named the collection. Otherwise it is an error for the rows it protects,
    /// so that one table cannot stop every search.
    pub(crate) fn prepare_read_policies(
        &self,
        named: Option<&[String]>,
    ) -> RedDBResult<Option<RowPolicyScope>> {
        if !self.has_subquery_policies() {
            return Ok(None);
        }
        let named = named.filter(|names| !names.is_empty());
        let scope = self.row_policy_scope();
        let tables: Vec<_> = self
            .inner
            .rls_enabled_tables
            .read()
            .iter()
            .filter(|table| {
                named.is_none_or(|names| names.iter().any(|name| name.trim() == table.as_str()))
            })
            .cloned()
            .collect();
        for table in tables {
            if self.search_collection_visible(&table) {
                let prepared = self.prepare_row_policies(&table, &[PolicyAction::Select]);
                if named.is_some() {
                    prepared?;
                }
            }
        }
        Ok(scope)
    }

    /// The policy's predicate with its subqueries replaced by their results.
    /// Every enforcement path gets its policies from here. Only a SELECT can
    /// bind EXISTS to its rows; anywhere else it is an error.
    fn resolved_rls_policy(
        &self,
        policy: &Arc<CreatePolicyQuery>,
        binds_exists: bool,
    ) -> RedDBResult<Filter> {
        if !self.has_subquery_policies() {
            return Ok((*policy.using).clone());
        }
        super::statement_values::prepare_condition(&policy.using)?;
        if !filter_has_subquery(&policy.using) {
            return Ok((*policy.using).clone());
        }
        let identity = current_auth_identity();
        let tenant = current_tenant();
        let known = RESOLVED.with(|scopes| {
            scopes
                .borrow()
                .last()?
                .iter()
                .find(|known| {
                    Arc::ptr_eq(&known.policy, policy)
                        && known.identity == identity
                        && known.tenant == tenant
                })
                .map(|known| known.using.clone())
        });
        let using = match known {
            Some(using) => using.map_err(RedDBError::Query)?,
            None => {
                let using = self.run_policy_subqueries(policy);
                RESOLVED.with(|scopes| {
                    if let Some(scope) = scopes.borrow_mut().last_mut() {
                        scope.push(ResolvedPolicy {
                            policy: Arc::clone(policy),
                            identity,
                            tenant,
                            using: using.as_ref().cloned().map_err(|e| e.to_string()),
                        });
                    }
                });
                using?
            }
        };
        if !binds_exists && filter_has_subquery(&using) {
            return Err(RedDBError::Query(format!(
                "row policy '{}' on '{}' uses EXISTS, which only SELECT supports; use IN (SELECT ...)",
                policy.name, policy.table
            )));
        }
        Ok(using)
    }

    /// Run a policy's subqueries with the permissions and the snapshot of the
    /// statement that is being checked. They read stored values, also of a
    /// column that is masked for the caller, like the rest of the policy.
    fn run_policy_subqueries(&self, policy: &Arc<CreatePolicyQuery>) -> RedDBResult<Filter> {
        use reddb_rql::sql_lowering::{expr_to_filter, filter_to_expr};

        let Some(_resolving) = ResolvingPolicy::enter(policy) else {
            return Err(RedDBError::Query(format!(
                "infinite recursion detected in row policy '{}' on '{}'",
                policy.name, policy.table
            )));
        };
        // A scan can need the exclusive lock, which this thread could then
        // never get.
        if self
            .db()
            .store()
            .vault_publication_lock
            .is_shared_owned_by_current_thread()
        {
            return Err(RedDBError::Internal(format!(
                "row policy '{}' on '{}' was not resolved before the write",
                policy.name, policy.table
            )));
        }
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let _snapshot = super::impl_core::CurrentSnapshotGuard::install(snapshot);
        let using = filter_to_expr(&policy.using);
        self.check_subquery_privileges(&using)?;
        let masking = super::masking::SuspendedMasking::enter();
        let target = written_table(&policy.table, None);
        self.resolve_where_subqueries(using, &OuterScope::of([&target]), &self.ai_scope())
            .and_then(settle_lists)
            .map(|using| expr_to_filter(&using))
            .map_err(|error| match error {
                RedDBError::Query(_) if masking.hides_columns() => RedDBError::Query(format!(
                    "row policy '{}' on '{}' could not be evaluated",
                    policy.name, policy.table
                )),
                error => error,
            })
    }

    /// Access the shared `ForeignTableRegistry` (Phase 3.2 PG parity).
    ///
    /// Callers use this to check whether a table name is a registered
    /// foreign table (`registry.is_foreign_table(name)`) and, if so, to
    /// scan it (`registry.scan(name)`). The read-path rewriter consults
    /// this before dispatching into native-collection lookup.
    pub fn foreign_tables(&self) -> Arc<crate::storage::fdw::ForeignTableRegistry> {
        Arc::clone(&self.inner.foreign_tables)
    }

    /// Is Row-Level Security enabled for this table? (Phase 2.5 PG parity)
    pub fn is_rls_enabled(&self, table: &str) -> bool {
        if self
            .inner
            .rls_enabled_count
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
        {
            return false;
        }
        self.inner.rls_enabled_tables.read().contains(table)
    }

    /// Whether the tenant column alone decides which rows of `table` can be read.
    pub(super) fn only_the_tenant_limits_reads(&self, table: &str) -> bool {
        !self.inner.rls_requires_policy.read().contains(table)
            && self
                .inner
                .rls_policies
                .read()
                .iter()
                .all(|((name, _), policy)| {
                    name != table
                        || policy.name == "__tenant_iso"
                        || policy
                            .action
                            .is_some_and(|action| action != PolicyAction::Select)
                })
    }

    /// Collect the USING predicates that apply to this `(table, role, action)`.
    ///
    /// Returned filters should be OR-combined (a row passes RLS when *any*
    /// matching policy accepts it) and then AND-ed into the query's WHERE.
    /// When the table has RLS disabled this returns an empty Vec — callers
    /// can fast-path back to the unfiltered read.
    pub fn matching_rls_policies(
        &self,
        table: &str,
        role: Option<&str>,
        action: reddb_rql::ast::PolicyAction,
    ) -> Vec<reddb_rql::ast::Filter> {
        // Default kind = Table preserves the pre-Phase-2.5.5 behaviour:
        // callers that don't name a kind only see Table-scoped
        // policies (which is what execute SELECT / UPDATE / DELETE
        // expect).
        self.matching_rls_policies_for_kind(
            table,
            role,
            action,
            reddb_rql::ast::PolicyTargetKind::Table,
        )
    }

    /// Kind-aware variant used by cross-model scans (Phase 2.5.5).
    ///
    /// Graph scans request `Nodes` / `Edges`, vector ANN requests
    /// `Vectors`, queue consumers request `Messages`, and timeseries
    /// range scans request `Points`. Policies tagged with a
    /// different kind are skipped so a graph-scoped policy doesn't
    /// accidentally gate a table SELECT on the same collection.
    pub fn matching_rls_policies_for_kind(
        &self,
        table: &str,
        role: Option<&str>,
        action: reddb_rql::ast::PolicyAction,
        kind: reddb_rql::ast::PolicyTargetKind,
    ) -> Vec<reddb_rql::ast::Filter> {
        self.applicable_rls_policies(table, role, action, kind, |policy| {
            Ok((*policy.using).clone())
        })
        .unwrap_or_default()
    }

    /// [`Self::matching_rls_policies_for_kind`] ready to test rows: their
    /// subqueries have run.
    fn resolved_rls_policies(
        &self,
        table: &str,
        role: Option<&str>,
        action: PolicyAction,
        kind: PolicyTargetKind,
        binds_exists: bool,
    ) -> RedDBResult<Vec<Filter>> {
        let policies = self.applicable_rls_policies(table, role, action, kind, |policy| {
            // The policy can be older than the type of the column.
            if super::text_comparison::refuse_policy(&self.db(), policy, false).is_some() {
                return Err(RedDBError::Query(format!(
                    "row policy '{}' on '{}' compares a column with a value of another type",
                    policy.name, policy.table
                )));
            }
            let mut using = self.resolved_rls_policy(policy, binds_exists)?;
            super::rule_columns::with_statement_names(&self.db(), table, &policy.name, &mut using);
            // With the type of a virtual column, while the policy still names it.
            super::query_exec::bind_typed_filter(&self.db(), table, table, &mut using);
            let mut using = super::virtual_columns::expand_in_policy(self, table, using)?;
            // Paths that test one row at a time don't know the column types.
            super::query_exec::bind_typed_filter(&self.db(), table, table, &mut using);
            let using = super::policy_objects::with_its_objects(&self.db(), table, using);
            Ok(super::rule_columns::guarded(using))
        })?;
        Ok(any_of(policies)
            .map(|policy| super::rule_columns::with_other_spellings(&self.db(), table, policy))
            .into_iter()
            .collect())
    }

    fn applicable_rls_policies(
        &self,
        table: &str,
        role: Option<&str>,
        action: PolicyAction,
        kind: PolicyTargetKind,
        using: impl Fn(&Arc<CreatePolicyQuery>) -> RedDBResult<Filter>,
    ) -> RedDBResult<Vec<Filter>> {
        if !self.is_rls_enabled(table) {
            return Ok(Vec::new());
        }
        let mut tenant = None;
        let mut allowed = Vec::new();
        // Collected first: a policy's subquery reads this map again.
        for ((collection, name), policy) in self.inner.rls_policies.read().iter() {
            if collection != table {
                continue;
            }
            if name == "__tenant_iso" {
                tenant = Some(Arc::clone(policy));
                continue;
            }
            if (policy.target_kind == kind || policy.target_kind == PolicyTargetKind::Table)
                && policy.action.is_none_or(|a| a == action)
                && policy
                    .role
                    .as_deref()
                    .is_none_or(|r| Some(r) == role || r.eq_ignore_ascii_case("public"))
            {
                allowed.push(Arc::clone(policy));
            }
        }
        let allowed = allowed
            .iter()
            .map(&using)
            .collect::<RedDBResult<Vec<_>>>()?;
        let Some(tenant) = tenant else {
            return Ok(allowed);
        };
        let tenant = using(&tenant)?;
        Ok(match any_of(allowed) {
            Some(user) => vec![Filter::And(Box::new(tenant), Box::new(user))],
            None if !self.inner.rls_requires_policy.read().contains(table) => vec![tenant],
            None => Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::masking::tests::{as_user, setup_auth_runtime};
    use crate::auth::Role;

    /// The answer depends only on the rows that the policy admits.
    #[test]
    fn conditions_run_in_a_fixed_order() {
        const CHECK: &str = "{t}note LIKE '{g}%' AND CAST({t}note AS INT) = 1";
        let statements = [
            "SELECT id FROM {n} WHERE {c}",
            "SELECT id FROM {n} WHERE CAST(note AS INT) = 1 AND note LIKE '{g}%'",
            "SELECT id FROM {n} WHERE id > 0 AND CASE WHEN note LIKE '{g}%' THEN CAST(note AS INT) ELSE 1 END = 7",
            "SELECT id FROM {n} WHERE id = 9 OR ({c})",
            "SELECT COUNT(*) AS n FROM {n} WHERE {c}",
            "SELECT own.id FROM own JOIN {n} ON own.id = {n}.id WHERE {j}",
            "SELECT id FROM own WHERE id IN (SELECT id FROM {n} WHERE {c})",
            "SELECT id FROM own WHERE EXISTS (SELECT 1 FROM {n} WHERE {n}.id = own.id AND {j})",
            "SELECT id FROM own GROUP BY id HAVING EXISTS (SELECT 1 FROM {n} WHERE {n}.id = own.id AND {j})",
            "SELECT org FROM {n} GROUP BY org HAVING MIN(CASE WHEN note LIKE '{g}%' THEN CAST(note AS INT) ELSE 1 END) = 1",
            "SELECT CASE WHEN note LIKE '{g}%' THEN CAST(note AS INT) ELSE 1 END AS n FROM {n}",
            "SELECT id FROM {n} ORDER BY CASE WHEN note LIKE '{g}%' THEN CAST(note AS INT) ELSE 1 END",
            "UPDATE {n} SET org = 'a' WHERE {c}",
            "INSERT INTO {n} (id, org, note, closed) VALUES (1, 'a', 'x', FALSE) ON CONFLICT (id) DO UPDATE SET org = 'a' WHERE {j}",
            "INSERT INTO {n} (id, org, note, closed) VALUES (2, 'a', 'x', FALSE) ON CONFLICT (id) DO UPDATE SET org = 'a' WHERE {j}",
            "INSERT INTO {n} (id, org, note, closed) VALUES (3, 'a', 'x', FALSE) ON CONFLICT (id) DO UPDATE SET org = 'a' WHERE {j}",
            "DELETE FROM {n} WHERE {c}",
            "DELETE FROM own WHERE EXISTS (SELECT 1 FROM {n} WHERE {n}.id = own.id AND {j})",
        ];
        let (runtime, _auth) = setup_auth_runtime();
        let admin = |sql: &str| {
            as_user("admin", Role::Admin, || runtime.execute_query(sql)).expect(sql);
        };
        admin("CREATE TABLE own (id INT)");
        admin("INSERT INTO own (id) VALUES (1), (2), (3)");
        let policies = [
            ("plain", "org = 'a'"),
            ("indexed", "org = 'a'"),
            ("computed", "LOWER(org) = 'a'"),
            // Unknown for row 3.
            ("unknown", "NOT closed"),
        ];
        for (table, policy) in policies {
            admin(&format!(
                "CREATE TABLE {table} (id INT, org TEXT, note TEXT, closed BOOLEAN)"
            ));
            admin(&format!(
                "INSERT INTO {table} (id, org, note, closed) VALUES (1, 'a', 'seen', FALSE), (2, 'b', 'other', TRUE), (3, NULL, 'none', NULL)"
            ));
            admin(&format!("CREATE UNIQUE INDEX {table}_id ON {table} (id)"));
            admin(&format!("CREATE POLICY few ON {table} USING ({policy})"));
            admin(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"));
        }
        let mut wrong = Vec::new();
        admin("CREATE INDEX by_note ON indexed (note) USING BTREE");
        for (table, _) in policies {
            for statement in statements {
                let answer = |start: &str| {
                    let sql = statement
                        .replace("{c}", &CHECK.replace("{t}", ""))
                        .replace("{j}", &CHECK.replace("{t}", "{n}."))
                        .replace("{n}", table)
                        .replace("{g}", start);
                    as_user("writer", Role::Write, || runtime.execute_query(&sql))
                        .map(|result| result.result.records.len())
                        .map_err(|error| error.to_string())
                };
                let expected = answer("nothing");
                for start in ["other", "none"] {
                    let answered = answer(start);
                    if answered != expected {
                        wrong.push(format!("{table}, {start}: {statement}: {answered:?}"));
                    }
                }
                // Elsewhere a value that cannot be computed counts as NULL.
                let refused = !["HAVING MIN", "SELECT CASE", "ORDER BY", "(2,", "(3,"]
                    .iter()
                    .any(|part| statement.contains(part));
                if answer("seen").is_err() != refused {
                    wrong.push(format!("{table}: {statement}: {:?}", answer("seen")));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join(" || "));
    }

    /// Plain conditions at the start keep their place and still name the index.
    #[test]
    fn plain_conditions_stay_before_the_row_policy() {
        use super::with_row_policy;
        use reddb_rql::ast::{CompareOp, Expr, FieldRef, Filter};
        use reddb_types::Value;

        let plain = |column: &str| Filter::IsNotNull(FieldRef::column("", column));
        let failing = |column: &str| Filter::CompareExpr {
            lhs: Expr::col(FieldRef::column("", column)),
            op: CompareOp::Eq,
            rhs: Expr::lit(Value::Integer(1)),
        };
        let and = |left, right| Filter::And(Box::new(left), Box::new(right));
        let join = |condition| with_row_policy(condition, plain("policy"));
        assert_eq!(join(None), plain("policy"));
        let both = and(plain("a"), plain("b"));
        assert_eq!(join(Some(both.clone())), and(both, plain("policy")));
        assert_eq!(
            join(Some(and(plain("a"), and(failing("b"), plain("c"))))),
            and(
                and(and(plain("a"), plain("policy")), failing("b")),
                plain("c")
            )
        );
    }
}
