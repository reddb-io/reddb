//! Free IAM/policy-column helpers extracted from `impl_core` (issue
//! #1622, PRD #1619). These pure functions back the query privilege
//! gates ([`super::privilege`]) and relational SELECT/JOIN column
//! authorization ([`super::projection`]); they moved together with their
//! consumers because the gates depend on them. Behaviour-preserving move.
use super::super::*;
use reddb_types::encoding::hex;

/// Translate a parsed GRANT into a synthetic IAM policy whose id
/// starts with `_grant_<unique>`. PUBLIC is represented as an
/// implicit IAM group; legacy GROUP grants are still rejected by the
/// grant store and are not translated here.
pub(crate) fn grant_to_iam_policy(
    principal: &crate::auth::privileges::GrantPrincipal,
    resource: &crate::auth::privileges::Resource,
    actions: &[crate::auth::privileges::Action],
    tenant: Option<&str>,
) -> Option<crate::auth::policies::Policy> {
    use crate::auth::policies::{
        compile_action, ActionPattern, Effect, Policy, ResourcePattern, Statement,
    };
    use crate::auth::privileges::{Action, GrantPrincipal, Resource};

    if matches!(principal, GrantPrincipal::Group(_)) {
        return None;
    }

    let now = crate::auth::now_ms();
    let id = grant_policy_id(now);

    let resource_str = match resource {
        Resource::Database => "table:*".to_string(),
        Resource::Schema(s) => format!("table:{s}.*"),
        Resource::Table { schema, table } => match schema {
            Some(s) => format!("table:{s}.{table}"),
            None => format!("table:{table}"),
        },
        Resource::Function { schema, name } => match schema {
            Some(s) => format!("function:{s}.{name}"),
            None => format!("function:{name}"),
        },
    };

    // Compile actions — fall back to `*` only when the grant included
    // `Action::All`. Map every other action keyword to its lowercase
    // form so it lines up with the kernel's allowlist. `Action::Unmask` is
    // evaluated directly against the ACL store and must not synthesize a
    // deny-by-default IAM policy.
    let action_patterns: Vec<ActionPattern> = if actions.contains(&Action::All) {
        vec![ActionPattern::Wildcard]
    } else {
        actions
            .iter()
            .filter(|a| **a != Action::Unmask)
            .map(|a| compile_action(&a.as_str().to_ascii_lowercase()))
            .collect()
    };
    if action_patterns.is_empty() {
        return None;
    }

    // Inline resource compilation matching the kernel's `compile_resource`:
    //   * `*` → wildcard
    //   * contains `*` → glob
    //   * `kind:name` → exact
    let resource_patterns = if resource_str == "*" {
        vec![ResourcePattern::Wildcard]
    } else if resource_str.contains('*') {
        vec![ResourcePattern::Glob(resource_str.clone())]
    } else if let Some((kind, name)) = resource_str.split_once(':') {
        vec![ResourcePattern::Exact {
            kind: kind.to_string(),
            name: name.to_string(),
        }]
    } else {
        vec![ResourcePattern::Wildcard]
    };

    let policy = Policy {
        id,
        version: 1,
        tenant: tenant.map(|t| t.to_string()),
        created_at: now,
        updated_at: now,
        statements: vec![Statement {
            sid: None,
            effect: Effect::Allow,
            actions: action_patterns,
            resources: resource_patterns,
            condition: None,
        }],
    };
    if policy.validate().is_err() {
        return None;
    }
    Some(policy)
}

// Clock resolution cannot be the uniqueness boundary for independent grants.
fn grant_policy_id(now_ms: u128) -> String {
    let entropy = hex::encode(crate::auth::store::random_bytes(16));
    format!("_grant_{now_ms:x}_{entropy}")
}

#[cfg(test)]
mod grant_identity_tests {
    #[test]
    fn grant_policy_ids_remain_distinct_with_frozen_clock() {
        let mut ids = std::collections::HashSet::new();
        for _ in 0..128 {
            assert!(
                ids.insert(super::grant_policy_id(1_000)),
                "independent GRANT policies must not overwrite each other within one millisecond"
            );
        }
    }
}

/// Coerce a `key => <number>` table-function named argument into a positive
/// iteration count for the centrality TVFs (issue #797). The parser lexes all
/// named values as `f64`, so an integral, finite, strictly-positive value is
/// required here; anything else (fractional, zero, negative, NaN/inf) is a
/// clear query error. `func` names the function for the message.
pub(crate) fn parse_positive_iterations(func: &str, value: &f64) -> RedDBResult<usize> {
    if !value.is_finite() || *value < 1.0 || value.fract() != 0.0 {
        return Err(RedDBError::Query(format!(
            "table function '{func}' max_iterations must be a positive integer, got {value}"
        )));
    }
    Ok(*value as usize)
}

pub(crate) fn legacy_action_to_iam(action: crate::auth::privileges::Action) -> &'static str {
    use crate::auth::privileges::Action;
    match action {
        Action::Select => "select",
        Action::Insert => "insert",
        Action::Update => "update",
        Action::Delete => "delete",
        Action::Truncate => "truncate",
        Action::References => "references",
        Action::Execute => "execute",
        Action::Usage => "usage",
        Action::Unmask => "unmask",
        Action::All => "*",
    }
}

pub(crate) fn update_set_target_columns(query: &reddb_rql::ast::UpdateQuery) -> Vec<String> {
    let mut columns = Vec::new();
    for (column, _) in &query.assignment_exprs {
        if !columns.iter().any(|seen| seen == column) {
            columns.push(column.clone());
        }
    }
    columns
}

/// The UPDATE that `ON CONFLICT DO UPDATE` stands for, to check its rights.
/// What the statement reads is checked with the INSERT.
pub(crate) fn update_of_upsert(
    insert: &reddb_rql::ast::InsertQuery,
) -> Option<reddb_rql::ast::UpdateQuery> {
    let reddb_rql::ast::OnConflictAction::DoUpdate { assignments, .. } =
        &insert.on_conflict.as_ref()?.action
    else {
        return None;
    };
    Some(reddb_rql::ast::UpdateQuery {
        table: insert.table.clone(),
        source: None,
        target: Default::default(),
        assignment_exprs: assignments.clone(),
        compound_assignment_ops: vec![None; assignments.len()],
        assignments: Vec::new(),
        where_expr: None,
        filter: None,
        ttl_ms: None,
        expires_at_ms: None,
        with_metadata: Vec::new(),
        returning: None,
        keyword_names: Vec::new(),
        claim_limit: None,
        claim_exact: false,
        order_by: Vec::new(),
        limit: None,
        suppress_events: insert.suppress_events,
    })
}

pub(crate) fn column_access_request_for_table_update(
    table_name: &str,
    columns: Vec<String>,
) -> crate::auth::ColumnAccessRequest {
    match table_name.split_once('.') {
        Some((schema, table)) => {
            crate::auth::ColumnAccessRequest::update(table.to_string(), columns)
                .with_schema(schema.to_string())
        }
        None => crate::auth::ColumnAccessRequest::update(table_name.to_string(), columns),
    }
}

pub(crate) fn column_access_request_for_table_select(
    table_name: &str,
    columns: Vec<String>,
) -> crate::auth::ColumnAccessRequest {
    match table_name.split_once('.') {
        Some((schema, table)) => {
            crate::auth::ColumnAccessRequest::select(table.to_string(), columns)
                .with_schema(schema.to_string())
        }
        None => crate::auth::ColumnAccessRequest::select(table_name.to_string(), columns),
    }
}

pub(crate) fn update_returning_columns_for_policy(
    runtime: &RedDBRuntime,
    query: &reddb_rql::ast::UpdateQuery,
) -> Option<Vec<String>> {
    let items = query.returning.as_ref()?;
    let mut columns = Vec::new();
    let project_all = items
        .iter()
        .any(|item| matches!(item, reddb_rql::ast::ReturningItem::All));
    if project_all {
        collect_returning_star_columns(runtime, query, &mut columns);
    } else {
        for item in items {
            let reddb_rql::ast::ReturningItem::Column(column) = item else {
                continue;
            };
            push_returning_policy_column(&mut columns, column);
        }
    }
    // `*` reads the collection, also one without named columns.
    (project_all || !columns.is_empty()).then_some(columns)
}

pub(crate) fn collect_returning_star_columns(
    runtime: &RedDBRuntime,
    query: &reddb_rql::ast::UpdateQuery,
    columns: &mut Vec<String>,
) {
    let store = runtime.db().store();
    let Some(manager) = store.get_collection(&query.table) else {
        return;
    };
    if let Some(schema) = manager.column_schema() {
        for column in schema.iter() {
            push_returning_policy_column(columns, column);
        }
    }
    for entity in manager.query_all(|_| true) {
        if !returning_entity_matches_update_target(&entity, query.target) {
            continue;
        }
        match &entity.data {
            crate::storage::EntityData::Row(row) => {
                for (column, _) in row.iter_fields() {
                    push_returning_policy_column(columns, column);
                }
            }
            crate::storage::EntityData::Node(node) => {
                push_returning_policy_column(columns, "label");
                push_returning_policy_column(columns, "node_type");
                for column in node.properties.keys() {
                    push_returning_policy_column(columns, column);
                }
            }
            crate::storage::EntityData::Edge(edge) => {
                push_returning_policy_column(columns, "label");
                push_returning_policy_column(columns, "from_rid");
                push_returning_policy_column(columns, "to_rid");
                push_returning_policy_column(columns, "weight");
                for column in edge.properties.keys() {
                    push_returning_policy_column(columns, column);
                }
            }
            _ => {}
        }
    }
}

pub(crate) fn push_returning_policy_column(columns: &mut Vec<String>, column: &str) {
    if returning_public_envelope_column(column) {
        return;
    }
    if !columns.iter().any(|seen| seen == column) {
        columns.push(column.to_string());
    }
}

pub(crate) fn returning_public_envelope_column(column: &str) -> bool {
    matches!(
        column.to_ascii_lowercase().as_str(),
        "rid" | "rcollection" | "rkind" | "rtenant" | "rcreated_at" | "rupdated_at"
    )
}

pub(crate) fn returning_entity_matches_update_target(
    entity: &crate::storage::UnifiedEntity,
    target: reddb_rql::ast::UpdateTarget,
) -> bool {
    use reddb_rql::ast::UpdateTarget;
    match target {
        UpdateTarget::Rows => {
            matches!(returning_row_item_kind(entity), Some(ReturningRowKind::Row))
        }
        UpdateTarget::Documents => {
            matches!(
                returning_row_item_kind(entity),
                Some(ReturningRowKind::Document)
            )
        }
        UpdateTarget::Kv => matches!(returning_row_item_kind(entity), Some(ReturningRowKind::Kv)),
        UpdateTarget::Nodes => matches!(
            (&entity.kind, &entity.data),
            (
                crate::storage::EntityKind::GraphNode(_),
                crate::storage::EntityData::Node(_)
            )
        ),
        UpdateTarget::Edges => matches!(
            (&entity.kind, &entity.data),
            (
                crate::storage::EntityKind::GraphEdge(_),
                crate::storage::EntityData::Edge(_)
            )
        ),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReturningRowKind {
    Row,
    Document,
    Kv,
}

pub(crate) fn returning_row_item_kind(
    entity: &crate::storage::UnifiedEntity,
) -> Option<ReturningRowKind> {
    let row = entity.data.as_row()?;
    let is_kv = row.iter_fields().all(|(column, _)| {
        column.eq_ignore_ascii_case("key") || column.eq_ignore_ascii_case("value")
    });
    if is_kv {
        return Some(ReturningRowKind::Kv);
    }
    let is_document = row
        .iter_fields()
        .any(|(_, value)| matches!(value, reddb_types::Value::Json(_)));
    if is_document {
        Some(ReturningRowKind::Document)
    } else {
        Some(ReturningRowKind::Row)
    }
}

pub(crate) fn requested_table_columns_for_policy(
    table: &reddb_rql::ast::TableQuery,
) -> Vec<String> {
    let mut columns = std::collections::BTreeSet::new();
    for projection in reddb_rql::sql_lowering::effective_table_projections(table) {
        collect_projection_columns(
            &projection,
            &table.table,
            table.alias.as_deref(),
            &mut columns,
        );
    }
    collect_clause_columns(table, &mut columns);
    columns.into_iter().collect()
}

/// Every column that a SELECT reads outside its projection. The statement
/// gate and the relational read path both use this, so a column that a user
/// may not read can't be filtered, grouped or sorted by at any depth.
pub(crate) fn collect_clause_columns(
    table: &reddb_rql::ast::TableQuery,
    columns: &mut std::collections::BTreeSet<String>,
) {
    use reddb_rql::sql_lowering::{
        effective_table_filter, effective_table_group_by_exprs, effective_table_having_filter,
    };

    let table_name = table.table.as_str();
    let table_alias = table.alias.as_deref();
    if let Some(filter) = effective_table_filter(table) {
        collect_filter_columns(&filter, table_name, table_alias, columns);
    }
    for expr in effective_table_group_by_exprs(table) {
        collect_expr_columns(&expr, table_name, table_alias, columns);
    }
    for expr in table
        .distinct_on
        .iter()
        .chain(table.grouping_sets.iter().flatten())
    {
        collect_expr_columns(expr, table_name, table_alias, columns);
    }
    if let Some(filter) = effective_table_having_filter(table) {
        collect_filter_columns(&filter, table_name, table_alias, columns);
    }
    collect_order_columns(&table.order_by, table_name, table_alias, columns);
    if let Some(sessionize) = &table.sessionize {
        let named = [&sessionize.actor_col, &sessionize.order_col];
        columns.extend(named.into_iter().flatten().cloned());
    }
}

/// [`collect_clause_columns`] for a join, as seen from one of its tables.
pub(crate) fn collect_join_clause_columns(
    join: &JoinQuery,
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut std::collections::BTreeSet<String>,
) {
    for field in [&join.on.left_field, &join.on.right_field]
        .into_iter()
        .chain(&join.group_by)
    {
        let field = Projection::Field(field.clone(), None);
        collect_projection_columns_for_table(&field, table_name, table_alias, columns);
    }
    if let Some(filter) = &join.filter {
        collect_filter_columns(filter, table_name, table_alias, columns);
    }
    if let Some(having) = &join.having {
        collect_expr_columns(having, table_name, table_alias, columns);
    }
    collect_order_columns(&join.order_by, table_name, table_alias, columns);
}

/// The table that a write changes, the columns of it that the write reads, and
/// the RETURNING items that show stored values. A joined write is `None`: it
/// authorizes each of its relations when it runs.
pub(crate) fn write_read_columns(
    expr: &QueryExpr,
) -> Option<(&str, BTreeSet<String>, &[reddb_rql::ast::ReturningItem])> {
    use reddb_rql::ast::{OnConflictAction, OnConflictClause};

    let mut columns = BTreeSet::new();
    let (table, filter, predicate, assignments, returning) = match expr {
        QueryExpr::Update(update) if update.source.is_none() => {
            collect_order_columns(&update.order_by, &update.table, None, &mut columns);
            (
                &update.table,
                update.filter.as_ref(),
                update.where_expr.as_ref(),
                update.assignment_exprs.as_slice(),
                update.returning.as_deref(),
            )
        }
        QueryExpr::Delete(delete) if delete.source.is_none() => (
            &delete.table,
            delete.filter.as_ref(),
            delete.where_expr.as_ref(),
            Default::default(),
            delete.returning.as_deref(),
        ),
        QueryExpr::Insert(insert) => match &insert.on_conflict {
            Some(OnConflictClause {
                action:
                    OnConflictAction::DoUpdate {
                        assignments,
                        predicate,
                    },
                ..
            }) => (
                &insert.table,
                None,
                predicate.as_ref(),
                assignments.as_slice(),
                insert.returning.as_deref(),
            ),
            _ => return None,
        },
        _ => return None,
    };
    if let Some(filter) = filter {
        collect_filter_columns(filter, table, None, &mut columns);
    }
    for expr in predicate
        .into_iter()
        .chain(assignments.iter().map(|(_, value)| value))
    {
        collect_expr_columns(expr, table, None, &mut columns);
    }
    Some((table.as_str(), columns, returning.unwrap_or_default()))
}

fn collect_order_columns(
    order_by: &[reddb_rql::ast::OrderByClause],
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut std::collections::BTreeSet<String>,
) {
    for order in order_by {
        if let Some(expr) = order.expr.as_ref() {
            collect_expr_columns(expr, table_name, table_alias, columns);
        } else {
            collect_field_ref_column(&order.field, table_name, table_alias, columns);
        }
    }
}

pub(crate) fn collect_projection_columns(
    projection: &reddb_rql::ast::Projection,
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut std::collections::BTreeSet<String>,
) {
    use reddb_rql::ast::Projection;
    match projection {
        Projection::All => {
            columns.insert("*".to_string());
        }
        // Its mark alone stands for a constant: the text can look like a path.
        Projection::Column(column) | Projection::Alias(column, _) if is_constant(column) => {
            columns.insert(CONSTANT.to_string());
        }
        Projection::Column(column) | Projection::Alias(column, _) => {
            if column != "*" {
                columns.insert(column.clone());
            }
        }
        Projection::Function(_, args) => {
            for arg in args {
                collect_projection_columns(arg, table_name, table_alias, columns);
            }
        }
        Projection::Expression(filter, _) => {
            collect_filter_columns(filter, table_name, table_alias, columns);
        }
        Projection::Field(field, _) => {
            collect_field_ref_column(field, table_name, table_alias, columns);
        }
        // Slice 7a (#589): no runtime support yet; recurse into args so
        // any column references are still tracked in case a future
        // executor needs the column set.
        Projection::Window { args, .. } => {
            for arg in args {
                collect_projection_columns(arg, table_name, table_alias, columns);
            }
        }
    }
}

pub(crate) fn collect_filter_columns(
    filter: &reddb_rql::ast::Filter,
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut std::collections::BTreeSet<String>,
) {
    use reddb_rql::ast::Filter;
    match filter {
        Filter::Compare { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => {
            collect_field_ref_column(field, table_name, table_alias, columns);
        }
        Filter::CompareFields { left, right, .. } => {
            collect_field_ref_column(left, table_name, table_alias, columns);
            collect_field_ref_column(right, table_name, table_alias, columns);
        }
        Filter::CompareExpr { lhs, rhs, .. } => {
            collect_expr_columns(lhs, table_name, table_alias, columns);
            collect_expr_columns(rhs, table_name, table_alias, columns);
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            collect_filter_columns(left, table_name, table_alias, columns);
            collect_filter_columns(right, table_name, table_alias, columns);
        }
        Filter::Not(inner) => collect_filter_columns(inner, table_name, table_alias, columns),
    }
}

pub(crate) fn collect_expr_columns(
    expr: &reddb_rql::ast::Expr,
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut std::collections::BTreeSet<String>,
) {
    use reddb_rql::ast::Expr;
    match expr {
        Expr::Column { field, .. } => {
            collect_field_ref_column(field, table_name, table_alias, columns);
        }
        Expr::Literal { .. } | Expr::Parameter { .. } => {}
        Expr::UnaryOp { operand, .. } | Expr::Cast { inner: operand, .. } => {
            collect_expr_columns(operand, table_name, table_alias, columns);
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            collect_expr_columns(lhs, table_name, table_alias, columns);
            collect_expr_columns(rhs, table_name, table_alias, columns);
        }
        Expr::FunctionCall { args, .. } => {
            for arg in args {
                collect_expr_columns(arg, table_name, table_alias, columns);
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (condition, value) in branches {
                collect_expr_columns(condition, table_name, table_alias, columns);
                collect_expr_columns(value, table_name, table_alias, columns);
            }
            if let Some(value) = else_ {
                collect_expr_columns(value, table_name, table_alias, columns);
            }
        }
        Expr::IsNull { operand, .. } => {
            collect_expr_columns(operand, table_name, table_alias, columns);
        }
        Expr::InList { target, values, .. } => {
            collect_expr_columns(target, table_name, table_alias, columns);
            for value in values {
                collect_expr_columns(value, table_name, table_alias, columns);
            }
        }
        Expr::Between {
            target, low, high, ..
        } => {
            collect_expr_columns(target, table_name, table_alias, columns);
            collect_expr_columns(low, table_name, table_alias, columns);
            collect_expr_columns(high, table_name, table_alias, columns);
        }
        Expr::Subquery { .. } => {}
        Expr::WindowFunctionCall { args, window, .. } => {
            for arg in args {
                collect_expr_columns(arg, table_name, table_alias, columns);
            }
            for e in &window.partition_by {
                collect_expr_columns(e, table_name, table_alias, columns);
            }
            for o in &window.order_by {
                collect_expr_columns(&o.expr, table_name, table_alias, columns);
            }
        }
    }
}

pub(crate) fn collect_field_ref_column(
    field: &reddb_rql::ast::FieldRef,
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut std::collections::BTreeSet<String>,
) {
    if let Some(column) = policy_column_name_from_field_ref(field, table_name, table_alias) {
        if column != "*" {
            columns.insert(column);
        }
    }
}

pub(crate) fn policy_column_name_from_field_ref(
    field: &reddb_rql::ast::FieldRef,
    table_name: &str,
    table_alias: Option<&str>,
) -> Option<String> {
    match field {
        reddb_rql::ast::FieldRef::TableColumn { table, column } => {
            if column == "*" {
                return Some("*".to_string());
            }
            if table.is_empty() || table == table_name || Some(table.as_str()) == table_alias {
                Some(column.clone())
            } else {
                Some(format!("{table}.{column}"))
            }
        }
        _ => None,
    }
}

pub(crate) fn legacy_resource_to_iam(
    resource: &crate::auth::privileges::Resource,
    tenant: Option<&str>,
) -> crate::auth::policies::ResourceRef {
    use crate::auth::privileges::Resource;

    let (kind, name) = match resource {
        Resource::Database => ("database".to_string(), "*".to_string()),
        Resource::Schema(s) => ("schema".to_string(), format!("{s}.*")),
        Resource::Table { schema, table } => (
            "table".to_string(),
            match schema {
                Some(s) => format!("{s}.{table}"),
                None => table.clone(),
            },
        ),
        Resource::Function { schema, name } => (
            "function".to_string(),
            match schema {
                Some(s) => format!("{s}.{name}"),
                None => name.clone(),
            },
        ),
    };

    let mut out = crate::auth::policies::ResourceRef::new(kind, name);
    if let Some(t) = tenant {
        out = out.with_tenant(t.to_string());
    }
    out
}

/// The stored tables that a join reads, at any depth. A subquery side is
/// authorized on its own, and the right side of a LATERAL join is bound to
/// each left row before it is authorized.
pub(crate) fn join_tables<'a>(join: &'a JoinQuery, out: &mut Vec<&'a TableQuery>) {
    let right = (!join.lateral).then_some(join.right.as_ref());
    for side in std::iter::once(join.left.as_ref()).chain(right) {
        match side {
            QueryExpr::Join(inner) => join_tables(inner, out),
            QueryExpr::Table(table) if is_stored_table(table) => out.push(table),
            _ => {}
        }
    }
}

/// Whether `table` reads a stored table, and not a subquery or a list of rows.
pub(crate) fn is_stored_table(table: &TableQuery) -> bool {
    use reddb_rql::ast::TableSource;

    !matches!(
        table.source,
        Some(
            TableSource::Values { .. }
                | TableSource::Unnest { .. }
                | TableSource::Recursive { .. }
                | TableSource::Subquery(_)
                | TableSource::SetOperation { .. }
        )
    ) && !super::super::query_exec::table_query_is_implicit_scalar_select(table)
}

/// Every relation that the clauses of a join can name, at any depth: its stored
/// tables, subqueries and lists of rows.
pub(crate) fn join_sources<'a>(join: &'a JoinQuery, out: &mut Vec<&'a TableQuery>) {
    for side in [join.left.as_ref(), join.right.as_ref()] {
        match side {
            QueryExpr::Join(inner) => join_sources(inner, out),
            QueryExpr::Table(table) => out.push(table),
            _ => {}
        }
    }
}

/// Columns of `table` that a projection reads. A name qualified by something
/// else is kept whole, as the statement gate does: it may be a document path.
pub(crate) fn collect_projection_columns_for_table(
    projection: &Projection,
    table: &str,
    alias: Option<&str>,
    out: &mut BTreeSet<String>,
) {
    if let Some(input) = reddb_rql::sql_lowering::sum_distinct_input(projection) {
        collect_expr_columns(input, table, alias, out);
        return;
    }
    match projection {
        Projection::Column(column) | Projection::Alias(column, _) if is_constant(column) => {}
        Projection::Column(column) | Projection::Alias(column, _) => {
            let own = |qualifier: &str| qualifier == table || Some(qualifier) == alias;
            match split_qualified_column(column) {
                Some((qualifier, column)) if own(qualifier) => push_policy_column(column, out),
                _ => push_policy_column(column, out),
            }
        }
        Projection::Field(field @ FieldRef::TableColumn { .. }, _) => {
            if let Some(column) = policy_column_name_from_field_ref(field, table, alias) {
                push_policy_column(&column, out);
            }
        }
        Projection::Field(
            FieldRef::NodeProperty {
                alias: qualifier,
                property,
            },
            _,
        )
        | Projection::Field(
            FieldRef::EdgeProperty {
                alias: qualifier,
                property,
            },
            _,
        ) => {
            if qualifier == table || alias.is_some_and(|alias| qualifier == alias) {
                push_policy_column(property, out);
            }
        }
        Projection::Function(_, args) => {
            for arg in args {
                // The type in a CAST. A column in an argument is a `Field`.
                if !matches!(arg, Projection::Column(name) if name.starts_with("TYPE:")) {
                    collect_projection_columns_for_table(arg, table, alias, out);
                }
            }
            if let Some((_, predicate)) = reddb_rql::sql_lowering::aggregate_filter_projection(args)
            {
                collect_expr_columns(predicate, table, alias, out);
            }
        }
        Projection::Expression(filter, _) => collect_filter_columns(filter, table, alias, out),
        Projection::All | Projection::Field(_, _) => {}
        Projection::Window { args, window, .. } => {
            for arg in args {
                collect_projection_columns_for_table(arg, table, alias, out);
            }
            let sort_keys = window.order_by.iter().map(|order| &order.expr);
            for expr in window.partition_by.iter().chain(sort_keys) {
                collect_expr_columns(expr, table, alias, out);
            }
        }
    }
}

pub(crate) fn split_qualified_column(column: &str) -> Option<(&str, &str)> {
    let (qualifier, column) = column.split_once('.')?;
    if qualifier.is_empty() || column.is_empty() || column.contains('.') {
        return None;
    }
    Some((qualifier, column))
}

pub(crate) fn push_policy_column(column: &str, out: &mut BTreeSet<String>) {
    if !column.is_empty() && column != "*" {
        out.insert(column.to_string());
    }
}

const CONSTANT: &str = "LIT:";

/// Whether the whole text of a projected column is a constant of the parser.
/// Only [`Projection::Column`] and [`Projection::Alias`] hold them. In a
/// [`FieldRef`], the same text is a name that the user wrote.
fn is_constant(column: &str) -> bool {
    column.starts_with(CONSTANT)
}

/// What the conditions of a policy can ask: who is logged in (`account`, see
/// [`caller_account`](super::super::execution_context::caller_account)) and
/// for which `tenant` the statement works.
pub(crate) fn runtime_iam_context(
    role: crate::auth::Role,
    account: &crate::auth::UserId,
    tenant: Option<&str>,
) -> crate::auth::policies::EvalContext {
    crate::auth::policies::EvalContext {
        principal_tenant: account.tenant.clone(),
        current_tenant: tenant.map(|t| t.to_string()),
        peer_ip: None,
        mfa_present: false,
        now_ms: crate::auth::now_ms(),
        principal_is_admin_role: role == crate::auth::Role::Admin,
        principal_is_platform_scoped: account.tenant.is_none(),
    }
}

pub(crate) fn explicit_table_projection_columns(query: &reddb_rql::ast::TableQuery) -> Vec<String> {
    use reddb_rql::ast::{FieldRef, Projection};

    let mut columns = Vec::new();
    for projection in reddb_rql::sql_lowering::effective_table_projections(query) {
        match projection {
            Projection::Column(column) | Projection::Alias(column, _) => {
                push_unique(&mut columns, column)
            }
            Projection::Field(FieldRef::TableColumn { column, .. }, _) => {
                push_unique(&mut columns, column)
            }
            // SELECT * and expression/function projections need the
            // executor-wide column-policy context mapped in
            // docs/security/select-relational-column-policy-audit-2026-05-08.md.
            _ => {}
        }
    }
    columns
}

pub(crate) fn explicit_graph_projection_properties(
    query: &reddb_rql::ast::GraphQuery,
) -> Vec<String> {
    use reddb_rql::ast::{FieldRef, Projection};

    let mut columns = Vec::new();
    for projection in &query.return_ {
        match projection {
            Projection::Field(FieldRef::NodeProperty { property, .. }, _)
            | Projection::Field(FieldRef::EdgeProperty { property, .. }, _) => {
                push_unique(&mut columns, property.clone())
            }
            _ => {}
        }
    }
    columns
}

/// Every property that a MATCH returns or tests. A node returned as a whole
/// also shows its label and type; its denied properties are left out later.
pub(crate) fn graph_query_properties(query: &reddb_rql::ast::GraphQuery) -> Vec<String> {
    use reddb_rql::ast::Expr;

    let mut columns: Vec<String> = Vec::new();
    let mut read = |field: &FieldRef| match field {
        FieldRef::NodeProperty { property, .. } | FieldRef::EdgeProperty { property, .. } => {
            columns.push(property.clone())
        }
        FieldRef::TableColumn { column, .. } => columns.push(column.clone()),
        FieldRef::NodeId { .. } => {
            columns.extend(["label", "node_type", "weight"].map(str::to_string))
        }
    };
    for projection in &query.return_ {
        if let Projection::Field(field, _) = projection {
            read(field);
        }
    }
    if let Some(filter) = &query.filter {
        let filter = reddb_rql::sql_lowering::filter_to_expr(filter);
        reddb_engine::query::parameters::visit_expr(&filter, &mut |expr| {
            if let Expr::Column { field, .. } = expr {
                read(field);
            }
        });
    }
    let nodes = query.pattern.nodes.iter();
    let tested = nodes.flat_map(|node| &node.properties);
    columns.extend(tested.map(|property| property.name.clone()));
    columns
}

pub(crate) fn push_unique(columns: &mut Vec<String>, column: String) {
    if !columns.iter().any(|existing| existing == &column) {
        columns.push(column);
    }
}

pub(crate) fn principal_label(p: &reddb_rql::ast::PolicyPrincipalRef) -> String {
    use reddb_rql::ast::PolicyPrincipalRef;
    match p {
        PolicyPrincipalRef::User(u) => match &u.tenant {
            Some(t) => format!("user:{t}/{}", u.username),
            None => format!("user:{}", u.username),
        },
        PolicyPrincipalRef::Group(g) => format!("group:{g}"),
    }
}

/// Render a `Decision` into the (decision, matched_policy_id, matched_sid)
/// shape used by every audit emit + the simulator response.
pub(crate) fn decision_to_strings(
    d: &crate::auth::policies::Decision,
) -> (String, Option<String>, Option<String>) {
    use crate::auth::policies::Decision;
    match d {
        Decision::Allow {
            matched_policy_id,
            matched_sid,
        } => (
            "allow".into(),
            Some(matched_policy_id.clone()),
            matched_sid.clone(),
        ),
        Decision::Deny {
            matched_policy_id,
            matched_sid,
        } => (
            "deny".into(),
            Some(matched_policy_id.clone()),
            matched_sid.clone(),
        ),
        Decision::DefaultDeny => ("default_deny".into(), None, None),
        Decision::AdminBypass => ("admin_bypass".into(), None, None),
    }
}
