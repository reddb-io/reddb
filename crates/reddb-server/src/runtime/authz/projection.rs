//! Relational SELECT/JOIN column authorization extracted from
//! `impl_core` (issue #1622, PRD #1619). Behaviour-preserving move; the
//! free policy-column helpers these methods consume live in
//! [`super::policy_columns`].
use super::super::impl_core::{inject_rls_filters, inject_rls_into_join};
use super::super::*;
use super::policy_columns::*;
use crate::auth::column_policy_gate::ColumnAccessRequest;
use crate::auth::UserId;
use reddb_rql::ast::{Expr, TableSource};

impl RedDBRuntime {
    /// Apply table-level read authorization and RLS rewriting for a
    /// relational SELECT leaf.
    pub(crate) fn authorize_relational_table_select(
        &self,
        table: TableQuery,
        frame: &dyn super::super::statement_frame::ReadFrame,
    ) -> RedDBResult<Option<TableQuery>> {
        self.authorize_relational_table_select_with_columns(table, frame, Default::default())
    }

    pub(in crate::runtime) fn authorize_relational_table_select_with_columns(
        &self,
        mut table: TableQuery,
        frame: &dyn super::super::statement_frame::ReadFrame,
        columns: BTreeSet<String>,
    ) -> RedDBResult<Option<TableQuery>> {
        if let Some(TableSource::Subquery(inner)) = &mut table.source {
            let authorized_inner =
                self.authorize_relational_select_expr((**inner).clone(), frame)?;
            table.source = Some(TableSource::Subquery(Box::new(authorized_inner)));
            return Ok(Some(table));
        }

        self.check_table_column_projection_authz_with_columns(&table, frame, columns)?;

        if self.inner.rls_enabled_tables.read().contains(&table.table) {
            return Ok(inject_rls_filters(self, frame, table));
        }

        Ok(Some(table))
    }

    pub(crate) fn authorize_relational_join_select(
        &self,
        mut join: JoinQuery,
        frame: &dyn super::super::statement_frame::ReadFrame,
    ) -> RedDBResult<Option<JoinQuery>> {
        self.check_join_column_projection_authz(&join, frame)?;
        join.left = Box::new(self.authorize_relational_join_child(*join.left, frame)?);
        if join.lateral {
            // Each side enters the normal read path before evaluating a
            // correlated expression, including any row policy on the left.
            return Ok(Some(join));
        }
        join.right = Box::new(self.authorize_relational_join_child(*join.right, frame)?);
        Ok(inject_rls_into_join(self, frame, join))
    }

    pub(crate) fn authorize_relational_join_child(
        &self,
        expr: QueryExpr,
        frame: &dyn super::super::statement_frame::ReadFrame,
    ) -> RedDBResult<QueryExpr> {
        match expr {
            QueryExpr::Table(mut table) => {
                if let Some(TableSource::Subquery(inner)) = &mut table.source {
                    let authorized_inner =
                        self.authorize_relational_select_expr((**inner).clone(), frame)?;
                    table.source = Some(TableSource::Subquery(Box::new(authorized_inner)));
                }
                Ok(QueryExpr::Table(table))
            }
            QueryExpr::Join(join) => self
                .authorize_relational_join_select(join, frame)?
                .map(QueryExpr::Join)
                .ok_or_else(|| {
                    RedDBError::Query("permission denied: RLS denied relational subquery".into())
                }),
            other => Ok(other),
        }
    }

    pub(crate) fn authorize_relational_select_expr(
        &self,
        expr: QueryExpr,
        frame: &dyn super::super::statement_frame::ReadFrame,
    ) -> RedDBResult<QueryExpr> {
        match expr {
            QueryExpr::Table(table) => self
                .authorize_relational_table_select(table, frame)?
                .map(QueryExpr::Table)
                .ok_or_else(|| {
                    RedDBError::Query("permission denied: RLS denied relational subquery".into())
                }),
            QueryExpr::Join(join) => self
                .authorize_relational_join_select(join, frame)?
                .map(QueryExpr::Join)
                .ok_or_else(|| {
                    RedDBError::Query("permission denied: RLS denied relational subquery".into())
                }),
            other => Ok(other),
        }
    }

    pub(crate) fn check_table_column_projection_authz(
        &self,
        table: &TableQuery,
        frame: &dyn super::super::statement_frame::ReadFrame,
    ) -> RedDBResult<()> {
        self.check_table_column_projection_authz_with_columns(table, frame, Default::default())
    }

    pub(in crate::runtime) fn check_table_column_projection_authz_with_columns(
        &self,
        table: &TableQuery,
        frame: &dyn super::super::statement_frame::ReadFrame,
        mut columns: BTreeSet<String>,
    ) -> RedDBResult<()> {
        // A source-free scalar SELECT (`SELECT CURRENT_USER()`, `SELECT 1`,
        // ...) parses to the synthetic `any` table but reads no user rows,
        // so table-read authorization does not apply. Secret/KV/CONFIG
        // scalars carry their own action gates enforced at execution time,
        // so skipping the table gate here does not weaken those.
        if super::super::query_exec::table_query_is_implicit_scalar_select(table)
            || matches!(
                table.source,
                Some(
                    TableSource::Values { .. }
                        | TableSource::Recursive { .. }
                        | TableSource::Unnest { .. }
                )
            )
        {
            return Ok(());
        }
        let Some((username, role)) = frame.identity() else {
            return Ok(());
        };
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };

        // Resolve the projection after deciding whether the principal may
        // read the table at all: resolving first turned "no such table" into
        // an existence oracle for principals with no grant on it.
        match self.resolved_table_projection_columns(table) {
            Ok(projected) => columns.extend(projected),
            Err(resolve_err) => {
                let probe = ColumnAccessRequest::select(table.table.clone(), Vec::<String>::new());
                let principal = UserId::from_parts(frame.effective_scope(), username);
                let ctx = runtime_iam_context(role, frame.effective_scope());
                let outcome = auth_store.check_column_projection_authz(&principal, &probe, &ctx);
                if outcome.allowed() || legacy_role_fallback_allows(&auth_store, role, &outcome) {
                    return Err(resolve_err);
                }
                return Err(RedDBError::Query(format!(
                    "permission denied: principal=`{username}` cannot select table `{}`",
                    table.table
                )));
            }
        }
        check_select_columns(
            &auth_store,
            username,
            role,
            frame.effective_scope(),
            &table.table,
            columns.into_iter().collect(),
        )
    }

    pub(crate) fn check_insert_conflict_select_columns(
        &self,
        table: &str,
        columns: Vec<String>,
    ) -> RedDBResult<()> {
        let Some((username, role)) = super::super::impl_core::current_auth_identity() else {
            return Ok(());
        };
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
        let tenant = super::super::impl_core::current_tenant();
        check_select_columns(
            &auth_store,
            &username,
            role,
            tenant.as_deref(),
            table,
            columns,
        )
    }

    pub(crate) fn check_join_column_projection_authz(
        &self,
        join: &JoinQuery,
        frame: &dyn super::super::statement_frame::ReadFrame,
    ) -> RedDBResult<()> {
        let mut by_table: HashMap<String, BTreeSet<String>> = HashMap::new();
        let mut projections = reddb_rql::sql_lowering::effective_join_projections(join);
        if !join.using_columns.is_empty() {
            for input in [join.left.as_ref(), join.right.as_ref()] {
                if let QueryExpr::Table(input) = input {
                    let name = input.alias.as_deref().unwrap_or(&input.table);
                    projections.extend(
                        join.using_columns
                            .iter()
                            .map(|column| Projection::Field(FieldRef::column(name, column), None)),
                    );
                }
            }
        }
        projections.extend(
            join.group_by
                .iter()
                .cloned()
                .map(|field| Projection::Field(field, None)),
        );
        if let Some(having) = &join.having {
            reddb_engine::query::parameters::visit_expr(having, &mut |expr| {
                if let Expr::Column { field, .. } = expr {
                    if !matches!(field, FieldRef::TableColumn { table, column } if table.is_empty() && column == "*")
                    {
                        projections.push(Projection::Field(field.clone(), None));
                    }
                }
            });
        }
        if join.lateral {
            use super::super::query_exec::lateral::{inputs, outer_column};

            let (left, right, inner) = inputs(join)?;
            let left_name = left.alias.as_deref().unwrap_or(&left.table);
            let mut authorize_outer = |field: &FieldRef| {
                if let Some(column) = outer_column(left, inner, field) {
                    projections.push(Projection::Field(FieldRef::column(left_name, column), None));
                }
            };
            reddb_engine::query::parameters::visit_query_expr(
                &QueryExpr::Table(right.clone()),
                &mut |expr| {
                    if let Expr::Column { field, .. } = expr {
                        authorize_outer(field);
                    }
                },
            );
            for order in &inner.order_by {
                if order.expr.is_none() {
                    authorize_outer(&order.field);
                }
            }
        }
        self.collect_join_projection_columns(join, &projections, &mut by_table)?;

        for (table, columns) in by_table {
            let query = TableQuery {
                table,
                source: None,
                alias: None,
                select_items: Vec::new(),
                columns: columns.into_iter().map(Projection::Column).collect(),
                where_expr: None,
                filter: None,
                group_by_exprs: Vec::new(),
                group_by: Vec::new(),
                having_expr: None,
                having: None,
                order_by: Vec::new(),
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
            };
            self.check_table_column_projection_authz(&query, frame)?;
        }
        Ok(())
    }

    pub(crate) fn collect_join_projection_columns(
        &self,
        join: &JoinQuery,
        projections: &[Projection],
        out: &mut HashMap<String, BTreeSet<String>>,
    ) -> RedDBResult<()> {
        let left = table_side_context(join.left.as_ref());
        let right = if join.lateral {
            None
        } else {
            table_side_context(join.right.as_ref())
        };

        if projections
            .iter()
            .any(|projection| matches!(projection, Projection::All))
        {
            for side in [left.as_ref(), right.as_ref()].into_iter().flatten() {
                out.entry(side.table.clone())
                    .or_default()
                    .extend(self.table_all_projection_columns(&side.table)?);
            }
            return Ok(());
        }

        for projection in projections {
            collect_projection_columns_for_join_side(
                projection,
                left.as_ref(),
                right.as_ref(),
                out,
            )?;
        }
        Ok(())
    }

    pub(crate) fn resolved_table_projection_columns(
        &self,
        table: &TableQuery,
    ) -> RedDBResult<Vec<String>> {
        let projections = reddb_rql::sql_lowering::effective_table_projections(table);
        if projections
            .iter()
            .any(|projection| matches!(projection, Projection::All))
        {
            return self.table_all_projection_columns(&table.table);
        }

        let mut columns = BTreeSet::new();
        for projection in &projections {
            collect_projection_columns_for_table(
                projection,
                &table.table,
                table.alias.as_deref(),
                &mut columns,
            );
        }
        for expr in table
            .distinct_on
            .iter()
            .chain(table.grouping_sets.iter().flatten())
        {
            collect_expr_columns(expr, &table.table, table.alias.as_deref(), &mut columns);
        }
        if !table.distinct_on.is_empty() {
            for order in &table.order_by {
                if let Some(expr) = order.expr.as_ref() {
                    collect_expr_columns(expr, &table.table, table.alias.as_deref(), &mut columns);
                } else {
                    collect_field_ref_column(
                        &order.field,
                        &table.table,
                        table.alias.as_deref(),
                        &mut columns,
                    );
                }
            }
        }
        Ok(columns.into_iter().collect())
    }

    pub(crate) fn table_all_projection_columns(&self, table: &str) -> RedDBResult<Vec<String>> {
        if let Some(contract) = self.inner.db.snapshot().collection_contract_arc(table) {
            let columns: Vec<String> = contract
                .declared_columns
                .iter()
                .map(|column| column.name.clone())
                .collect();
            if !columns.is_empty() {
                return Ok(columns);
            }
        }

        let records =
            scan_runtime_table_source_records_limited(&self.inner.db.snapshot(), table, Some(1))?;
        Ok(records
            .first()
            .map(|record| {
                record
                    .column_names()
                    .into_iter()
                    .map(|column| column.to_string())
                    .collect()
            })
            .unwrap_or_default())
    }
}

fn check_select_columns(
    auth_store: &crate::auth::store::AuthStore,
    username: &str,
    role: crate::auth::Role,
    tenant: Option<&str>,
    table: &str,
    columns: Vec<String>,
) -> RedDBResult<()> {
    let request = ColumnAccessRequest::select(table.to_string(), columns);
    let principal = UserId::from_parts(tenant, username);
    let ctx = runtime_iam_context(role, tenant);
    let outcome = auth_store.check_column_projection_authz(&principal, &request, &ctx);
    if outcome.allowed() || legacy_role_fallback_allows(auth_store, role, &outcome) {
        return Ok(());
    }
    if let Some(denied) = outcome.first_denied_column() {
        return Err(RedDBError::Query(format!(
            "permission denied: principal=`{username}` cannot select column `{}`",
            denied.resource.name
        )));
    }
    Err(RedDBError::Query(format!(
        "permission denied: principal=`{username}` cannot select table `{table}`"
    )))
}

/// In `LegacyRbac` mode the primary privilege gate lets a principal with no
/// matching policy through on its role (`legacy_rbac_decision`); the column
/// gate had no such fallback, so the moment any policy existed — the
/// admin's own allow-all is enough — every read-role principal was denied
/// on column projection while the statement gate had just allowed it.
/// Mirror the fallback: a `DefaultDeny` table with no explicit column
/// `Deny` is allowed exactly when the role would be. `PolicyOnly` mode is
/// untouched.
fn legacy_role_fallback_allows(
    auth_store: &crate::auth::store::AuthStore,
    role: crate::auth::Role,
    outcome: &crate::auth::column_policy_gate::ColumnPolicyOutcome,
) -> bool {
    use crate::auth::enforcement_mode::{legacy_rbac_decision, PolicyEnforcementMode};
    use crate::auth::policies::Decision;
    matches!(
        auth_store.enforcement_mode(),
        PolicyEnforcementMode::LegacyRbac
    ) && matches!(outcome.table_decision, Decision::DefaultDeny)
        && outcome
            .columns
            .iter()
            .all(|column| !matches!(column.raw_decision, Decision::Deny { .. }))
        && legacy_rbac_decision(role, "select")
}
