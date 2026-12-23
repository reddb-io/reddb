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
        mut columns: BTreeSet<String>,
    ) -> RedDBResult<Option<TableQuery>> {
        if let Some(TableSource::Subquery(inner)) = &mut table.source {
            let authorized_inner =
                self.authorize_relational_select_expr((**inner).clone(), frame)?;
            table.source = Some(TableSource::Subquery(Box::new(authorized_inner)));
            return Ok(Some(table));
        }

        // Before the row policies are added: their columns aren't the caller's.
        if frame.identity().is_some() {
            collect_clause_columns(&table, &mut columns);
        }
        self.check_table_column_projection_authz_with_columns(&table, frame, columns)?;

        if self.inner.rls_enabled_tables.read().contains(&table.table) {
            return inject_rls_filters(self, frame, table);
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
        inject_rls_into_join(self, frame, join)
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
            Ok(projected) => {
                columns.extend(projected);
                let projections = reddb_rql::sql_lowering::effective_table_projections(table);
                self.check_denied_columns(
                    &table.table,
                    table.alias.as_deref(),
                    &columns,
                    projections.contains(&Projection::All),
                    &[],
                )?;
            }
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
        self.check_columns_read(table, &columns)?;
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

    /// Refuse a write that reads a column of its own table that the caller is
    /// explicitly denied. A write needs no SELECT otherwise, so nothing
    /// changes for a caller who may not read the table at all.
    pub(in crate::runtime) fn check_write_read_columns(&self, expr: &QueryExpr) -> RedDBResult<()> {
        use reddb_rql::ast::ReturningItem;

        let Some((table, mut columns, returning)) = write_read_columns(expr) else {
            return Ok(());
        };
        let mut whole = false;
        for item in returning {
            match item {
                ReturningItem::Column(column) => {
                    columns.insert(column.clone());
                }
                ReturningItem::All => whole = true,
            }
        }
        self.check_denied_columns(table, None, &columns, whole, &[])
    }

    /// Refuse a statement that reads a column that a policy denies the caller.
    /// `whole` stands for `*`. A name can start with the table or its alias, in
    /// any case, because the executor finds the column under each of them. It
    /// can also start with one of `sources`, the relations of a join.
    pub(super) fn check_denied_columns(
        &self,
        table: &str,
        alias: Option<&str>,
        columns: &BTreeSet<String>,
        whole: bool,
        sources: &[&TableQuery],
    ) -> RedDBResult<()> {
        let mut read = Vec::new();
        let mut exact = Vec::new();
        for name in columns {
            let own = |own: &str| {
                let (first, column) = name.split_once('.')?;
                first.eq_ignore_ascii_case(own).then_some(column)
            };
            if let Some(column) = own(table).or_else(|| alias.and_then(own)) {
                exact.push(name.as_str());
                read.push(column);
            } else if sources.iter().any(|source| self.has_column(source, name)) {
                exact.push(name.as_str());
            } else {
                read.push(name.as_str());
            }
        }
        read.extend(whole.then_some("*"));
        self.check_names_read(table, &read, &exact)
    }

    /// Whether `name` is a column of `source`, a relation of the same join,
    /// with that relation in front. Such a name reads no other relation, see
    /// [`super::super::join_own_columns`]. A path inside a column can.
    fn has_column(&self, source: &TableQuery, name: &str) -> bool {
        let Some((first, column)) = name.split_once('.') else {
            return false;
        };
        (first == source.table || source.alias.as_deref() == Some(first))
            && !super::denied_columns::is_path(column)
            && (!is_stored_table(source)
                || !source.select_items.is_empty()
                || !source.columns.is_empty()
                || self.declares_column(&source.table, column))
    }

    /// Whether `column` is a declared column of `table`, so that each row has
    /// it. A document has only its `body` for certain.
    pub(in crate::runtime) fn declares_column(&self, table: &str, column: &str) -> bool {
        let contract = self.inner.db.snapshot().collection_contract_arc(table);
        contract.is_some_and(|contract| {
            let mut columns = contract.declared_columns.iter();
            columns.any(|declared| declared.name.eq_ignore_ascii_case(column))
        })
    }

    /// Refuse a join in which one name stands for two relations, if a column
    /// of one of its tables is denied or masked for the caller. The joined row
    /// can't tell from which of them the value of that name comes.
    fn check_relation_names(&self, join: &JoinQuery) -> RedDBResult<()> {
        let mut sources = Vec::new();
        join_sources(join, &mut sources);
        let table = |source: &TableQuery| {
            let table = source.table.rsplit('.').next().unwrap_or_default();
            table.to_ascii_lowercase()
        };
        let name = |source: &TableQuery| match &source.alias {
            Some(alias) => alias.to_ascii_lowercase(),
            None => table(source),
        };
        let shared = sources.iter().enumerate().find_map(|(index, source)| {
            let own = name(source);
            let mut others = sources.iter().enumerate();
            others
                .any(|(other_index, other)| {
                    other_index != index
                        && (name(other) == own || (table(other) == own && table(source) != own))
                })
                .then_some(own)
        });
        let Some(shared) = shared else {
            return Ok(());
        };
        let hides = |source: &&TableQuery| {
            is_stored_table(source)
                && (self.denied_columns(&source.table).is_some()
                    || self.masking_plan_for_caller(&source.table).is_some())
        };
        if !sources.iter().any(hides) {
            return Ok(());
        }
        Err(RedDBError::Query(format!(
            "two tables of the join have the name `{shared}`; give each its own alias"
        )))
    }

    pub(crate) fn check_join_column_projection_authz(
        &self,
        join: &JoinQuery,
        frame: &dyn super::super::statement_frame::ReadFrame,
    ) -> RedDBResult<()> {
        self.check_relation_names(join)?;
        let Some((username, role)) = frame.identity() else {
            return Ok(());
        };
        let Some(auth_store) = self.inner.auth_store.read().clone() else {
            return Ok(());
        };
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

        let mut tables = Vec::new();
        join_tables(join, &mut tables);
        let mut sources = Vec::new();
        join_sources(join, &mut sources);
        for table in tables {
            let (name, alias) = (table.table.as_str(), table.alias.as_deref());
            let mut columns = BTreeSet::new();
            let mut whole = false;
            for projection in &projections {
                if matches!(projection, Projection::All) {
                    whole = true;
                    columns.extend(self.table_all_projection_columns(name)?);
                }
                collect_projection_columns_for_table(projection, name, alias, &mut columns);
            }
            collect_join_clause_columns(join, name, alias, &mut columns);
            // A view or CTE joined by name brings its own projection and clauses.
            if !table.select_items.is_empty() || !table.columns.is_empty() {
                columns.extend(self.resolved_table_projection_columns(table)?);
                whole |= reddb_rql::sql_lowering::effective_table_projections(table)
                    .contains(&Projection::All);
            }
            collect_clause_columns(table, &mut columns);
            self.check_denied_columns(name, alias, &columns, whole, &sources)?;
            if !columns.is_empty() {
                check_select_columns(
                    &auth_store,
                    username,
                    role,
                    frame.effective_scope(),
                    name,
                    columns.into_iter().collect(),
                )?;
            }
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
