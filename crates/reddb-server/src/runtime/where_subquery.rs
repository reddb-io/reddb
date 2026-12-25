//! Run the subqueries of a WHERE clause once, before any row is read.

use super::authz::policy_columns::returning_public_envelope_column;
use super::having_exists::rewrite_expr;
use super::impl_core_outer_scope::{
    derived_row, query_references_outer_scope, relation_scopes_for_query, selects_in_from,
    OuterScope, SelectReads,
};
use super::join_filter::may_have_undeclared_field;
use super::statement_frame::ReadFrame;
use super::{RedDB, RedDBRuntime};
use crate::{RedDBError, RedDBResult};
use reddb_engine::query::parameters::visit_expr;
use reddb_rql::ast::{
    BinOp, CompareOp, Expr, FieldRef, Filter, JoinQuery, QueryExpr, SelectItem, Span, TableQuery,
    TableSource, UnaryOp, EXISTS_EXPR,
};
use reddb_rql::sql_lowering::{expr_to_filter, filter_to_expr};
use reddb_types::Value;
use std::collections::BTreeSet;

pub(super) fn any_part(expr: &Expr, test: impl Fn(&Expr) -> bool) -> bool {
    let mut found = false;
    visit_expr(expr, &mut |part| found |= test(part));
    found
}

pub(super) fn contains_subquery(expr: &Expr) -> bool {
    any_part(expr, |part| matches!(part, Expr::Subquery { .. }))
}

/// Whether `test` holds for an expression that `filter` compares.
pub(super) fn any_expr(filter: &Filter, test: &dyn Fn(&Expr) -> bool) -> bool {
    match filter {
        Filter::And(left, right) | Filter::Or(left, right) => {
            any_expr(left, test) || any_expr(right, test)
        }
        Filter::Not(inner) => any_expr(inner, test),
        Filter::CompareExpr { lhs, rhs, .. } => test(lhs) || test(rhs),
        _ => false,
    }
}

/// Whether `filter` reads other stored values, or asks an AI provider, with the
/// rights of the user who runs the statement. A scan worker does not know who
/// that is.
pub(super) fn reads_as_caller(filter: &Filter) -> bool {
    any_expr(filter, &expr_reads_as_caller)
}

fn expr_reads_as_caller(expr: &Expr) -> bool {
    expr_needs_statement(expr)
        || any_part(
            expr,
            |part| matches!(part, Expr::FunctionCall { name, .. } if name.eq_ignore_ascii_case("CONFIG")),
        )
}

/// Whether `expr` can only be worked out inside of a statement. `CONFIG` has a
/// value of its own outside of one: the default that the caller names.
pub(crate) fn expr_needs_statement(expr: &Expr) -> bool {
    any_part(expr, |part| {
        matches!(part, Expr::FunctionCall { name, .. }
            if [
                "KV",
                "__KV_REF",
                "__SECRET_REF",
                "SEMANTIC_CACHE_GET",
                "SEMANTIC_CACHE_PUT",
                "EMBED",
            ]
            .iter()
            .any(|known| name.eq_ignore_ascii_case(known))
                || super::function_access::is_checked(name))
    })
}

/// Whether a SELECT, or one in its FROM, has a subquery in an expression.
fn has_subquery(query: &QueryExpr) -> bool {
    !SelectReads::of(query).subqueries.is_empty()
        || selects_in_from(query).into_iter().any(has_subquery)
}

/// Gives the columns of a joined view or SELECT their short names before it
/// runs: a join in it would call them `b.n`, and the join around it reads `n`.
pub(super) fn name_join_sides(join: &mut JoinQuery) {
    let right = (!join.lateral).then_some(&mut join.right);
    for side in std::iter::once(&mut join.left).chain(right) {
        if let QueryExpr::Table(table) = side.as_mut() {
            super::view_select::name_columns(table, true);
        }
    }
}

fn sort_keys(query: &QueryExpr) -> impl Iterator<Item = &Expr> {
    let order_by = match query {
        QueryExpr::Table(table) => &table.order_by[..],
        QueryExpr::Join(join) => &join.order_by[..],
        _ => &[],
    };
    order_by.iter().filter_map(|key| key.expr.as_ref())
}

/// Whether `name` is a field of `table`, in any case. The name of a table can
/// have a dot too.
fn starts_with_table(name: &str, table: &str) -> bool {
    name.get(..table.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(table))
        && name[table.len()..].starts_with('.')
}

/// A field that a JOIN reads without the exact name of one of `tables`, and how
/// to write it. For `deep.n` or `D.n` the JOIN finds no value, or takes the
/// column `n`, so `NOT IN` and `IS NULL` accept every row.
fn joins_by_unknown_table(join: &JoinQuery, tables: &[String]) -> Option<(String, String)> {
    let mut fields = vec![&join.on.left_field, &join.on.right_field];
    fields.extend(&join.group_by);
    let filter = join.filter.as_ref().map(filter_to_expr);
    let mut exprs: Vec<&Expr> = filter.iter().chain(&join.having).collect();
    exprs.extend(join.return_items.iter().filter_map(|item| match item {
        SelectItem::Expr { expr, .. } => Some(expr),
        _ => None,
    }));
    if join.limit.is_some() || join.offset.is_some() {
        for key in &join.order_by {
            match &key.expr {
                Some(expr) => exprs.push(expr),
                None => fields.push(&key.field),
            }
        }
    }
    let mut fields: Vec<FieldRef> = fields.into_iter().cloned().collect();
    for expr in exprs {
        visit_expr(expr, &mut |part| {
            if let Expr::Column { field, .. } = part {
                fields.push(field.clone());
            }
        });
    }
    fields.iter().find_map(|field| {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        let name = format!("{table}.{column}");
        let is_in = |table: &String| {
            name.strip_prefix(table.as_str())
                .is_some_and(|rest| rest.starts_with('.'))
        };
        if table.is_empty() || tables.iter().any(is_in) {
            return None;
        }
        // The same name in another case.
        let known = tables.iter().find(|table| starts_with_table(&name, table));
        let advice = match known {
            Some(table) => format!("{table}{}", &name[table.len()..]),
            None => format!("<table>.{name}"),
        };
        Some((name, advice))
    })
}

/// A field inside an object that LIMIT or OFFSET picks rows by, if its ORDER BY
/// doesn't say which of `tables` it is in. The sort then takes `deep.n` for the
/// column `n` of a table `deep`, and doesn't find it. Inside an
/// expression the field is found.
fn sorts_by_unknown_table(query: &QueryExpr, tables: &[String]) -> Option<String> {
    let (order_by, picks_rows, body) = match query {
        QueryExpr::Table(table) => {
            let picks_rows = table.limit.is_some() || table.offset.is_some();
            (&table.order_by, picks_rows, Some("body"))
        }
        QueryExpr::Join(join) => {
            let picks_rows = join.limit.is_some() || join.offset.is_some();
            (&join.order_by, picks_rows, None)
        }
        _ => return None,
    };
    let mut fields = order_by
        .iter()
        .filter(|key| picks_rows && key.expr.is_none())
        .filter_map(|key| match &key.field {
            FieldRef::TableColumn { table, column } if !table.is_empty() => {
                Some(format!("{table}.{column}"))
            }
            _ => None,
        });
    fields.find(|field| {
        let is_in = |table: &str| starts_with_table(field, table);
        !tables.iter().map(String::as_str).chain(body).any(is_in)
    })
}

fn both(op: BinOp, lhs: Expr, rhs: Expr) -> Expr {
    Expr::BinaryOp {
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        span: Span::synthetic(),
    }
}

/// Conditions that are unknown when an operand is NULL.
pub(super) fn needs_null_logic(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::BinaryOp {
            op: BinOp::And
                | BinOp::Or
                | BinOp::Eq
                | BinOp::Ne
                | BinOp::Lt
                | BinOp::Le
                | BinOp::Gt
                | BinOp::Ge,
            ..
        } | Expr::UnaryOp {
            op: UnaryOp::Not,
            ..
        }
    )
}

/// Make a condition false where SQL makes it unknown, so that it has two values
/// for whatever reads it next. The expression evaluator returns NULL for
/// `id <> NULL` and `NOT (id = NULL)`, and NULL is not TRUE.
fn only_true(part: Expr) -> Expr {
    let is_value = |expr: &Expr| matches!(expr, Expr::Literal { value, .. } if !value.is_null());
    let exact = match expr_to_filter(&part) {
        Filter::Compare {
            field,
            op: CompareOp::Ne,
            value,
        } if !value.is_null() => {
            let stored = Expr::IsNull {
                operand: Box::new(Expr::Column {
                    field,
                    span: Span::synthetic(),
                }),
                negated: true,
                span: Span::synthetic(),
            };
            return both(BinOp::And, stored, part);
        }
        Filter::Compare { value, .. } => !value.is_null(),
        Filter::CompareExpr { lhs, op, rhs } => {
            op != CompareOp::Ne
                && (is_value(&lhs) || is_value(&rhs))
                && ![&lhs, &rhs].into_iter().any(|side| {
                    any_part(side, |inner| {
                        needs_null_logic(inner) || matches!(inner, Expr::Between { .. })
                    })
                })
        }
        Filter::In { values, .. } => !values.iter().any(Value::is_null),
        Filter::Between { low, high, .. } => !low.is_null() && !high.is_null(),
        Filter::IsNull(_)
        | Filter::IsNotNull(_)
        | Filter::Like { .. }
        | Filter::StartsWith { .. }
        | Filter::EndsWith { .. }
        | Filter::Contains { .. } => true,
        Filter::CompareFields { .. } | Filter::And(..) | Filter::Or(..) | Filter::Not(_) => false,
    };
    if exact {
        return part;
    }
    let is_true = |part| both(BinOp::Eq, part, Expr::lit(Value::Boolean(true)));
    // A JOIN sends only these to the expression evaluator.
    if needs_null_logic(&part) {
        is_true(part)
    } else {
        is_true(is_true(part))
    }
}

/// Apply `only_true` to each condition of a WHERE.
fn only_true_where(predicate: Expr) -> Expr {
    match predicate {
        Expr::BinaryOp {
            op: op @ (BinOp::And | BinOp::Or),
            lhs,
            rhs,
            ..
        } => both(op, only_true_where(*lhs), only_true_where(*rhs)),
        part => only_true(part),
    }
}

/// Names every stored row answers to without declaring them.
fn is_row_field(name: &str) -> bool {
    returning_public_envelope_column(name)
        || matches!(
            name,
            "entity_id"
                | "row_id"
                | "created_at"
                | "updated_at"
                | "red_sequence_id"
                | "red_collection"
                | "red_kind"
        )
}

impl RedDBRuntime {
    /// Check that the caller may run each subquery of `expr` as a SELECT.
    pub(super) fn check_subquery_privileges(&self, expr: &Expr) -> RedDBResult<()> {
        let mut subqueries = Vec::new();
        visit_expr(expr, &mut |part| {
            if let Expr::Subquery { query, .. } = part {
                subqueries.push(&query.query);
            }
        });
        for subquery in subqueries {
            let body = self.rewrite_view_refs((**subquery).clone())?;
            self.check_query_privilege(&body)
                .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))?;
        }
        Ok(())
    }

    /// Refuse a condition with a subquery that would give a wrong answer, before
    /// a write chooses its rows with it. `outer` has the tables of the write.
    pub(super) fn refuse_wrong_subqueries(
        &self,
        predicate: &Expr,
        outer: &[String],
    ) -> RedDBResult<()> {
        let mut subqueries = Vec::new();
        visit_expr(predicate, &mut |part| {
            if let Expr::Subquery { query, .. } = part {
                subqueries.push(query.query.as_ref());
            }
        });
        for query in subqueries {
            self.refuse_wrong_select(query, outer)?;
        }
        Ok(())
    }

    fn refuse_wrong_select(&self, query: &QueryExpr, outer: &[String]) -> RedDBResult<()> {
        // The SELECT of a view runs too.
        let query = &self.rewrite_view_refs(query.clone())?;
        if let QueryExpr::Table(table) = query {
            // A subquery reads the current rows, whatever its AS OF says.
            if table.as_of.is_some() {
                return Err(RedDBError::Query(
                    "NOT_YET_SUPPORTED: AS OF in the subquery of an UPDATE or ON CONFLICT; run SELECT id ... AS OF ... first, then UPDATE ... WHERE id IN (...) with the values it returned".to_string(),
                ));
            }
        }
        // The sort ignores a window function (B-464).
        let is_window = |part: &Expr| matches!(part, Expr::WindowFunctionCall { .. });
        if sort_keys(query).any(|key| any_part(key, is_window)) {
            return Err(RedDBError::Query(
                "NOT_YET_SUPPORTED: a window function in the ORDER BY of this subquery; select it in FROM (SELECT ..., ROW_NUMBER() OVER (...) AS r ...) and write ORDER BY r".to_string(),
            ));
        }
        let tables = [outer, &relation_scopes_for_query(query)].concat();
        if let Some(field) = sorts_by_unknown_table(query, &tables) {
            let table = match query {
                QueryExpr::Table(TableQuery {
                    alias: Some(alias), ..
                }) => alias,
                QueryExpr::Table(TableQuery {
                    source: None | Some(TableSource::Name(_)),
                    table,
                    ..
                }) => table,
                _ => "<table>",
            };
            return Err(RedDBError::Query(format!(
                "NOT_YET_SUPPORTED: ORDER BY {field} with LIMIT or OFFSET in the subquery of an UPDATE or ON CONFLICT; write the name or alias of its table first: ORDER BY {table}.{field}"
            )));
        }
        if let QueryExpr::Join(join) = query {
            if let Some((field, advice)) = joins_by_unknown_table(join, &tables) {
                return Err(RedDBError::Query(format!(
                    "NOT_YET_SUPPORTED: {field} with a JOIN in the subquery of an UPDATE or ON CONFLICT; write the name or alias of its table first, in the same case as in FROM: {advice}"
                )));
            }
        }
        for select in selects_in_from(query) {
            self.refuse_wrong_select(select, &tables)?;
        }
        for select in &SelectReads::of(query).subqueries {
            self.refuse_wrong_select(select, &tables)?;
        }
        Ok(())
    }

    /// Replace every subquery of a WHERE clause with its result. Conditions
    /// without one stay as they are; the others select a row only when TRUE.
    pub(super) fn resolve_where_subqueries(
        &self,
        expr: Expr,
        outer_scopes: &OuterScope<'_>,
        frame: &dyn ReadFrame,
    ) -> RedDBResult<Expr> {
        match expr {
            Expr::BinaryOp {
                op: op @ (BinOp::And | BinOp::Or),
                lhs,
                rhs,
                span,
            } => Ok(Expr::BinaryOp {
                op,
                lhs: Box::new(self.resolve_where_subqueries(*lhs, outer_scopes, frame)?),
                rhs: Box::new(self.resolve_where_subqueries(*rhs, outer_scopes, frame)?),
                span,
            }),
            part if !contains_subquery(&part) => Ok(part),
            part => {
                let part = self.resolve_expr_subqueries(part, outer_scopes, frame)?;
                // EXISTS keeps its inner query and is bound to each outer row later.
                let has_exists = any_part(
                    &part,
                    |part| matches!(part, Expr::FunctionCall { name, .. } if name == EXISTS_EXPR),
                );
                Ok(if has_exists { part } else { only_true(part) })
            }
        }
    }

    /// Replace the subqueries of a JOIN and of the SELECTs it joins with their
    /// results. The conditions in the `ON` of an inner join are part of its
    /// filter. HAVING refuses a subquery, and a LATERAL SELECT runs per row.
    pub(super) fn resolve_join_subqueries(
        &self,
        join: &mut JoinQuery,
        frame: &dyn ReadFrame,
    ) -> RedDBResult<()> {
        name_join_sides(join);
        let lateral = join.lateral;
        for (side, per_row) in [(&mut join.left, false), (&mut join.right, lateral)] {
            if let QueryExpr::Join(inner) = side.as_mut() {
                self.resolve_join_subqueries(inner, frame)?;
            } else if !per_row && has_subquery(side) {
                **side = self.resolve_select_expr_subqueries((**side).clone(), frame)?;
            }
        }
        let outer_scopes = OuterScope::of([join.left.as_ref(), join.right.as_ref()]);
        if let Some(condition) = join.filter.as_ref().map(filter_to_expr) {
            if contains_subquery(&condition) {
                let condition = self.resolve_where_subqueries(condition, &outer_scopes, frame)?;
                join.filter = Some(expr_to_filter(&condition));
            }
        }
        let selected = join.return_items.iter_mut().filter_map(|item| match item {
            SelectItem::Expr { expr, .. } => Some(expr),
            SelectItem::Wildcard => None,
        });
        let sorted = join.order_by.iter_mut().flat_map(|key| &mut key.expr);
        for expr in selected.chain(sorted) {
            if contains_subquery(expr) {
                *expr = self.resolve_expr_subqueries(expr.clone(), &outer_scopes, frame)?;
            }
        }
        Ok(())
    }

    /// SQL reads an unqualified name that no table of the subquery has from the
    /// outer row. The inner scan would read NULL instead, so refuse it.
    /// `enclosing` has the SELECTs between `query` and the outer one.
    pub(super) fn refuse_unqualified_outer_columns(
        &self,
        query: &QueryExpr,
        outer: &OuterScope<'_>,
        enclosing: &[&QueryExpr],
    ) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        let names = unqualified_names(query);
        let mut visible = enclosing.to_vec();
        visible.push(query);
        for name in &names {
            if is_row_field(name)
                || visible.iter().any(|select| may_read(&db, select, name))
                || !outer.from.iter().any(|select| may_read(&db, select, name))
            {
                continue;
            }
            let place = match query {
                QueryExpr::Table(inner)
                    if matches!(inner.source, None | Some(TableSource::Name(_))) =>
                {
                    let inner = inner.alias.as_deref().unwrap_or(&inner.table);
                    format!("'{inner}', so it is one of the outer row; write '{inner}.{name}' to read it from '{inner}'")
                }
                _ => "the tables of the subquery, so it is one of the outer row".to_string(),
            };
            return Err(RedDBError::Query(format!(
                "NOT_YET_SUPPORTED: correlated subqueries are not supported yet: column '{name}' is not in {place}"
            )));
        }

        let around = match query {
            QueryExpr::Join(join) if join.lateral => &visible[..],
            _ => enclosing,
        };
        for select in selects_in_from(query) {
            self.refuse_unqualified_outer_columns(select, outer, around)?;
        }
        for select in &SelectReads::of(query).subqueries {
            self.refuse_unqualified_outer_columns(select, outer, &visible)?;
        }
        Ok(())
    }

    /// The unqualified names in `inner` that none of its tables can have.
    fn names_from_outside(&self, inner: &TableQuery) -> BTreeSet<String> {
        let db = self.inner.db.snapshot();
        let inner = QueryExpr::Table(inner.clone());
        let mut names = unqualified_names(&inner);
        names.retain(|name| !is_row_field(name) && !may_read(&db, &inner, name));
        names
    }

    /// The names without a table that `query` may read from the row around it:
    /// all but those that its own FROM has for certain.
    pub(super) fn names_from_around(&self, query: &QueryExpr) -> BTreeSet<String> {
        let db = self.inner.db.snapshot();
        let mut names = unqualified_names(query);
        names.retain(|name| name != "*" && !is_row_field(name) && !surely_reads(&db, query, name));
        names
    }

    /// Whether the rows of `table` can have a column `name`.
    pub(super) fn may_have_column(&self, table: &TableQuery, name: &str) -> bool {
        let table = QueryExpr::Table(table.clone());
        is_row_field(name) || may_read(&self.inner.db.snapshot(), &table, name)
    }

    /// Whether a nested SELECT in `expr` reads the current row of `scopes`.
    pub(super) fn reads_outer_row(&self, expr: &Expr, scopes: &[String]) -> bool {
        any_part(expr, |part| match part {
            Expr::FunctionCall { name, .. } => name == EXISTS_EXPR,
            Expr::Subquery { query, .. } => {
                query_references_outer_scope(&query.query, scopes)
                    || matches!(query.query.as_ref(), QueryExpr::Table(inner)
                        if !self.names_from_outside(inner).is_empty())
            }
            _ => false,
        })
    }

    /// Puts the values of `row` into the nested SELECTs of `expr`, and answers
    /// each EXISTS.
    pub(super) fn bind_outer_row(
        &self,
        expr: &mut Expr,
        relation: &str,
        columns: &[String],
        row: &[Expr],
        frame: &dyn ReadFrame,
    ) -> RedDBResult<()> {
        // A join can name its columns `b.n`.
        let ends_with = |column: &String, name: &str| {
            column
                .rsplit_once('.')
                .is_some_and(|(_, last)| last == name)
        };
        let value = |name: &str| {
            let position = columns.iter().position(|column| column == name);
            position.or_else(|| columns.iter().position(|column| ends_with(column, name)))
        };
        rewrite_expr(expr, &mut |part| {
            let exists = matches!(part, Expr::FunctionCall { name, .. } if name == EXISTS_EXPR);
            let subquery = match part {
                Expr::FunctionCall { args, .. } if exists => match args.as_mut_slice() {
                    [Expr::Subquery { query, .. }] => query,
                    _ => return Err(RedDBError::Query("EXISTS requires a SELECT".into())),
                },
                Expr::Subquery { query, .. } => query,
                _ => return Ok(false),
            };
            let QueryExpr::Table(inner) = subquery.query.as_mut() else {
                return Err(RedDBError::Query(
                    "correlated subqueries of derived rows require a single inner table".into(),
                ));
            };
            let from_outside = self.names_from_outside(inner);
            let is_own_name = inner.alias.as_deref().unwrap_or(&inner.table) == relation;
            if let Some(mut predicate) = inner.where_expr.take() {
                rewrite_expr(&mut predicate, &mut |part| {
                    let Expr::Column {
                        field: FieldRef::TableColumn { table, column },
                        ..
                    } = part
                    else {
                        return Ok(false);
                    };
                    let index = if table == relation && !is_own_name {
                        Some(value(column).ok_or_else(|| {
                            RedDBError::Query(format!("unknown column {relation}.{column}"))
                        })?)
                    } else if table.is_empty() && from_outside.contains(column) {
                        value(column)
                    } else {
                        None
                    };
                    if let Some(index) = index {
                        *part = row[index].clone();
                    }
                    Ok(index.is_some())
                })?;
                // As in `having_exists`: a NULL equals nothing, not even NULL.
                inner.where_expr = Some(if exists {
                    only_true_where(predicate)
                } else {
                    predicate
                });
                inner.filter = None;
            }
            if let Some(name) = self
                .names_from_outside(inner)
                .iter()
                .find(|name| value(name).is_some())
            {
                return Err(RedDBError::Query(format!(
                    "a subquery can read the outer column '{name}' only in WHERE"
                )));
            }
            if exists {
                inner.limit = Some(inner.limit.unwrap_or(1).min(1));
            }
            let select = self.rewrite_view_refs((*subquery.query).clone())?;
            self.check_query_privilege(&select)
                .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))?;
            if exists {
                let outer = derived_row(relation, columns);
                let outer = OuterScope::of([&outer]);
                let rows = self.execute_expr_subquery_values(subquery.clone(), &outer, frame)?;
                *part = Expr::lit(Value::Boolean(!rows.is_empty()));
            }
            Ok(true)
        })
    }
}

/// The names that `query` reads without the name of a table.
fn unqualified_names(query: &QueryExpr) -> BTreeSet<String> {
    let reads = SelectReads::of(query);
    let unqualified = |field: &FieldRef| match field {
        FieldRef::TableColumn { table, column } if table.is_empty() => Some(column.clone()),
        _ => None,
    };
    let is_alias = |name: &String| {
        output_columns(query).iter().any(
            |item| matches!(item, SelectItem::Expr { alias: Some(alias), .. } if alias == name),
        )
    };
    let mut names: BTreeSet<String> = reads
        .fields_after_grouping
        .iter()
        .filter_map(unqualified)
        .filter(|name| !is_alias(name))
        .collect();
    names.extend(reads.fields.iter().filter_map(unqualified));
    names
}

/// `None` if `table` doesn't say which columns it has.
fn declares(db: &RedDB, table: &str, name: &str) -> Option<bool> {
    let contract = db.collection_contract_arc(table)?;
    let columns = &contract.declared_columns;
    (!columns.is_empty()).then(|| {
        columns
            .iter()
            .any(|column| column.name.eq_ignore_ascii_case(name))
    })
}

/// Whether the FROM of `query` declares a column `name`.
fn surely_reads(db: &RedDB, query: &QueryExpr, name: &str) -> bool {
    match query {
        QueryExpr::Table(table) => match &table.source {
            None | Some(TableSource::Name(_)) => declares(db, &table.table, name) == Some(true),
            _ => false,
        },
        QueryExpr::Join(join) => {
            surely_reads(db, &join.left, name) || surely_reads(db, &join.right, name)
        }
        _ => false,
    }
}

/// Whether a column `name` can come from the FROM of `query`.
fn may_read(db: &RedDB, query: &QueryExpr, name: &str) -> bool {
    match query {
        QueryExpr::Table(table) => table_may_read(db, table, name),
        QueryExpr::Join(join) => join_may_read(db, join, name),
        _ => true,
    }
}

pub(super) fn join_may_read(db: &RedDB, join: &JoinQuery, name: &str) -> bool {
    is_row_field(name) || may_read(db, &join.left, name) || may_read(db, &join.right, name)
}

pub(super) fn table_may_read(db: &RedDB, table: &TableQuery, name: &str) -> bool {
    let is_name = |column: &String| column.eq_ignore_ascii_case(name);
    is_row_field(name)
        || match &table.source {
            None | Some(TableSource::Name(_)) => {
                declares(db, &table.table, name) != Some(false)
                    || db
                        .collection_contract_arc(&table.table)
                        .is_some_and(|contract| may_have_undeclared_field(db, &contract, name))
            }
            Some(TableSource::Subquery(select)) => may_give(db, select, name),
            Some(TableSource::SetOperation { left, .. }) => may_give(db, left, name),
            Some(TableSource::Values { columns, .. }) => columns.iter().any(is_name),
            Some(TableSource::Unnest {
                column, ordinality, ..
            }) => is_name(column) || ordinality.iter().any(is_name),
            Some(TableSource::Recursive {
                columns, anchor, ..
            }) => columns.iter().any(is_name) || columns.is_empty() && may_give(db, anchor, name),
            Some(_) => true,
        }
}

/// Whether the rows of `table` have a column `name` for certain. A collection
/// that takes any field doesn't say so.
pub(super) fn table_has_column(db: &RedDB, table: &TableQuery, name: &str) -> bool {
    use crate::catalog::SchemaMode;

    let is_name = |column: &String| column.eq_ignore_ascii_case(name);
    match &table.source {
        None | Some(TableSource::Name(_)) => {
            declares(db, &table.table, name) == Some(true)
                || db
                    .collection_contract_arc(&table.table)
                    .is_some_and(|contract| {
                        contract.schema_mode == SchemaMode::SemiStructured
                            && may_have_undeclared_field(db, &contract, name)
                    })
        }
        Some(TableSource::Subquery(select)) => gives(db, select, name),
        Some(TableSource::SetOperation { left, .. }) => gives(db, left, name),
        Some(TableSource::Values { columns, .. }) => columns.iter().any(is_name),
        Some(TableSource::Unnest {
            column, ordinality, ..
        }) => is_name(column) || ordinality.iter().any(is_name),
        Some(TableSource::Recursive {
            columns, anchor, ..
        }) => columns.iter().any(is_name) || columns.is_empty() && gives(db, anchor, name),
        Some(_) => false,
    }
}

/// Whether the rows of `query` have a column `name` for certain.
fn gives(db: &RedDB, query: &QueryExpr, name: &str) -> bool {
    let reads = || has_column(db, query, name);
    let columns = output_columns(query);
    columns.is_empty() && reads()
        || columns.iter().any(|item| match item {
            SelectItem::Wildcard => reads(),
            SelectItem::Expr {
                alias: Some(alias), ..
            } => alias.eq_ignore_ascii_case(name),
            SelectItem::Expr {
                expr:
                    Expr::Column {
                        field: FieldRef::TableColumn { column, .. },
                        ..
                    },
                ..
            } => column.eq_ignore_ascii_case(name),
            SelectItem::Expr { .. } => false,
        })
}

/// Whether the FROM of `query` has a column `name` for certain.
fn has_column(db: &RedDB, query: &QueryExpr, name: &str) -> bool {
    match query {
        QueryExpr::Table(table) => table_has_column(db, table, name),
        QueryExpr::Join(join) => {
            has_column(db, &join.left, name) || has_column(db, &join.right, name)
        }
        _ => false,
    }
}

/// Whether the rows of `query` can have a column `name`.
fn may_give(db: &RedDB, query: &QueryExpr, name: &str) -> bool {
    let columns = output_columns(query);
    columns.is_empty() && may_read(db, query, name)
        || columns.iter().any(|item| match item {
            SelectItem::Wildcard => may_read(db, query, name),
            SelectItem::Expr {
                alias: Some(alias), ..
            } => alias.eq_ignore_ascii_case(name),
            SelectItem::Expr {
                expr:
                    Expr::Column {
                        field: FieldRef::TableColumn { column, .. },
                        ..
                    },
                ..
            } => column.eq_ignore_ascii_case(name),
            // No column can be read by a name that the statement doesn't give.
            SelectItem::Expr { .. } => false,
        })
}

fn output_columns(query: &QueryExpr) -> &[SelectItem] {
    match query {
        QueryExpr::Table(table) => &table.select_items,
        QueryExpr::Join(join) => &join.return_items,
        _ => &[],
    }
}
