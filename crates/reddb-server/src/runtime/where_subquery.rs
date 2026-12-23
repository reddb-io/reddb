//! Run the subqueries of a WHERE clause once, before any row is read.

use super::authz::policy_columns::returning_public_envelope_column;
use super::impl_core_outer_scope::{selects_in_from, OuterScope, SelectReads};
use super::join_filter::may_have_undeclared_field;
use super::statement_frame::ReadFrame;
use super::{RedDB, RedDBRuntime};
use crate::{RedDBError, RedDBResult};
use reddb_engine::query::parameters::visit_expr;
use reddb_engine::query::runtime::projection_value::decode_projection_literal;
use reddb_rql::ast::{
    BinOp, CompareOp, Expr, FieldRef, Filter, JoinQuery, Projection, QueryExpr, SelectItem, Span,
    TableSource, UnaryOp, EXISTS_EXPR,
};
use reddb_rql::sql_lowering::{expr_to_filter, filter_to_expr, projection_from_literal};
use reddb_types::Value;
use std::collections::BTreeSet;

fn any_part(expr: &Expr, test: impl Fn(&Expr) -> bool) -> bool {
    let mut found = false;
    visit_expr(expr, &mut |part| found |= test(part));
    found
}

pub(super) fn contains_subquery(expr: &Expr) -> bool {
    any_part(expr, |part| matches!(part, Expr::Subquery { .. }))
}

/// Whether a SELECT, or one in its FROM, has a subquery in an expression.
fn has_subquery(query: &QueryExpr) -> bool {
    !SelectReads::of(query).subqueries.is_empty()
        || selects_in_from(query).into_iter().any(has_subquery)
}

fn sort_keys(query: &QueryExpr) -> impl Iterator<Item = &Expr> {
    let order_by = match query {
        QueryExpr::Table(table) => &table.order_by[..],
        QueryExpr::Join(join) => &join.order_by[..],
        _ => &[],
    };
    order_by.iter().filter_map(|key| key.expr.as_ref())
}

/// Visit what one SELECT evaluates as a select list: the list itself, GROUP BY,
/// and the function arguments in HAVING and ORDER BY.
fn visit_projected(query: &QueryExpr, visit: &mut impl FnMut(&Expr)) {
    let having = match query {
        QueryExpr::Table(table) => {
            let groups = table.group_by_exprs.iter();
            for expr in groups.chain(table.grouping_sets.iter().flatten()) {
                visit_expr(expr, visit);
            }
            let having = table.having.as_ref().map(filter_to_expr);
            table.having_expr.clone().or(having)
        }
        QueryExpr::Join(join) => join.having.clone(),
        _ => None,
    };
    for item in output_columns(query) {
        if let SelectItem::Expr { expr, .. } = item {
            visit_expr(expr, visit);
        }
    }
    for expr in having.iter().chain(sort_keys(query)) {
        visit_expr(expr, &mut |part| {
            if let Expr::FunctionCall { args, .. } = part {
                args.iter().for_each(|arg| visit_expr(arg, visit));
            }
        });
    }
}

/// A select list writes a constant as text and reads it back by its looks:
/// `'007'` becomes 7, `''` becomes NULL and `2.0` becomes 2 (B-460). The value
/// of a subquery is written the same way, and it isn't known yet.
fn may_change_when_projected(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery { .. } => true,
        Expr::Literal { value, .. } => match projection_from_literal(value) {
            Some(Projection::Column(text)) => {
                decode_projection_literal(&text).as_ref() != Some(value)
            }
            _ => false,
        },
        _ => false,
    }
}

fn both(op: BinOp, lhs: Expr, rhs: Expr) -> Expr {
    Expr::BinaryOp {
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        span: Span::synthetic(),
    }
}

/// Conditions that a `Filter` tests wrong when an operand is NULL.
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

/// Make a condition false where SQL makes it unknown. `Filter` has no third
/// value, so there `id <> NULL` and `NOT (id = NULL)` accept rows. The
/// expression evaluator returns NULL for both, and NULL is not TRUE.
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
    /// Refuse a condition with a subquery that would give a wrong answer, before
    /// a write chooses its rows with it.
    pub(super) fn refuse_wrong_subqueries(&self, predicate: &Expr) -> RedDBResult<()> {
        let mut subqueries = Vec::new();
        visit_expr(predicate, &mut |part| {
            if let Expr::Subquery { query, .. } = part {
                subqueries.push(query.query.as_ref());
            }
        });
        for query in subqueries {
            self.refuse_wrong_select(query)?;
        }
        Ok(())
    }

    fn refuse_wrong_select(&self, query: &QueryExpr) -> RedDBResult<()> {
        // A SELECT over a view uses only some of its own clauses (B-350).
        if let QueryExpr::Table(table) = query {
            let named = matches!(table.source, None | Some(TableSource::Name(_)));
            let views = self.inner.views.read();
            if named && views.get(&table.table).is_some_and(|v| !v.materialized) {
                return Err(RedDBError::Query(format!(
                    "NOT_YET_SUPPORTED: the view '{}' in the subquery of an UPDATE or ON CONFLICT; read its tables directly instead",
                    table.table
                )));
            }
        }
        let mut changed = false;
        visit_projected(query, &mut |part| {
            changed |= may_change_when_projected(part)
        });
        if changed {
            return Err(RedDBError::Query(
                "NOT_YET_SUPPORTED: a value in this subquery could change; write '007' as TRIM('007 '), 2.0 as CAST(2 AS FLOAT), and a subquery in a select list as a statement of its own".to_string(),
            ));
        }
        // The sort ignores a window function (B-464).
        let is_window = |part: &Expr| matches!(part, Expr::WindowFunctionCall { .. });
        if sort_keys(query).any(|key| any_part(key, is_window)) {
            return Err(RedDBError::Query(
                "NOT_YET_SUPPORTED: a window function in the ORDER BY of this subquery; select it in FROM (SELECT ..., ROW_NUMBER() OVER (...) AS r ...) and write ORDER BY r".to_string(),
            ));
        }
        for select in selects_in_from(query) {
            self.refuse_wrong_select(select)?;
        }
        for select in &SelectReads::of(query).subqueries {
            self.refuse_wrong_select(select)?;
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
        for select in &reads.subqueries {
            self.refuse_unqualified_outer_columns(select, outer, &visible)?;
        }
        Ok(())
    }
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

/// Whether a column `name` can come from the FROM of `query`.
fn may_read(db: &RedDB, query: &QueryExpr, name: &str) -> bool {
    let is_name = |column: &String| column.eq_ignore_ascii_case(name);
    match query {
        QueryExpr::Table(table) => match &table.source {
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
        },
        QueryExpr::Join(join) => may_read(db, &join.left, name) || may_read(db, &join.right, name),
        _ => true,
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
