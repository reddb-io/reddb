//! Run the subqueries of a WHERE clause once, before any row is read.

use super::authz::policy_columns::returning_public_envelope_column;
use super::impl_core_outer_scope::relation_scopes_for_query;
use super::join_filter::may_have_undeclared_field;
use super::statement_frame::ReadFrame;
use super::RedDBRuntime;
use crate::{RedDBError, RedDBResult};
use reddb_engine::query::parameters::visit_expr;
use reddb_rql::ast::{
    BinOp, CompareOp, Expr, FieldRef, Filter, JoinQuery, QueryExpr, SelectItem, Span, TableSource,
    UnaryOp, EXISTS_EXPR,
};
use reddb_rql::sql_lowering::{expr_to_filter, filter_to_expr};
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

fn collect_unqualified(expr: &Expr, names: &mut BTreeSet<String>) {
    visit_expr(expr, &mut |part| {
        if let Expr::Column { field, .. } = part {
            collect_unqualified_field(field, names);
        }
    });
}

fn collect_unqualified_field(field: &FieldRef, names: &mut BTreeSet<String>) {
    if let FieldRef::TableColumn { table, column } = field {
        if table.is_empty() {
            names.insert(column.clone());
        }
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
    /// Replace every subquery of a WHERE clause with its result. Conditions
    /// without one stay as they are; the others select a row only when TRUE.
    pub(super) fn resolve_where_subqueries(
        &self,
        expr: Expr,
        outer_scopes: &[String],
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

    /// Replace the subqueries in the clauses of a JOIN with their results. The
    /// conditions in the `ON` of an inner join are part of its filter. HAVING
    /// refuses a subquery, and a table or SELECT that is joined runs its own.
    pub(super) fn resolve_join_subqueries(
        &self,
        join: &mut JoinQuery,
        frame: &dyn ReadFrame,
    ) -> RedDBResult<()> {
        let mut outer_scopes = Vec::new();
        for side in [&mut join.left, &mut join.right] {
            if let QueryExpr::Join(inner) = side.as_mut() {
                self.resolve_join_subqueries(inner, frame)?;
            }
            outer_scopes.extend(relation_scopes_for_query(side));
        }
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

    /// SQL reads an unqualified name that only the outer table declares from
    /// the outer row. The inner scan would read NULL instead, so refuse it.
    pub(super) fn refuse_unqualified_outer_columns(
        &self,
        query: &QueryExpr,
        outer_scopes: &[String],
    ) -> RedDBResult<()> {
        let QueryExpr::Table(inner) = query else {
            return Ok(());
        };
        match &inner.source {
            Some(TableSource::SetOperation { left, right, .. }) => {
                self.refuse_unqualified_outer_columns(left, outer_scopes)?;
                return self.refuse_unqualified_outer_columns(right, outer_scopes);
            }
            None | Some(TableSource::Name(_)) => {}
            Some(_) => return Ok(()),
        }
        let db = self.inner.db.snapshot();
        let declares = |table: &str, name: &str| {
            db.collection_contract_arc(table).map(|contract| {
                contract
                    .declared_columns
                    .iter()
                    .any(|column| column.name.eq_ignore_ascii_case(name))
            })
        };
        let Some(contract) = db
            .collection_contract_arc(&inner.table)
            .filter(|contract| !contract.declared_columns.is_empty())
        else {
            return Ok(());
        };

        let mut names = BTreeSet::new();
        let mut aliases = BTreeSet::new();
        // GROUP BY, HAVING and ORDER BY can also name an output column.
        let mut grouped = BTreeSet::new();
        for item in &inner.select_items {
            if let SelectItem::Expr { expr, alias } = item {
                collect_unqualified(expr, &mut names);
                aliases.extend(alias.clone());
            }
        }
        if let Some(expr) = &inner.where_expr {
            collect_unqualified(expr, &mut names);
        }
        for expr in inner.group_by_exprs.iter().chain(&inner.having_expr) {
            collect_unqualified(expr, &mut grouped);
        }
        for clause in &inner.order_by {
            match &clause.expr {
                Some(expr) => collect_unqualified(expr, &mut grouped),
                None => collect_unqualified_field(&clause.field, &mut grouped),
            }
        }
        names.extend(grouped.difference(&aliases).cloned());

        for name in &names {
            if is_row_field(name)
                || declares(&inner.table, name) == Some(true)
                || may_have_undeclared_field(&db, &contract, name)
            {
                continue;
            }
            if let Some(outer) = outer_scopes
                .iter()
                .find(|outer| declares(outer, name) == Some(true))
            {
                return Err(RedDBError::Query(format!(
                    "NOT_YET_SUPPORTED: correlated subqueries are not supported yet: column '{name}' is declared in '{outer}' but not in '{inner}'; write '{inner}.{name}' to read it from '{inner}'",
                    inner = inner.alias.as_deref().unwrap_or(&inner.table),
                )));
            }
        }
        Ok(())
    }
}
