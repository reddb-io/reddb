//! Refuse a write whose condition compares with NULL through `<>` or `NOT`.
//!
//! SQL calls such a comparison unknown, and it matches no row. A row filter has
//! no third value, so `n <> NULL` and `NOT (n = NULL)` match every row that has
//! a value in `n`, and a DELETE removes them all (B-382). Until filters follow
//! ADR 0075, these writes stop before they change a row.
//!
//! Only the statement's own condition is read. The values of `$1` are already
//! in it, the row policies of the table are not.

use crate::RedDBError;
use reddb_rql::ast::{BinOp, Expr, Filter, OnConflictAction, QueryExpr, UnaryOp};
use reddb_rql::sql_lowering::filter_to_expr;

pub(super) fn matches_through_null(statement: &QueryExpr) -> bool {
    match statement {
        // With another table in the statement, the expression evaluator tests
        // the rows. It knows the unknown value.
        QueryExpr::Update(update) if update.source.is_none() => {
            condition(update.where_expr.as_ref(), update.filter.as_ref())
        }
        QueryExpr::Delete(delete) if delete.source.is_none() => {
            condition(delete.where_expr.as_ref(), delete.filter.as_ref())
        }
        QueryExpr::Insert(insert) => match insert.on_conflict.as_ref().map(|clause| &clause.action)
        {
            Some(OnConflictAction::DoUpdate { predicate, .. }) => {
                condition(predicate.as_ref(), None)
            }
            _ => false,
        },
        _ => false,
    }
}

pub(super) fn refusal() -> RedDBError {
    RedDBError::Query(
        "the condition of this write compares with NULL using <> or NOT, which could change \
         every row; use IS NULL or IS NOT NULL"
            .to_string(),
    )
}

fn condition(expr: Option<&Expr>, filter: Option<&Filter>) -> bool {
    match (expr, filter) {
        (Some(expr), _) => accepts(expr, false),
        (None, Some(filter)) => accepts(&filter_to_expr(filter), false),
        (None, None) => false,
    }
}

/// `negated` tells whether the expression is inside a NOT.
fn accepts(expr: &Expr, negated: bool) -> bool {
    match expr {
        Expr::BinaryOp { op, lhs, rhs, .. } => {
            let compares = *op == BinOp::Ne || (negated && is_comparison(*op));
            (compares && (is_null(lhs) || is_null(rhs)))
                || accepts(lhs, negated)
                || accepts(rhs, negated)
        }
        Expr::UnaryOp { op, operand, .. } => accepts(operand, negated || *op == UnaryOp::Not),
        // `n NOT IN (1, NULL)` is a list of its own and matches no row, as it
        // should. Only a NOT around a list with NULL matches.
        Expr::InList { target, values, .. } => {
            (negated && values.iter().any(is_null))
                || accepts(target, negated)
                || values.iter().any(|value| accepts(value, negated))
        }
        Expr::Between {
            target, low, high, ..
        } => {
            (negated && (is_null(low) || is_null(high)))
                || [target, low, high]
                    .into_iter()
                    .any(|part| accepts(part, negated))
        }
        Expr::IsNull { operand, .. } => accepts(operand, negated),
        Expr::Cast { inner, .. } => accepts(inner, negated),
        Expr::FunctionCall { args, .. } => args.iter().any(|arg| accepts(arg, negated)),
        Expr::Case {
            branches, else_, ..
        } => {
            branches
                .iter()
                .any(|(when, then)| accepts(when, negated) || accepts(then, negated))
                || else_.as_deref().is_some_and(|expr| accepts(expr, negated))
        }
        // The rows of a subquery are read, not written.
        Expr::Literal { .. }
        | Expr::Column { .. }
        | Expr::Parameter { .. }
        | Expr::Subquery { .. }
        | Expr::WindowFunctionCall { .. } => false,
    }
}

fn is_comparison(op: BinOp) -> bool {
    matches!(
        op,
        BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge
    )
}

/// NULL itself, or a calculation with it.
fn is_null(expr: &Expr) -> bool {
    match expr {
        Expr::Literal { value, .. } => value.is_null(),
        Expr::Cast { inner, .. } => is_null(inner),
        Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand,
            ..
        } => is_null(operand),
        Expr::BinaryOp {
            op: BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod,
            lhs,
            rhs,
            ..
        } => is_null(lhs) || is_null(rhs),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(sql: &str) -> bool {
        let parsed =
            reddb_rql::modes::parse_multi(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        matches_through_null(&parsed)
    }

    #[test]
    fn a_condition_that_matches_through_null_is_refused() {
        for condition in [
            "n <> NULL",
            "n != NULL",
            "NULL <> n",
            "id = 1 AND n <> NULL",
            "id = 1 OR n <> NULL",
            "n + NULL <> 5",
            "NOT (n = NULL)",
            "NOT (n > NULL)",
            "NOT (n IN (10, NULL))",
            "NOT (n BETWEEN NULL AND 5)",
            "n NOT BETWEEN NULL AND 5",
            "NOT (id = 1 AND n = NULL)",
        ] {
            assert!(
                refused(&format!("DELETE FROM t WHERE {condition}")),
                "{condition}"
            );
            assert!(
                refused(&format!("UPDATE t SET n = 1 WHERE {condition}")),
                "{condition}"
            );
        }
        assert!(refused(
            "INSERT INTO t (id, n) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET n = 2 WHERE t.n <> NULL"
        ));
    }

    #[test]
    fn other_conditions_stay() {
        for sql in [
            "DELETE FROM t",
            "DELETE FROM t WHERE n <> 5",
            "DELETE FROM t WHERE NOT (n = 5)",
            "DELETE FROM t WHERE n = NULL",
            "DELETE FROM t WHERE n > NULL",
            "DELETE FROM t WHERE n NOT IN (10, NULL)",
            "DELETE FROM t WHERE n IS NOT NULL",
            "DELETE FROM t WHERE NOT (n IS NULL)",
            "DELETE FROM t WHERE n IS DISTINCT FROM NULL",
            "DELETE FROM t WHERE NOT (n IS DISTINCT FROM NULL)",
            "DELETE FROM t WHERE COALESCE(n, NULL) <> 5",
            "DELETE FROM t WHERE NOT (id = 1) AND n = NULL",
            "DELETE FROM t WHERE id NOT IN (SELECT id FROM u WHERE n <> NULL)",
            "UPDATE t SET n = NULL WHERE id <> 1",
            "INSERT INTO t (id, n) VALUES (1, NULL)",
            "INSERT INTO t (id, n) VALUES (1, NULL) ON CONFLICT (id) DO NOTHING",
            "INSERT INTO t (id, n) VALUES (1, NULL) ON CONFLICT (id) DO UPDATE SET n = NULL WHERE t.n <> EXCLUDED.n",
            "UPDATE t SET n = 1 FROM u WHERE t.id = u.id AND t.n <> NULL",
            "SELECT id FROM t WHERE n <> NULL",
        ] {
            assert!(!refused(sql), "{sql}");
        }
    }
}
