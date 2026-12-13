//! Pinned subquery parse-error snapshots and happy-path regressions (issue #106).

mod support {
    pub mod parser_hardening;
}

use reddb_rql::ast::{Expr, Filter, QueryExpr, TableQuery};
use support::parser_hardening::parse_query;

parse_error_snaps! {
    redacted;
    subq_in_eof_after_lparen => "SELECT * FROM t WHERE id IN (",
    subq_in_unterminated_inner => "SELECT * FROM t WHERE id IN (SELECT id FROM u",
    subq_not_in_subquery => "SELECT * FROM t WHERE id NOT IN (SELECT id FROM u)",
    subq_exists_eof_after_keyword => "SELECT * FROM t WHERE EXISTS",
    subq_scalar_eq_unterminated => "SELECT * FROM t WHERE x = (SELECT",
    subq_from_eof_after_lparen => "SELECT * FROM (",
    subq_from_inner_not_select => "SELECT * FROM (DELETE FROM t) AS x",
    subq_from_unterminated => "SELECT * FROM (SELECT id FROM t AS sub",
    subq_correlated_eq_outer_dot_col => "SELECT * FROM users u WHERE u.id = (SELECT user_id FROM orders o WHERE o.user_id = u.id)",
    subq_correlated_in_outer_dot_col => "SELECT * FROM users u WHERE u.id IN (SELECT user_id FROM orders o WHERE o.user_id = u.id)",
    subq_correlated_dangling_dot => "SELECT * FROM users u WHERE u.id IN (SELECT user_id FROM orders o WHERE o. = u.id)",
}

fn parse_table(input: &str) -> TableQuery {
    match parse_query(input) {
        QueryExpr::Table(t) => t,
        other => panic!("expected QueryExpr::Table, got {other:?}"),
    }
}

fn expr_contains_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery { .. } => true,
        Expr::BinaryOp { lhs, rhs, .. } => {
            expr_contains_subquery(lhs) || expr_contains_subquery(rhs)
        }
        Expr::UnaryOp { operand, .. }
        | Expr::Cast { inner: operand, .. }
        | Expr::IsNull { operand, .. } => expr_contains_subquery(operand),
        Expr::FunctionCall { args, .. } | Expr::WindowFunctionCall { args, .. } => {
            args.iter().any(expr_contains_subquery)
        }
        Expr::Case {
            branches, else_, ..
        } => {
            branches
                .iter()
                .any(|(c, v)| expr_contains_subquery(c) || expr_contains_subquery(v))
                || else_.as_deref().is_some_and(expr_contains_subquery)
        }
        Expr::InList { target, values, .. } => {
            expr_contains_subquery(target) || values.iter().any(expr_contains_subquery)
        }
        Expr::Between {
            target, low, high, ..
        } => {
            expr_contains_subquery(target)
                || expr_contains_subquery(low)
                || expr_contains_subquery(high)
        }
        Expr::Literal { .. } | Expr::Column { .. } | Expr::Parameter { .. } => false,
    }
}

fn filter_contains_subquery(filter: &Filter) -> bool {
    match filter {
        Filter::CompareExpr { lhs, rhs, .. } => {
            expr_contains_subquery(lhs) || expr_contains_subquery(rhs)
        }
        Filter::And(l, r) | Filter::Or(l, r) => {
            filter_contains_subquery(l) || filter_contains_subquery(r)
        }
        Filter::Not(inner) => filter_contains_subquery(inner),
        _ => false,
    }
}

fn assert_table_where_contains_subquery(input: &str) {
    let t = parse_table(input);
    let has = t.where_expr.as_ref().is_some_and(expr_contains_subquery)
        || t.filter.as_ref().is_some_and(filter_contains_subquery);
    assert!(
        has,
        "WHERE clause must preserve a Subquery expression for {input:?}"
    );
}

#[test]
fn happy_from_aliased_subquery_basic() {
    let t = parse_table("FROM (SELECT id FROM users) AS sub");
    assert!(t.source.is_some(), "FROM-subquery must populate source");
    assert_eq!(t.alias.as_deref(), Some("sub"));
}

#[test]
fn happy_from_aliased_subquery_with_inner_where() {
    let t = parse_table("FROM (SELECT id FROM users WHERE active = TRUE) AS active_users");
    assert!(t.source.is_some());
    assert_eq!(t.alias.as_deref(), Some("active_users"));
}

#[test]
fn happy_from_aliased_subquery_bare_alias_no_as() {
    let t = parse_table("FROM (SELECT id FROM t) sub");
    assert!(t.source.is_some());
    assert_eq!(t.alias.as_deref(), Some("sub"));
}

#[test]
fn happy_from_aliased_subquery_no_alias() {
    let t = parse_table("FROM (SELECT id FROM t)");
    assert!(t.source.is_some(), "FROM-subquery must populate source");
    assert!(t.alias.is_none(), "alias is optional on FROM-subquery");
}

#[test]
fn happy_from_aliased_subquery_with_outer_where() {
    let t = parse_table("FROM (SELECT id FROM users) AS sub WHERE sub.id = 1");
    assert!(t.source.is_some());
    assert_eq!(t.alias.as_deref(), Some("sub"));
    assert!(
        t.where_expr.is_some() || t.filter.is_some(),
        "outer WHERE must populate where_expr or filter"
    );
}

#[test]
fn happy_from_aliased_subquery_with_outer_limit() {
    let t = parse_table("FROM (SELECT id FROM users) AS sub LIMIT 10");
    assert_eq!(t.limit, Some(10));
    assert_eq!(t.alias.as_deref(), Some("sub"));
}

#[test]
fn happy_where_in_subquery_after_subquery_ast_lands() {
    assert_table_where_contains_subquery("SELECT * FROM t WHERE id IN (SELECT id FROM u)");
}

#[test]
fn happy_scalar_subquery_after_subquery_ast_lands() {
    assert_table_where_contains_subquery("SELECT * FROM t WHERE x = (SELECT MAX(y) FROM u)");
}

#[test]
fn happy_scalar_lt_subquery_after_subquery_ast_lands() {
    assert_table_where_contains_subquery("SELECT * FROM t WHERE x < (SELECT MAX(y) FROM u)");
}

#[test]
fn subq_exists_basic() {
    assert_table_where_contains_subquery("SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u)");
}

#[test]
fn subq_not_exists_basic() {
    assert_table_where_contains_subquery("SELECT * FROM t WHERE NOT EXISTS (SELECT 1 FROM u)");
}
