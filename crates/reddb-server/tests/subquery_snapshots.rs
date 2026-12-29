mod support {
    pub mod parser_hardening;
}

use reddb_rql::ast::{Expr, Filter, QueryExpr};
use reddb_rql::parser;
use support::parser_hardening::secret_redactor;

fn fmt_parse_error(input: &str) -> String {
    match parser::parse(input) {
        Ok(_) => format!("UNEXPECTED OK\ninput: {:?}\n", input),
        Err(e) => format!("input: {:?}\nkind:  {:?}\nerror: {}\n", input, e.kind, e),
    }
}

macro_rules! snap_redacted {
    ($name:ident, $input:expr) => {
        #[test]
        fn $name() {
            let _g = secret_redactor::install_redactions();
            insta::assert_snapshot!(stringify!($name), fmt_parse_error($input));
        }
    };
}

snap_redacted!(subq_in_eof_after_lparen, "SELECT * FROM t WHERE id IN (");
snap_redacted!(
    subq_in_unterminated_inner,
    "SELECT * FROM t WHERE id IN (SELECT id FROM u"
);
snap_redacted!(
    subq_not_in_subquery,
    "SELECT * FROM t WHERE id NOT IN (SELECT id FROM u)"
);

#[test]
fn subq_exists_basic() {
    assert_table_where_contains_subquery("SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u)");
}

snap_redacted!(
    subq_exists_eof_after_keyword,
    "SELECT * FROM t WHERE EXISTS"
);
#[test]
fn subq_not_exists_basic() {
    let sql = "SELECT * FROM t WHERE NOT EXISTS (SELECT 1 FROM u)";
    assert_table_where_contains_subquery(sql);
    let QueryExpr::Table(table) = parse_query(sql) else {
        unreachable!()
    };
    assert!(
        matches!(table.filter, Some(Filter::Not(_)))
            || matches!(table.where_expr, Some(Expr::UnaryOp { .. })),
        "negation must be preserved"
    );
}

snap_redacted!(
    subq_scalar_eq_unterminated,
    "SELECT * FROM t WHERE x = (SELECT"
);

snap_redacted!(subq_from_eof_after_lparen, "SELECT * FROM (");
snap_redacted!(
    subq_from_inner_not_select,
    "SELECT * FROM (DELETE FROM t) AS x"
);
snap_redacted!(
    subq_from_unterminated,
    "SELECT * FROM (SELECT id FROM t AS sub"
);

snap_redacted!(
    subq_correlated_eq_outer_dot_col,
    "SELECT * FROM users u WHERE u.id = \
     (SELECT user_id FROM orders o WHERE o.user_id = u.id)"
);
snap_redacted!(
    subq_correlated_in_outer_dot_col,
    "SELECT * FROM users u WHERE u.id IN \
     (SELECT user_id FROM orders o WHERE o.user_id = u.id)"
);
snap_redacted!(
    subq_correlated_dangling_dot,
    "SELECT * FROM users u WHERE u.id IN \
     (SELECT user_id FROM orders o WHERE o. = u.id)"
);

fn parse_query(input: &str) -> QueryExpr {
    parser::parse(input)
        .unwrap_or_else(|e| panic!("expected ok for {input:?}, got error: {e}"))
        .query
}

fn expr_contains_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery { .. } => true,
        Expr::BinaryOp { lhs, rhs, .. } => {
            expr_contains_subquery(lhs) || expr_contains_subquery(rhs)
        }
        Expr::UnaryOp { operand, .. } | Expr::Cast { inner: operand, .. } => {
            expr_contains_subquery(operand)
        }
        Expr::FunctionCall { args, .. } => args.iter().any(expr_contains_subquery),
        Expr::Case {
            branches, else_, ..
        } => {
            branches.iter().any(|(condition, value)| {
                expr_contains_subquery(condition) || expr_contains_subquery(value)
            }) || else_.as_deref().is_some_and(expr_contains_subquery)
        }
        Expr::IsNull { operand, .. } => expr_contains_subquery(operand),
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
        Expr::WindowFunctionCall { args, .. } => args.iter().any(expr_contains_subquery),
    }
}

fn filter_contains_subquery(filter: &Filter) -> bool {
    match filter {
        Filter::CompareExpr { lhs, rhs, .. } => {
            expr_contains_subquery(lhs) || expr_contains_subquery(rhs)
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            filter_contains_subquery(left) || filter_contains_subquery(right)
        }
        Filter::Not(inner) => filter_contains_subquery(inner),
        Filter::Compare { .. }
        | Filter::CompareFields { .. }
        | Filter::IsNull(_)
        | Filter::IsNotNull(_)
        | Filter::In { .. }
        | Filter::Between { .. }
        | Filter::Like { .. }
        | Filter::StartsWith { .. }
        | Filter::EndsWith { .. }
        | Filter::Contains { .. } => false,
    }
}

fn assert_table_where_contains_subquery(input: &str) {
    match parse_query(input) {
        QueryExpr::Table(t) => {
            let where_has_subquery = t.where_expr.as_ref().is_some_and(expr_contains_subquery)
                || t.filter.as_ref().is_some_and(filter_contains_subquery);
            assert!(
                where_has_subquery,
                "WHERE clause must preserve a Subquery expression for {input:?}"
            );
        }
        other => panic!("expected QueryExpr::Table, got {other:?}"),
    }
}

#[test]
fn happy_from_aliased_subquery_basic() {
    let q = parse_query("FROM (SELECT id FROM users) AS sub");
    match q {
        QueryExpr::Table(t) => {
            assert!(t.source.is_some(), "FROM-subquery must populate source");
            assert_eq!(t.alias.as_deref(), Some("sub"));
        }
        other => panic!("expected QueryExpr::Table, got {other:?}"),
    }
}

#[test]
fn happy_from_aliased_subquery_with_inner_where() {
    let q = parse_query("FROM (SELECT id FROM users WHERE active = TRUE) AS active_users");
    match q {
        QueryExpr::Table(t) => {
            assert!(t.source.is_some());
            assert_eq!(t.alias.as_deref(), Some("active_users"));
        }
        other => panic!("expected QueryExpr::Table, got {other:?}"),
    }
}

#[test]
fn happy_from_aliased_subquery_bare_alias_no_as() {
    let q = parse_query("FROM (SELECT id FROM t) sub");
    match q {
        QueryExpr::Table(t) => {
            assert!(t.source.is_some());
            assert_eq!(t.alias.as_deref(), Some("sub"));
        }
        other => panic!("expected QueryExpr::Table, got {other:?}"),
    }
}

#[test]
fn happy_from_aliased_subquery_no_alias() {
    let q = parse_query("FROM (SELECT id FROM t)");
    match q {
        QueryExpr::Table(t) => {
            assert!(t.source.is_some(), "FROM-subquery must populate source");
            assert!(t.alias.is_none(), "alias is optional on FROM-subquery");
        }
        other => panic!("expected QueryExpr::Table, got {other:?}"),
    }
}

#[test]
fn happy_from_aliased_subquery_with_outer_where() {
    let q = parse_query("FROM (SELECT id FROM users) AS sub WHERE sub.id = 1");
    match q {
        QueryExpr::Table(t) => {
            assert!(t.source.is_some());
            assert_eq!(t.alias.as_deref(), Some("sub"));
            assert!(
                t.where_expr.is_some() || t.filter.is_some(),
                "outer WHERE must populate where_expr or filter"
            );
        }
        other => panic!("expected QueryExpr::Table, got {other:?}"),
    }
}

#[test]
fn happy_from_aliased_subquery_with_outer_limit() {
    let q = parse_query("FROM (SELECT id FROM users) AS sub LIMIT 10");
    match q {
        QueryExpr::Table(t) => {
            assert_eq!(t.limit, Some(10));
            assert_eq!(t.alias.as_deref(), Some("sub"));
        }
        other => panic!("expected QueryExpr::Table, got {other:?}"),
    }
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
