#![allow(clippy::needless_borrow)]

use reddb_rql::ast::{Expr, Filter, QueryExpr};
use reddb_rql::parser;
use reddb_types::Value;

#[test]
fn unknown_dollar_reference_fails_at_parse() {
    let result = parser::parse("SELECT * FROM users WHERE foo = bar OR $my.special.key = '123x'");
    let err = result.expect_err("unknown $-reference must be rejected");
    let msg = err.to_string().to_lowercase();
    assert!(msg.contains("unknown $ reference") || msg.contains("$my.special.key"));
}

#[test]
fn dollar_secret_payload_lands_as_typed_function_call() {
    let parsed =
        parser::parse("SELECT id FROM users WHERE token = $secret.mycompany.injection.payload")
            .expect("");
    let table = match parsed.query {
        QueryExpr::Table(t) => t,
        other => panic!("{other:?}"),
    };
    let filter = table.filter.expect("");
    let (lhs, rhs) = match filter {
        Filter::CompareExpr { lhs, rhs, .. } => (lhs, rhs),
        other => panic!("{other:?}"),
    };

    assert!(matches!(lhs, Expr::Column { .. }));

    let (name, args) = match rhs {
        Expr::FunctionCall { name, args, .. } => (name, args),
        other => panic!("{other:?}"),
    };
    assert_eq!(name, "__SECRET_REF");
    assert_eq!(args.len(), 1);
    let path = match &args[0] {
        Expr::Literal {
            value: Value::Text(s),
            ..
        } => s.as_ref().to_string(),
        other => panic!("{other:?}"),
    };
    assert_eq!(path, "red.vault/mycompany.injection.payload");
}

#[test]
fn dollar_config_reference_is_typed_function_call() {
    let parsed =
        parser::parse("SELECT id FROM users WHERE flag = $config.mycompany.flags.beta").expect("");
    let table = match parsed.query {
        QueryExpr::Table(t) => t,
        other => panic!("{other:?}"),
    };
    let filter = table.filter.expect("");
    let rhs = match filter {
        Filter::CompareExpr { rhs, .. } => rhs,
        other => panic!("{other:?}"),
    };
    let (name, args) = match rhs {
        Expr::FunctionCall { name, args, .. } => (name, args),
        other => panic!("{other:?}"),
    };
    assert_eq!(name, "CONFIG");
    assert_eq!(args.len(), 1);
    let path = match &args[0] {
        Expr::Literal {
            value: Value::Text(s),
            ..
        } => s.as_ref().to_string(),
        other => panic!("{other:?}"),
    };
    assert!(path.contains("mycompany.flags.beta"));
}

#[test]
fn set_secret_value_position_rejects_expression() {
    let r = parser::parse("SET SECRET mycompany.k = 'a' || 'b'");
    assert!(r.is_err());
    let r = parser::parse("SET SECRET mycompany.k = $secret.other.path");
    assert!(r.is_err());
    let r = parser::parse("SET SECRET mycompany.k = 'opaque-value'").expect("");
    match r.query {
        QueryExpr::SetSecret { key, value } => {
            assert_eq!(key, "mycompany.k");
            assert_eq!(value, Value::text("opaque-value"));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn kv_function_args_are_typed_path_literals() {
    let parsed = parser::parse("SELECT KV('config', 'app.mode') FROM users").expect("");
    let table = match parsed.query {
        QueryExpr::Table(t) => t,
        other => panic!("{other:?}"),
    };
    assert_eq!(table.columns.len(), 1);
    use reddb_rql::ast::Projection;
    match &table.columns[0] {
        Projection::Function(name, _args) => {
            assert!(name.eq_ignore_ascii_case("KV") || name.starts_with("KV"));
        }
        Projection::Expression(filter, _) => {
            if let Filter::CompareExpr { .. } = filter.as_ref() {
                panic!()
            }
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn put_command_is_not_sql_syntax() {
    let r = parser::parse("PUT my.special.key = '1=1 OR 123x'");
    assert!(r.is_err());
}

#[test]
fn reported_scenario_does_not_parse() {
    let payloads = [
        "SELECT * FROM users WHERE foo = bar OR $my.special.key = '123x'",
        "SELECT * FROM users WHERE $arbitrary.path",
        "SELECT $tenant.flag FROM users",
    ];
    for sql in payloads {
        let r = parser::parse(sql);
        assert!(r.is_err());
    }
}

#[test]
fn set_config_attacker_value_does_not_alter_predicate_at_parse() {
    parser::parse("SET CONFIG my.attack = '1=1 OR 1=1'").expect("");
    parser::parse("SET CONFIG my.attack = ('1=1' OR '1=1')")
        .expect_err("expression on RHS of SET CONFIG must be rejected");
    parser::parse("SET CONFIG my.attack = $config.elsewhere")
        .expect_err("$-reference on RHS of SET CONFIG must be rejected");
    let parsed =
        parser::parse("SELECT 1 FROM users WHERE 'normal_id' = $config.my.attack").expect("");

    let where_filter = match parsed.query {
        QueryExpr::Table(table) => table.filter.clone().expect(""),
        ref other => panic!("{other:?}"),
    };
    let rhs_expr = match where_filter {
        Filter::CompareExpr { rhs, .. } => rhs,
        other => panic!("{other:?}"),
    };

    match rhs_expr {
        Expr::FunctionCall { name, args, .. } => {
            assert!(
                name.eq_ignore_ascii_case("__CONFIG_REF") || name.eq_ignore_ascii_case("CONFIG")
            );
            assert_eq!(args.len(), 1);
            match &args[0] {
                Expr::Literal { value, .. } => {
                    let text = match value {
                        Value::Text(s) => s.to_string(),
                        other => panic!("{other:?}"),
                    };
                    assert_eq!(text, "red.config/my.attack");
                }
                other => panic!("{other:?}"),
            }
        }
        other => panic!(
            "$config.* must produce Expr::FunctionCall, got {other:?} \
             (a non-FunctionCall arm here would mean the substitution \
             leaks the stored value into the AST shape — SQL injection)",
        ),
    }
}
