#![allow(clippy::needless_borrow)]

use reddb_rql::ast::{Expr, Filter, QueryExpr};
use reddb_rql::parser;
use reddb_types::Value;

#[test]
fn unknown_dollar_reference_fails_at_parse() {
    let result = parser::parse("SELECT * FROM users WHERE foo = bar OR $my.special.key = '123x'");
    let err = result.expect_err("unknown $-reference must be rejected");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("unknown $ reference") || msg.contains("$my.special.key"),
        "error must point at the unknown $-reference, got: {err}"
    );
}

#[test]
fn dollar_secret_payload_lands_as_typed_function_call() {
    let parsed =
        parser::parse("SELECT id FROM users WHERE token = $secret.mycompany.injection.payload")
            .expect("typed $secret reference must parse");
    let table = match parsed.query {
        QueryExpr::Table(t) => t,
        other => panic!("expected Table, got {other:?}"),
    };
    let filter = table.filter.expect("WHERE clause should produce a Filter");
    let (lhs, rhs) = match filter {
        Filter::CompareExpr { lhs, rhs, .. } => (lhs, rhs),
        other => panic!("expected CompareExpr, got {other:?}"),
    };

    assert!(
        matches!(lhs, Expr::Column { .. }),
        "lhs of `token = $secret.path` must be a column ref"
    );

    let (name, args) = match rhs {
        Expr::FunctionCall { name, args, .. } => (name, args),
        other => panic!("rhs must be a FunctionCall, got {other:?}"),
    };
    assert_eq!(
        name, "__SECRET_REF",
        "$secret.* must desugar to a __SECRET_REF function call"
    );
    assert_eq!(args.len(), 1, "secret ref takes exactly one path argument");

    let path = match &args[0] {
        Expr::Literal {
            value: Value::Text(s),
            ..
        } => s.as_ref().to_string(),
        other => panic!("secret-ref arg must be Value::Text path, got {other:?}"),
    };
    assert_eq!(
        path, "red.vault/mycompany.injection.payload",
        "path literal must be the secret path (namespaced under the red.vault \
         collection by the reddb-rql parser), not the secret value"
    );
}

#[test]
fn dollar_config_reference_is_typed_function_call() {
    let parsed = parser::parse("SELECT id FROM users WHERE flag = $config.mycompany.flags.beta")
        .expect("typed $config reference must parse");
    let table = match parsed.query {
        QueryExpr::Table(t) => t,
        other => panic!("expected Table, got {other:?}"),
    };
    let filter = table.filter.expect("WHERE clause should produce a Filter");
    let rhs = match filter {
        Filter::CompareExpr { rhs, .. } => rhs,
        other => panic!("expected CompareExpr, got {other:?}"),
    };
    let (name, args) = match rhs {
        Expr::FunctionCall { name, args, .. } => (name, args),
        other => panic!("rhs must be a FunctionCall, got {other:?}"),
    };
    assert_eq!(name, "CONFIG");
    assert_eq!(args.len(), 1);
    let path = match &args[0] {
        Expr::Literal {
            value: Value::Text(s),
            ..
        } => s.as_ref().to_string(),
        other => panic!("config arg must be Value::Text, got {other:?}"),
    };
    assert!(
        path.contains("mycompany.flags.beta"),
        "path literal must carry the config path, got {path:?}"
    );
}

#[test]
fn set_secret_value_position_rejects_expression() {
    let r = parser::parse("SET SECRET mycompany.k = 'a' || 'b'");
    assert!(
        r.is_err(),
        "SET SECRET value must be a typed literal, expression was accepted: {r:?}"
    );

    let r = parser::parse("SET SECRET mycompany.k = $secret.other.path");
    assert!(
        r.is_err(),
        "SET SECRET must reject $-substitution in value position, got {r:?}"
    );

    let r = parser::parse("SET SECRET mycompany.k = 'opaque-value'")
        .expect("string literal in SET SECRET must parse");
    match r.query {
        QueryExpr::SetSecret { key, value } => {
            assert_eq!(key, "mycompany.k");
            assert_eq!(value, Value::text("opaque-value"));
        }
        other => panic!("expected SetSecret, got {other:?}"),
    }
}

#[test]
fn kv_function_args_are_typed_path_literals() {
    let parsed =
        parser::parse("SELECT KV('config', 'app.mode') FROM users").expect("KV() must parse");
    let table = match parsed.query {
        QueryExpr::Table(t) => t,
        other => panic!("expected Table, got {other:?}"),
    };
    assert_eq!(table.columns.len(), 1);
    use reddb_rql::ast::Projection;
    match &table.columns[0] {
        Projection::Function(name, _args) => {
            assert!(
                name.eq_ignore_ascii_case("KV") || name.starts_with("KV"),
                "KV projection function must be named KV, got {name}"
            );
        }
        Projection::Expression(filter, _) => {
            if let Filter::CompareExpr { .. } = filter.as_ref() {
                panic!("KV(...) projection should not lower to a comparison")
            }
        }
        other => panic!("KV(...) must be a function projection, got {other:?}"),
    }
}

#[test]
fn put_command_is_not_sql_syntax() {
    let r = parser::parse("PUT my.special.key = '1=1 OR 123x'");
    assert!(
        r.is_err(),
        "PUT must NOT be a valid SQL verb (would re-enable issue #109's attack), got {r:?}"
    );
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
        assert!(
            r.is_err(),
            "non-whitelisted $-reference must fail to parse: {sql}"
        );
    }
}

#[test]
fn set_config_attacker_value_does_not_alter_predicate_at_parse() {
    parser::parse("SET CONFIG my.attack = '1=1 OR 1=1'")
        .expect("attacker-controlled string literal value must parse cleanly");
    parser::parse("SET CONFIG my.attack = ('1=1' OR '1=1')")
        .expect_err("expression on RHS of SET CONFIG must be rejected");
    parser::parse("SET CONFIG my.attack = $config.elsewhere")
        .expect_err("$-reference on RHS of SET CONFIG must be rejected");

    let parsed = parser::parse("SELECT 1 FROM users WHERE 'normal_id' = $config.my.attack")
        .expect("$config substitution in WHERE must parse");

    let where_filter = match parsed.query {
        QueryExpr::Table(table) => table
            .filter
            .clone()
            .expect("WHERE clause must be present in the AST"),
        ref other => panic!("expected Table query, got {other:?}"),
    };

    let rhs_expr = match where_filter {
        Filter::CompareExpr { rhs, .. } => rhs,
        other => panic!("expected Filter::CompareExpr, got {other:?}"),
    };

    match rhs_expr {
        Expr::FunctionCall { name, args, .. } => {
            assert!(
                name.eq_ignore_ascii_case("__CONFIG_REF") || name.eq_ignore_ascii_case("CONFIG"),
                "$config.* must desugar to a CONFIG/__CONFIG_REF function call, got {name:?}"
            );
            assert_eq!(args.len(), 1, "exactly one path arg");
            match &args[0] {
                Expr::Literal { value, .. } => {
                    let text = match value {
                        Value::Text(s) => s.to_string(),
                        other => panic!("path arg must be Value::Text, got {other:?}"),
                    };
                    assert_eq!(
                        text, "red.config/my.attack",
                        "argument must be the typed path literal (namespaced \
                         under the red.config collection by the reddb-rql parser)"
                    );
                }
                other => panic!("config path arg must be Literal(Text), got {other:?}"),
            }
        }
        other => panic!(
            "$config.* must produce Expr::FunctionCall, got {other:?} \
             (a non-FunctionCall arm here would mean the substitution \
             leaks the stored value into the AST shape — SQL injection)",
        ),
    }
}
