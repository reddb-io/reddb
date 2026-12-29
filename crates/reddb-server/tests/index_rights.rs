//! CREATE INDEX reads every row. Its answer must not tell a user about values
//! that a SELECT of the same user would not show.
use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::sync::Arc;

const DENIED: &str = "permission denied: a policy denies you";

/// The answer of the statement, or its error.
fn run(runtime: &RedDBRuntime, sql: &str) -> Result<String, String> {
    match runtime.execute_query(sql) {
        Ok(result) => Ok(format!("{:?}", result.result.records)),
        Err(error) => Err(error.to_string()),
    }
}

fn ok(runtime: &RedDBRuntime, sql: &str) -> String {
    run(runtime, sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// Run as a user who may do everything except read `pay.salary` and
/// `docs.deep.pin`.
fn clerk(runtime: &RedDBRuntime, sql: &str) -> Result<String, String> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }
    let _reset = Reset;
    set_current_auth_identity("clerk".to_string(), Role::Write);
    run(runtime, sql)
}

fn with_clerk(statements: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in statements {
        ok(&runtime, sql);
    }
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store
        .create_user("clerk", "p", Role::Write)
        .expect("create user");
    let policy = r#"{"id":"clerk","version":1,"statements":[
        {"effect":"allow","actions":["*"],
         "resources":["database:*","table:*","collection:*"]},
        {"effect":"deny","actions":["select"],
         "resources":["column:pay.salary","column:docs.deep.pin"]}]}"#;
    store
        .put_policy(Policy::from_json_str(policy).expect("policy"))
        .expect("store policy");
    store
        .attach_policy(PrincipalRef::User(UserId::platform("clerk")), "clerk")
        .expect("attach policy");
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(store);
    runtime
}

#[test]
fn an_index_on_a_denied_column_is_refused_like_a_select() {
    let runtime = with_clerk(&[
        "CREATE TABLE pay (id INT PRIMARY KEY, note TEXT, salary INT)",
        "INSERT INTO pay (id, note, salary) VALUES (1, 'a', 9000), (2, 'b', 9000)",
        "CREATE DOCUMENT docs",
        r#"INSERT INTO docs DOCUMENT VALUES ({"n":1,"deep":{"pin":9000,"org":"a"}})"#,
        r#"INSERT INTO docs DOCUMENT VALUES ({"n":2,"deep":{"pin":9000,"org":"b"}})"#,
    ]);
    for (table, column) in [
        ("pay", "salary"),
        ("pay", "Salary"),
        ("docs", "deep.pin"),
        ("docs", "deep.Pin"),
        ("docs", "body.deep.pin"),
        ("docs", "deep"),
    ] {
        let select = clerk(&runtime, &format!("SELECT {column} FROM {table}")).expect_err(column);
        assert!(select.contains(DENIED), "{column}: {select}");
        for form in [
            "CREATE INDEX i ON {t} ({c})",
            "CREATE INDEX i ON {t} ({c}) USING HASH",
            "CREATE INDEX CONCURRENTLY i ON {t} ({c})",
            "CREATE UNIQUE INDEX i ON {t} ({c})",
            "CREATE UNIQUE INDEX i ON {t} ({c}) USING HASH",
        ] {
            let sql = form.replace("{t}", table).replace("{c}", column);
            assert_eq!(clerk(&runtime, &sql).expect_err(&sql), select, "{sql}");
        }
    }
    let error = clerk(&runtime, "CREATE UNIQUE INDEX i ON pay (note, salary)")
        .expect_err("one of two columns");
    assert!(error.contains(DENIED), "{error}");
    // The other columns stay free, and nothing was built by a refused one.
    clerk(&runtime, "CREATE UNIQUE INDEX i ON pay (note)").expect("allowed column");
    clerk(&runtime, "CREATE UNIQUE INDEX j ON docs (deep.org)").expect("allowed field");
    // The administrator still learns which rows are in the way.
    let error = run(&runtime, "CREATE UNIQUE INDEX twice ON pay (salary)").expect_err("duplicate");
    assert!(error.contains("share the same (salary) key"), "{error}");
    assert!(!error.contains(": rows share"), "{error}");
}

#[test]
fn a_masked_column_gets_no_unique_index_and_no_count() {
    let runtime = with_clerk(&[
        "CREATE TABLE card (id INT, pin TEXT MASKED WITH DEFAULT)",
        "INSERT INTO card (id, pin) VALUES (1, '4711'), (2, NULL), (3, '4711')",
        "CREATE TABLE cards (id INT, pin TEXT MASKED WITH DEFAULT)",
        "INSERT INTO cards (id, pin) VALUES (1, '4711'), (2, '4712')",
    ]);
    for table in ["card", "cards"] {
        for column in ["pin", "id, pin"] {
            let sql = format!("CREATE UNIQUE INDEX u ON {table} ({column})");
            let error = clerk(&runtime, &sql).expect_err(&sql);
            assert_eq!(
                error.replace(table, "T"),
                clerk(&runtime, "CREATE UNIQUE INDEX u ON card (pin)")
                    .expect_err("masked")
                    .replace("card", "T"),
                "{sql}"
            );
            assert!(error.contains("masked for you"), "{error}");
        }
    }
    let answer = clerk(&runtime, "CREATE INDEX i ON card (pin)").expect("ordinary index");
    assert!(!answer.contains("entities indexed"), "{answer}");
    let answer = clerk(&runtime, "CREATE UNIQUE INDEX j ON card (id)").expect("open column");
    assert!(answer.contains("3 entities indexed"), "{answer}");
}

#[test]
fn hidden_rows_are_not_counted_and_not_named() {
    let setup = |hidden: &str| {
        with_clerk(&[
            "CREATE TABLE letters (id INT PRIMARY KEY, owner TEXT, n INT)",
            "INSERT INTO letters (id, owner, n) VALUES (1, 'clerk', 1)",
            hidden,
            "CREATE POLICY own ON letters USING (owner = 'clerk')",
            "ALTER TABLE letters ENABLE ROW LEVEL SECURITY",
        ])
    };
    let few = setup("INSERT INTO letters (id, owner, n) VALUES (2, 'boss', 2)");
    let many = setup("INSERT INTO letters (id, owner, n) VALUES (2, 'boss', 2), (3, 'boss', 1)");
    for sql in [
        "CREATE INDEX i ON letters (n)",
        "CREATE INDEX j ON letters (n) USING HASH",
        "CREATE INDEX CONCURRENTLY later ON letters (n)",
        "CREATE UNIQUE INDEX l ON letters (id)",
    ] {
        let answer = clerk(&few, sql).expect(sql);
        assert!(!answer.contains("entities"), "{sql}: {answer}");
        assert_eq!(answer, clerk(&many, sql).expect(sql), "{sql}");
    }
    let error = clerk(&many, "CREATE UNIQUE INDEX u ON letters (n)").expect_err("duplicate");
    assert!(error.contains(": rows share the same (n) key"), "{error}");
}
