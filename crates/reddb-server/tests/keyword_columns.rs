//! A declared column whose name is a keyword gets the values that a statement
//! writes to it without quotes, and its rules see them.
use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_tenant,
};
use reddb_server::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::sync::Arc;

fn runtime(statements: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in statements {
        run(&runtime, sql);
    }
    runtime
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn refused(runtime: &RedDBRuntime, sql: &str) -> String {
    match runtime.execute_query(sql) {
        Ok(_) => panic!("{sql} must be refused"),
        Err(error) => error.to_string(),
    }
}

/// The text of `field` in every record that the statement gives.
fn texts(runtime: &RedDBRuntime, sql: &str, field: &str) -> Vec<Option<String>> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    result
        .result
        .records
        .iter()
        .map(|record| match record.get(field) {
            None | Some(Value::Null) => None,
            Some(Value::Text(text)) => Some(text.to_string()),
            Some(value) => Some(value.to_string()),
        })
        .collect()
}

fn level(runtime: &RedDBRuntime, id: i64) -> (Option<String>, Option<String>) {
    let declared = texts(
        runtime,
        &format!(r#"SELECT "level" FROM t WHERE id = {id}"#),
        "level",
    );
    let beside = texts(
        runtime,
        &format!(r#"SELECT "LEVEL" FROM t WHERE id = {id}"#),
        "LEVEL",
    );
    assert_eq!((declared.len(), beside.len()), (1, 1), "row {id}");
    (declared[0].clone(), beside[0].clone())
}

fn stored(text: &str) -> (Option<String>, Option<String>) {
    (Some(text.to_owned()), None)
}

#[test]
fn every_insert_writes_to_the_declared_column() {
    let rt = runtime(&[r#"CREATE TABLE t (id INT PRIMARY KEY, "level" TEXT, note TEXT)"#]);
    for (id, sql) in [
        (1, "INSERT INTO t (id, level, note) VALUES (1, 'a', 'n')"),
        (2, "INSERT INTO t (id, note, level) VALUES (2, 'n', 'a')"),
        (3, "INSERT INTO t (id, level) VALUES (3, 'a')"),
        (4, "INSERT INTO t (id, LEVEL) VALUES (4, 'a')"),
        (5, "INSERT INTO t (id, level) VALUES (5, 'a') RETURNING id"),
        (6, "INSERT INTO t (id, level) SELECT 6, 'a'"),
        (
            7,
            "INSERT INTO t (id, level) VALUES (7, 'a') ON CONFLICT (id) DO NOTHING",
        ),
        (8, r#"INSERT INTO t (id, "level") VALUES (8, 'a')"#),
    ] {
        run(&rt, sql);
        assert_eq!(level(&rt, id), stored("a"), "{sql}");
    }
    run(
        &rt,
        r#"INSERT INTO t (id, level) VALUES (7, 'b')
           ON CONFLICT (id) DO UPDATE SET "level" = EXCLUDED.level"#,
    );
    assert_eq!(level(&rt, 7), stored("b"));
}

#[test]
fn parameters_and_prepared_statements_write_to_the_declared_column() {
    let rt = runtime(&[r#"CREATE TABLE t (id INT PRIMARY KEY, "level" TEXT, note TEXT)"#]);
    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&rt, &registry);
    for (id, sql) in [
        (1, "INSERT INTO t (id, level, note) VALUES ($1, $2, 'n')"),
        (2, "INSERT INTO t (id, level) VALUES ($1, $2)"),
    ] {
        let values = |id: i64| vec![ParamValue::Int64(id), ParamValue::Text("a".into())];
        executor
            .execute(QueryRequest::sql(sql, values(id)))
            .expect(sql);
        assert_eq!(level(&rt, id), stored("a"), "{sql}");
        let prepared = registry.prepare(&rt, sql).expect(sql);
        for id in [id + 10, id + 20] {
            executor
                .execute(QueryRequest::prepared(prepared.id, values(id)))
                .expect(sql);
            assert_eq!(level(&rt, id), stored("a"), "prepared {sql}");
        }
    }
}

#[test]
fn the_rules_of_the_column_see_the_value() {
    for (rule, first, second) in [
        ("UNIQUE", "same", Some("same")),
        ("CHECK (\"level\" <> 'bad')", "good", Some("bad")),
        ("NOT NULL", "a", None),
        ("DEFAULT 'std'", "a", None),
    ] {
        let rt = runtime(&[&format!(r#"CREATE TABLE t (id INT, "level" TEXT {rule})"#)]);
        run(
            &rt,
            &format!("INSERT INTO t (id, level) VALUES (1, '{first}') RETURNING id"),
        );
        assert_eq!(level(&rt, 1), stored(first), "{rule}");
        if let Some(second) = second {
            refused(
                &rt,
                &format!("INSERT INTO t (id, level) VALUES (2, '{second}') RETURNING id"),
            );
        }
    }

    let rt = runtime(&[
        r#"CREATE TABLE t (id INT, "level" TEXT)"#,
        r#"CREATE UNIQUE INDEX one ON t ("level") USING HASH"#,
        "INSERT INTO t (id, level) VALUES (1, 'same') RETURNING id",
    ]);
    refused(
        &rt,
        "INSERT INTO t (id, level) VALUES (2, 'same') RETURNING id",
    );
    run(
        &rt,
        "INSERT INTO t (id, level) VALUES (3, 'same') ON CONFLICT (level) DO NOTHING",
    );
    assert_eq!(texts(&rt, "SELECT id FROM t", "id").len(), 1);

    for strict in ["", " STRICT"] {
        let rt = runtime(&[&format!(r#"CREATE TABLE t (id INT, "level" INT){strict}"#)]);
        refused(
            &rt,
            "INSERT INTO t (id, level) VALUES (1, 'text') RETURNING id",
        );
        run(&rt, "INSERT INTO t (id, level) VALUES (1, 5) RETURNING id");
        assert_eq!(level(&rt, 1), stored("5"));
    }
}

#[test]
fn returning_and_merge_use_the_declared_column() {
    let rt = runtime(&[
        r#"CREATE TABLE t (id INT PRIMARY KEY, "level" TEXT)"#,
        r#"CREATE TABLE src (id INT, "level" TEXT)"#,
        r#"INSERT INTO src (id, "level") VALUES (2, 'm')"#,
    ]);
    for sql in [
        "INSERT INTO t (id, level) VALUES (1, 'a') RETURNING level",
        "UPDATE t SET id = 3 WHERE id = 1 RETURNING level",
        "DELETE FROM t WHERE id = 3 RETURNING level",
    ] {
        assert_eq!(texts(&rt, sql, "level"), [Some("a".to_owned())], "{sql}");
    }
    run(
        &rt,
        r#"MERGE INTO t USING src ON t.id = src.id
           WHEN MATCHED THEN UPDATE SET "level" = src.level
           WHEN NOT MATCHED THEN INSERT (id, level) VALUES (src.id, src.level)"#,
    );
    assert_eq!(level(&rt, 2), stored("m"));
}

/// Only what the parser changed is put right. Everything else keeps its name.
#[test]
fn other_names_stay_as_they_are() {
    let rt = runtime(&[
        r#"CREATE TABLE t (id INT, "level" TEXT)"#,
        // What the versions before stored.
        r#"INSERT INTO t (id, "LEVEL") VALUES (1, 'old')"#,
        "INSERT INTO t (id, level) VALUES (2, 'new') RETURNING id",
        r#"INSERT INTO t (id, level, "LEVEL") VALUES (3, 'a', 'b')"#,
    ]);
    assert_eq!(level(&rt, 1), (None, Some("old".to_owned())));
    assert_eq!(level(&rt, 2), stored("new"));
    assert_eq!(
        texts(
            &rt,
            r#"INSERT INTO t (id, "LEVEL") VALUES (4, 'q') RETURNING level"#,
            "LEVEL"
        ),
        [Some("q".to_owned())]
    );
    assert_eq!(level(&rt, 4), (None, Some("q".to_owned())));

    let rt = runtime(&[
        "CREATE TABLE plain (id INT, Color TEXT)",
        "INSERT INTO plain (id, level) VALUES (1, 'a')",
        "INSERT INTO plain (id, color) VALUES (2, 'b')",
    ]);
    assert_eq!(
        texts(&rt, r#"SELECT "LEVEL" FROM plain WHERE id = 1"#, "LEVEL"),
        [Some("a".to_owned())]
    );
    assert_eq!(
        texts(&rt, "SELECT color FROM plain WHERE id = 2", "color"),
        [Some("b".to_owned())]
    );
    assert_eq!(
        texts(&rt, "SELECT Color FROM plain WHERE id = 2", "Color"),
        [None]
    );
}

#[test]
fn a_denied_or_masked_column_stays_so_in_every_spelling() {
    let rt = runtime(&[
        r#"CREATE TABLE t (id INT PRIMARY KEY, "level" TEXT, note TEXT)"#,
        r#"CREATE TABLE m (id INT, "level" TEXT MASKED WITH EMAIL)"#,
        r#"CREATE TABLE src (id INT, "level" TEXT)"#,
        r#"INSERT INTO src (id, "level") VALUES (9, 'm')"#,
    ]);
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store
        .create_user("clerk", "p", Role::Write)
        .expect("create user");
    store
        .put_policy(
            Policy::from_json_str(
                r#"{"id":"clerk","version":1,"statements":[
                    {"effect":"allow","actions":["select","insert","update","delete"],
                     "resources":["database:*","table:*","collection:*"]},
                    {"effect":"deny","actions":["insert"],"resources":["column:t.level"]}]}"#,
            )
            .expect("policy"),
        )
        .expect("store policy");
    store
        .attach_policy(PrincipalRef::User(UserId::platform("clerk")), "clerk")
        .expect("attach policy");
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    rt.set_auth_store(store);

    set_current_auth_identity("clerk".to_string(), Role::Write);
    let errors: Vec<String> = [
        "INSERT INTO t (id, level) VALUES (1, 'a')",
        "INSERT INTO t (id, level, note) VALUES (1, 'a', 'n')",
        "INSERT INTO t (id, LEVEL) VALUES (1, 'a') RETURNING id",
        r#"INSERT INTO t (id, level) SELECT id, "level" FROM src"#,
        r#"INSERT INTO t (id, "level") VALUES (1, 'a')"#,
        r#"MERGE INTO t USING src ON t.id = src.id
           WHEN MATCHED THEN UPDATE SET note = 'n'
           WHEN NOT MATCHED THEN INSERT (id, level) VALUES (src.id, src.level)"#,
    ]
    .iter()
    .map(|sql| refused(&rt, sql))
    .collect();
    run(&rt, "INSERT INTO t (id, note) VALUES (2, 'n')");
    run(
        &rt,
        "INSERT INTO m (id, level) VALUES (1, 'ada@example.com') RETURNING id",
    );
    let masked = texts(&rt, "SELECT level FROM m", "level");
    let beside = texts(&rt, r#"SELECT "LEVEL" FROM m"#, "LEVEL");
    clear_current_auth_identity();

    for error in errors {
        assert!(error.contains("denie"), "{error}");
    }
    assert_eq!(texts(&rt, "SELECT id FROM t", "id"), [Some("2".to_owned())]);
    assert_eq!(beside, [None]);
    assert!(
        masked[0].is_some() && masked[0].as_deref() != Some("ada@example.com"),
        "{masked:?}"
    );
}

/// A row without a tenant gets the tenant of its session in the declared
/// column, where the policy of the table looks for it.
#[test]
fn a_tenant_column_has_its_declared_name() {
    let dir = tempfile::tempdir().expect("folder");
    let options = || RedDBOptions::persistent(dir.path().join("tenants.rdb"));
    let tables = ["made", "changed", "old"];
    let rt = RedDBRuntime::with_options(options()).expect("runtime");
    for sql in [
        r#"CREATE TABLE made (id INT, "key" TEXT) TENANT BY (key)"#,
        r#"CREATE TABLE changed (id INT, "key" TEXT)"#,
        "ALTER TABLE changed ENABLE TENANCY ON (key)",
        r#"CREATE TABLE old (id INT, "key" TEXT) TENANT BY (key)"#,
    ] {
        run(&rt, sql);
    }
    let saved = |rt: &RedDBRuntime, table: &str| {
        let key = format!("tenant_tables.{table}.column");
        rt.db().store().get_config(&key)
    };
    for table in tables {
        assert_eq!(saved(&rt, table), Some(Value::text("key")), "{table}");
    }
    // What the versions before saved.
    rt.db()
        .store()
        .set_config_tree("tenant_tables.old.column", &reddb_server::json!("KEY"));
    rt.flush().expect("flush");
    drop(rt);

    let rt = RedDBRuntime::with_options(options()).expect("open again");
    for table in tables {
        assert_eq!(rt.tenant_column(table).as_deref(), Some("key"), "{table}");
        set_current_auth_identity("clerk".into(), Role::Write);
        for (id, tenant) in [(1, "acme"), (2, "globex")] {
            set_current_tenant(tenant.into());
            run(&rt, &format!("INSERT INTO {table} (id) VALUES ({id})"));
        }
        for (id, tenant) in [("1", "acme"), ("2", "globex")] {
            set_current_tenant(tenant.into());
            for (column, value) in [("id", id), ("key", tenant)] {
                let sql = format!(r#"SELECT "{column}" FROM {table}"#);
                assert_eq!(texts(&rt, &sql, column), [Some(value.to_owned())], "{sql}");
            }
        }
        clear_current_tenant();
        clear_current_auth_identity();
    }
}
