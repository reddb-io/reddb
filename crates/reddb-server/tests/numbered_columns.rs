//! `c1` names a column called `c1`, not the second value of a row: in
//! statements, column rights, masks and row policies.
use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::sync::Arc;

/// `clerk` reads and writes every table, but not `denied_one.salary` and
/// `denied_many.salary`.
fn runtime(setup: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    root(&runtime, setup);
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store.create_user("clerk", "p", Role::Write).expect("user");
    let policy = r#"{"id":"clerk","version":1,"statements":[
        {"effect":"allow","actions":["select","insert","update","delete","graph:*"],
         "resources":["*"]},
        {"effect":"deny","actions":["select"],
         "resources":["column:denied_one.salary","column:denied_many.salary"]}]}"#;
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

fn root(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
}

/// What the clerk gets: the records and the number of changed rows, or the error.
fn clerk(runtime: &RedDBRuntime, sql: &str) -> Result<(String, u64), String> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }
    let _reset = Reset;
    set_current_auth_identity("clerk".to_string(), Role::Write);
    runtime
        .execute_query(sql)
        .map(|result| {
            let records = format!("{:?}", result.result.records);
            (records, result.affected_rows)
        })
        .map_err(|error| error.to_string())
}

/// The names that the statement shows to the clerk.
fn names(runtime: &RedDBRuntime, sql: &str) -> Vec<&'static str> {
    let (records, _) = clerk(runtime, sql).expect(sql);
    ["Acm", "Zed", "Glo"]
        .into_iter()
        .filter(|name| records.contains(name))
        .collect()
}

#[test]
fn a_position_does_not_reach_a_denied_or_masked_column() {
    let mut setup = Vec::new();
    for (table, kind) in [
        ("denied_one", "TEXT"),
        ("denied_many", "TEXT"),
        ("masked_one", "TEXT MASKED WITH DEFAULT"),
        ("masked_many", "TEXT MASKED WITH DEFAULT"),
    ] {
        setup.push(format!(
            "CREATE TABLE {table} (id INT, salary {kind}, note TEXT)"
        ));
        let rows = ["(1, 'S3CRET', 'a')", "(2, 'S3LOW', 'b')"];
        let inserts = if table.ends_with("_many") {
            vec![rows.join(", ")]
        } else {
            rows.map(str::to_string).to_vec()
        };
        for values in inserts {
            setup.push(format!(
                "INSERT INTO {table} (id, salary, note) VALUES {values}"
            ));
        }
    }
    let setup: Vec<_> = setup.iter().map(String::as_str).collect();
    let runtime = runtime(&setup);
    for table in ["denied_one", "denied_many", "masked_one", "masked_many"] {
        for sql in [
            format!("SELECT c1 FROM {table}"),
            format!("SELECT MIN(c1) AS m FROM {table}"),
            format!("SELECT MAX(c1) AS m FROM {table}"),
            format!("SELECT STRING_AGG(c1, ',') AS m FROM {table}"),
            format!("SELECT c1, COUNT(*) AS n FROM {table} GROUP BY c1"),
            format!("SELECT DISTINCT c1 FROM {table}"),
            format!("SELECT x.c1 FROM (SELECT id, c1 FROM {table}) x"),
        ] {
            if let Ok((records, _)) = clerk(&runtime, &sql) {
                assert!(!records.contains("S3"), "{sql}: {records}");
            }
        }
        // A right guess must look like a wrong one.
        for sql in [
            format!("SELECT id FROM {table} WHERE c1 = '{{}}'"),
            format!("SELECT COUNT(*) AS n FROM {table} WHERE c1 = '{{}}'"),
            format!("SELECT id FROM {table} WHERE c1 LIKE '{{}}%'"),
            format!("UPDATE {table} SET note = 'hit' WHERE c1 = '{{}}'"),
            format!("DELETE FROM {table} WHERE c1 = '{{}}'"),
        ] {
            let [right, wrong] =
                ["S3CRET", "S3NONE"].map(|guess| clerk(&runtime, &sql.replace("{}", guess)));
            assert_eq!(right, wrong, "{sql}");
        }
        let (records, _) = clerk(&runtime, &format!("SELECT id, note FROM {table}")).expect(table);
        assert!(!records.contains("hit"), "{table}: {records}");
    }
}

#[test]
fn a_row_policy_on_a_numbered_column_tests_that_column() {
    let one = [
        "INSERT INTO t (name, note, c1) VALUES ('Acm', 'old', 'acme')",
        "INSERT INTO t (name, note) VALUES ('Zed', 'old')",
        "INSERT INTO t (name, note, c1) VALUES ('Glo', 'old', 'globex')",
    ];
    let many = ["INSERT INTO t (name, note, c1) VALUES
        ('Acm', 'old', 'acme'), ('Zed', 'old', NULL), ('Glo', 'old', 'globex')"];
    let graph = [
        "INSERT INTO t NODE (label, name, note, c1) VALUES ('n', 'Acm', 'old', 'acme')",
        "INSERT INTO t NODE (label, name, note) VALUES ('n', 'Zed', 'old')",
        "INSERT INTO t NODE (label, name, note, c1) VALUES ('n', 'Glo', 'old', 'globex')",
    ];
    let table = "CREATE TABLE t (name TEXT, note TEXT, c1 TEXT)";
    for (create, rows, update) in [
        (table, &one[..], "t"),
        (table, &many[..], "t"),
        ("CREATE GRAPH t", &graph[..], "t NODES"),
    ] {
        for (using, visible) in [
            ("c1 = 'acme'", &["Acm"][..]),
            ("c1 = 'old'", &[][..]),
            ("c1 IS NULL", &["Zed"][..]),
            ("c1 IS NOT NULL", &["Acm", "Glo"][..]),
            // `Zed` has no value to compare.
            ("NOT (c1 = 'globex')", &["Acm"][..]),
        ] {
            let policy = format!("CREATE POLICY p ON t USING ({using})");
            let mut setup = vec![create];
            setup.extend(rows);
            setup.extend([policy.as_str(), "ALTER TABLE t ENABLE ROW LEVEL SECURITY"]);
            let runtime = runtime(&setup);
            let what = format!("{create} with {} INSERT, {using}", rows.len());
            for sql in [
                "SELECT name FROM t",
                "SELECT name FROM t WHERE note = 'old'",
                "SELECT name FROM (SELECT * FROM t) q",
            ] {
                assert_eq!(names(&runtime, sql), visible, "{sql}: {what}");
            }
            clerk(&runtime, &format!("UPDATE {update} SET note = 'new'")).expect(&what);
            clerk(
                &runtime,
                "DELETE FROM t WHERE note = 'new' AND name <> 'Acm'",
            )
            .expect(&what);
            root(&runtime, &["ALTER TABLE t DISABLE ROW LEVEL SECURITY"]);
            let left: Vec<_> = ["Acm", "Zed", "Glo"]
                .into_iter()
                .filter(|name| *name == "Acm" || !visible.contains(name))
                .collect();
            assert_eq!(
                names(&runtime, "SELECT name FROM t"),
                left,
                "DELETE: {what}"
            );
            let changed = names(&runtime, "SELECT name FROM t WHERE note = 'new'");
            let expected: Vec<_> = visible.iter().filter(|name| **name == "Acm").collect();
            assert!(changed.iter().eq(expected), "UPDATE: {what}: {changed:?}");
        }
    }
}
