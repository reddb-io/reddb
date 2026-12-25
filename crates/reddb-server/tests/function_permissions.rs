//! SQL functions that take the name of a table as text must give no more than a
//! statement on that table gives, and change no more.
use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_tenant,
};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::sync::Arc;

const WINDOW: &str = "TS_ADAPTIVE_WINDOW('pay', 'ts', '', 0, 'amount', 0, 1500)";
const SECRET: &str = "777001";

/// `clerk` reads every table, `outsider` does not read `pay`, `viewer` has the
/// read role, and `owner` may also alter and drop everything and change the
/// settings under `runtime`.
fn runtime(policies: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    // The server removes a chunk by itself once its TTL is over.
    let now = std::time::UNIX_EPOCH.elapsed().expect("time").as_nanos();
    root(
        &runtime,
        &[
            "CREATE TABLE plain (id INT, ts BIGINT, who TEXT, amount INT)",
            "INSERT INTO plain (id, ts, who, amount) VALUES (1, 1000, 'zoe', 11)",
            "CREATE TABLE pay (ts BIGINT, who TEXT, org TEXT, amount INT, fee INT)",
            "INSERT INTO pay (ts, who, org, amount, fee) VALUES (1000, 'zoe', 'acme', 777001, 33)",
            "SELECT CA_REGISTER('total', 'pay', '1s', 'total', 'sum', 'amount')",
            "SELECT CA_REFRESH('total', 0, 2000000000)",
            "CREATE HYPERTABLE readings TIME_COLUMN ts CHUNK_INTERVAL '1h'",
            &format!("INSERT INTO readings (ts, v) VALUES ({now}, 1)"),
            "SELECT HYPERTABLE_SET_TTL('readings', '2h')",
            "SELECT MODEL_REGISTER('m', 'logreg', '{}')",
        ],
    );
    root(&runtime, policies);
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    let allow = |actions: &str, resources: &str| {
        format!(r#"{{"effect":"allow","actions":[{actions}],"resources":[{resources}]}}"#)
    };
    let writes = r#""select","insert","update","delete""#;
    let all = allow(writes, r#""database:*","table:*""#);
    for (user, role, statements) in [
        ("clerk", Role::Write, all.clone()),
        ("viewer", Role::Read, all.clone()),
        (
            "outsider",
            Role::Write,
            allow(writes, r#""database:*","table:plain""#),
        ),
        (
            "partial",
            Role::Write,
            format!(
                r#"{all},{{"effect":"deny","actions":["select"],"resources":["column:pay.amount"]}}"#
            ),
        ),
        (
            "owner",
            Role::Write,
            format!(
                "{all},{},{}",
                allow(r#""alter","drop""#, r#""collection:*""#),
                allow(r#""config:write""#, r#""config:runtime.*""#)
            ),
        ),
    ] {
        store.create_user(user, "p", role).expect("user");
        let policy = format!(r#"{{"id":"{user}","version":1,"statements":[{statements}]}}"#);
        store
            .put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("store policy");
        store
            .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
            .expect("attach policy");
    }
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(store);
    runtime
}

/// Without an identity, as an embedded caller.
fn root(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
}

/// The records of the result as text, or the error.
fn run(runtime: &RedDBRuntime, user: &str, sql: &str) -> Result<String, String> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }
    let role = if user == "viewer" {
        Role::Read
    } else {
        Role::Write
    };
    let _reset = Reset;
    set_current_auth_identity(user.to_string(), role);
    match runtime.execute_query(sql) {
        Ok(result) => Ok(format!("{:?}", result.result.records)),
        Err(error) => Err(error.to_string()),
    }
}

fn scalar(runtime: &RedDBRuntime, expression: &str) -> Value {
    let result = runtime
        .execute_query(&format!("SELECT {expression} AS v"))
        .expect(expression);
    result.result.records[0].get("v").cloned().expect("value")
}

#[test]
fn a_function_reads_only_tables_that_the_user_may_select() {
    let runtime = runtime(&[]);
    let window = format!("SELECT {WINDOW} AS v");
    let reads = [
        (window.as_str(), SECRET),
        ("SELECT CA_QUERY('total', 0, 'total') AS v", SECRET),
        ("SELECT CA_STATE('total') AS v", "bucket_count"),
        ("SELECT CA_REFRESH('total', 0, 2000000000) AS v", "1"),
        (
            "SELECT CA_REGISTER('mine', 'pay', '1s', 'total', 'sum', 'amount') AS v",
            "true",
        ),
    ];
    for (sql, _) in reads {
        let error = run(&runtime, "outsider", sql).expect_err(sql);
        assert!(error.contains("pay"), "{sql}: {error}");
    }
    assert_eq!(
        scalar(&runtime, "CA_STATE('mine')"),
        Value::Null,
        "a refused registration must not stay"
    );
    for (sql, expected) in reads {
        let seen = run(&runtime, "clerk", sql).expect(sql);
        assert!(seen.contains(expected), "{sql}: {seen}");
    }
    // The outsider keeps the functions on a table that they may read.
    let own = window.replace("pay", "plain");
    let seen = run(&runtime, "outsider", &own).expect("own table");
    assert!(
        seen.contains("\"total\":11") || seen.contains("total\\\":11"),
        "{seen}"
    );
}

#[test]
fn no_part_of_a_statement_shows_the_result_of_a_refused_function() {
    let runtime = runtime(&[]);
    for sql in [
        format!("SELECT id, {WINDOW} AS v FROM plain"),
        format!("SELECT MAX({WINDOW}) AS v FROM plain"),
        format!("SELECT (SELECT {WINDOW}) AS v"),
        format!("SELECT COALESCE({WINDOW}, 'none') AS v"),
        format!("SELECT UPPER({WINDOW}) AS v"),
        format!("SELECT a.id, {WINDOW} AS v FROM plain a JOIN plain b ON a.id = b.id"),
        format!("SELECT id FROM plain ORDER BY {WINDOW}"),
        format!("UPDATE plain SET who = {WINDOW} WHERE id = 1"),
        format!("INSERT INTO plain (id, who) SELECT 2, {WINDOW}"),
        "SELECT * FROM plain".to_string(),
    ] {
        let seen = run(&runtime, "outsider", &sql).unwrap_or_default();
        assert!(!seen.contains(SECRET), "{sql}: {seen}");
    }
    let filter = format!("SELECT id FROM plain WHERE {WINDOW} <> ''");
    let seen = run(&runtime, "outsider", &filter).unwrap_or_default();
    assert!(!seen.contains("id"), "{seen}");
    assert!(run(&runtime, "clerk", &filter)
        .expect("filter")
        .contains("id"));
}

/// A table this large is filtered on worker threads, which do not know the user.
#[test]
fn a_filter_on_a_large_table_checks_the_function_too() {
    let runtime = runtime(&["CREATE TABLE large (id INT, n INT)"]);
    for start in (0..5_000).step_by(1_000) {
        let rows: Vec<String> = (start..start + 1_000)
            .map(|id| format!("({id}, 1)"))
            .collect();
        root(
            &runtime,
            &[&format!(
                "INSERT INTO large (id, n) VALUES {}",
                rows.join(",")
            )],
        );
    }
    let sql = "SELECT id FROM large WHERE TS_ADAPTIVE_WINDOW('pay', 'ts', '', 0, 'amount', 0, 1500) <> '' AND id < 3";
    let seen = run(&runtime, "clerk", sql).expect("allowed");
    assert!(seen.contains("id"), "{seen}");
    // `outsider` may not read `large`; `partial` may, but not `pay.amount`.
    let seen = run(&runtime, "partial", sql).unwrap_or_default();
    assert!(!seen.contains("id"), "{seen}");
}

#[test]
fn a_function_refuses_a_table_with_tenancy_or_row_policies() {
    for protection in [
        &["ALTER TABLE pay ENABLE TENANCY ON (org)"][..],
        &[
            "CREATE POLICY own ON pay USING (who = 'max')",
            "ALTER TABLE pay ENABLE ROW LEVEL SECURITY",
        ],
    ] {
        let runtime = runtime(protection);
        for sql in [
            &format!("SELECT {WINDOW} AS v"),
            "SELECT CA_QUERY('total', 0, 'total') AS v",
            "SELECT CA_REFRESH('total', 0, 2000000000) AS v",
            "SELECT CA_REGISTER('mine', 'pay', '1s', 'total', 'sum', 'amount') AS v",
        ] {
            let error = run(&runtime, "clerk", sql).expect_err(sql);
            assert!(error.contains("row policies"), "{sql}: {error}");
        }
        assert_eq!(
            scalar(&runtime, "CA_QUERY('total', 0, 'total')"),
            Value::Float(777001.0),
            "embedded use has no user to check"
        );
    }
}

#[test]
fn a_function_reads_no_denied_or_masked_column() {
    let runtime = runtime(&[
        "CREATE TABLE cards (ts BIGINT, who TEXT, amount INT MASKED WITH DEFAULT, fee INT)",
        "INSERT INTO cards (ts, who, amount, fee) VALUES (1000, 'zoe', 777001, 33)",
    ]);
    for (user, table) in [("partial", "pay"), ("clerk", "cards")] {
        for sql in [
            format!("SELECT TS_ADAPTIVE_WINDOW('{table}', 'ts', '', 0, 'amount', 0, 1500) AS v"),
            format!(
                "SELECT TS_ADAPTIVE_WINDOW('{table}', 'ts', 'amount', 777001, 'fee', 0, 1500) AS v"
            ),
            format!("SELECT CA_REGISTER('mine', '{table}', '1s', 'total', 'sum', 'AMOUNT') AS v"),
        ] {
            let error = run(&runtime, user, &sql).expect_err(&sql);
            assert!(error.to_lowercase().contains("amount"), "{sql}: {error}");
        }
        let fee = format!("SELECT TS_ADAPTIVE_WINDOW('{table}', 'ts', '', 0, 'fee', 0, 1500) AS v");
        let seen = run(&runtime, user, &fee).expect(&fee);
        assert!(seen.contains("33"), "{fee}: {seen}");
    }
    let error = run(
        &runtime,
        "partial",
        "SELECT CA_QUERY('total', 0, 'total') AS v",
    )
    .expect_err("an aggregate over a denied column");
    assert!(error.contains("amount"), "{error}");
}

#[test]
fn a_cached_answer_returns_only_to_its_user_tenant_and_namespace() {
    let runtime = runtime(&[]);
    let as_tenant = |tenant: Option<&str>, user: &str, sql: &str| {
        match tenant {
            Some(tenant) => set_current_tenant(tenant.to_string()),
            None => clear_current_tenant(),
        }
        let seen = run(&runtime, user, sql);
        clear_current_tenant();
        seen.expect(sql)
    };
    // With and without a table, as each has its own evaluator.
    for (from, vector) in [("", "[1.0, 0.0]"), (" FROM plain", "[0.0, 1.0]")] {
        let put = |answer: &str| {
            format!(
                "SELECT SEMANTIC_CACHE_PUT('mine', 'question', '{answer}', {vector}) AS v{from}"
            )
        };
        let get = |namespace: &str| {
            format!("SELECT SEMANTIC_CACHE_GET('{namespace}', {vector}) AS v{from}")
        };
        as_tenant(None, "clerk", &put("ANSWER-CLERK"));
        if from.is_empty() {
            as_tenant(Some("acme"), "clerk", &put("ANSWER-ACME"));
        }
        for (tenant, user, namespace, expected) in [
            (None, "clerk", "mine", Some("ANSWER-CLERK")),
            (Some("acme"), "clerk", "mine", Some("ANSWER-ACME")),
            (None, "clerk", "other", None),
            (None, "owner", "mine", None),
            (Some("acme"), "owner", "mine", None),
            (Some("globex"), "clerk", "mine", None),
        ] {
            // In a tenant, this user's policy does not cover the table.
            if tenant.is_some() && !from.is_empty() {
                continue;
            }
            let seen = as_tenant(tenant, user, &get(namespace));
            let case = format!("{tenant:?} {user} {namespace}{from}: {seen}");
            match expected {
                Some(answer) => assert!(seen.contains(answer), "{case}"),
                None => assert!(!seen.contains("ANSWER"), "{case}"),
            }
        }
    }
    let filter =
        "SELECT id FROM plain WHERE SEMANTIC_CACHE_GET('mine', [1.0, 0.0]) = 'ANSWER-CLERK'";
    assert!(as_tenant(None, "clerk", filter).contains("id"));
    assert!(!as_tenant(None, "owner", filter).contains("id"));

    // A new user with the name of a deleted one starts without its answers.
    let store = runtime.auth_store().expect("auth store");
    store.delete_user("clerk").expect("delete");
    store.create_user("clerk", "p", Role::Write).expect("user");
    store
        .attach_policy(PrincipalRef::User(UserId::platform("clerk")), "clerk")
        .expect("attach policy");
    assert!(!as_tenant(None, "clerk", filter).contains("id"));
}

#[test]
fn a_function_changes_only_what_the_user_may_alter_or_drop() {
    let runtime = runtime(&[]);
    let changes = [
        "SELECT HYPERTABLE_SET_TTL('readings', '1s') AS v",
        "SELECT HYPERTABLE_SWEEP_EXPIRED('readings', 9000000000000000000) AS v",
        "SELECT HYPERTABLE_SWEEP_ALL_EXPIRED(9000000000000000000) AS v",
        "SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('readings', 9000000000000000000) AS v",
        "SELECT MODEL_REGISTER('m', 'logreg', '{}') AS v",
        "SELECT MODEL_DROP('m') AS v",
        "SELECT CA_REGISTER('total', 'plain', '1s', 'total', 'sum', 'amount') AS v",
        "SELECT CA_DROP('total') AS v",
        "SELECT TS_ADAPTIVE_RESET() AS v",
        "SELECT ts_adaptive_reset() AS v FROM plain",
    ];
    for user in ["viewer", "clerk"] {
        for sql in changes {
            let error = run(&runtime, user, sql).expect_err(sql);
            assert!(error.contains("permission denied"), "{sql}: {error}");
        }
    }
    assert_eq!(
        scalar(&runtime, "HYPERTABLE_GET_TTL('readings')"),
        Value::Integer(7_200_000_000_000)
    );
    let Value::Array(chunks) = scalar(&runtime, "HYPERTABLE_SHOW_CHUNKS('readings')") else {
        panic!("chunks");
    };
    assert_eq!(chunks.len(), 1);
    assert_eq!(
        scalar(&runtime, "CA_QUERY('total', 0, 'total')"),
        Value::Float(777001.0)
    );
    // An application may register its own aggregate at every start. Changing it
    // is a replacement.
    let register = |field: &str| {
        let sql =
            format!("SELECT CA_REGISTER('own', 'plain', '1s', 'total', 'sum', '{field}') AS v");
        run(&runtime, "clerk", &sql)
    };
    for _ in 0..2 {
        register("amount").expect("the same aggregate");
    }
    let error = register("id").expect_err("another aggregate");
    assert!(error.contains("permission denied"), "{error}");
    for sql in changes {
        run(&runtime, "owner", sql).expect(sql);
    }
    assert_eq!(scalar(&runtime, "CA_STATE('total')"), Value::Null);
}

/// The parts and names of a hypertable go to those who may read its rows.
#[test]
fn a_function_describes_only_what_the_user_may_select() {
    let runtime = runtime(&[]);
    let describes = [
        "SELECT HYPERTABLE_SHOW_CHUNKS('readings') AS v",
        "SELECT HYPERTABLE_GET_TTL('readings') AS v",
        "SELECT HYPERTABLE_CHUNKS_EXPIRING_WITHIN('readings', 0, 9000000000000000000) AS v",
        "SELECT HYPERTABLE_PRUNE_CHUNKS('readings', 0, 9000000000000000000) AS v",
        "SELECT hypertable_show_chunks('readings') AS v FROM plain",
    ];
    for sql in describes {
        let error = run(&runtime, "outsider", sql).expect_err(sql);
        assert!(error.contains("permission denied"), "{sql}: {error}");
        run(&runtime, "clerk", sql).expect(sql);
        run(&runtime, "viewer", sql).expect(sql);
        runtime.execute_query(sql).expect(sql);
    }
    let seen = run(&runtime, "clerk", describes[0]).expect("chunks");
    assert!(seen.contains("readings:"), "{seen}");

    // `total` reads `pay`, which the outsider may not.
    root(
        &runtime,
        &["SELECT CA_REGISTER('visible_sum', 'plain', '1s', 'total', 'sum', 'amount')"],
    );
    for (sql, hidden) in [
        ("SELECT LIST_HYPERTABLES() AS v", "\"readings\""),
        ("SELECT SHOW_HYPERTABLES() AS v", "\"readings\""),
        ("SELECT CA_LIST() AS v", "\"total\""),
        ("SELECT CA_LIST() AS v FROM plain", "\"total\""),
    ] {
        let seen = run(&runtime, "outsider", sql).expect(sql);
        assert!(!seen.contains(hidden), "{sql}: {seen}");
        assert_eq!(
            seen.contains("visible_sum"),
            sql.contains("CA_LIST"),
            "{sql}: {seen}"
        );
        let seen = run(&runtime, "clerk", sql).expect(sql);
        assert!(seen.contains(hidden), "{sql}: {seen}");
    }
}
