//! Row policies and tenancy on key-value collections. A key that the caller
//! may not see reads as absent, and nothing they write replaces or duplicates it.
use reddb_server::application::EntityUseCases;
use reddb_server::auth::Role;
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_tenant, set_current_auth_identity,
    set_current_tenant,
};
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use reddb_server::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;

/// The caller may write any key, and see only `open` and the `new` ones.
const MAY_WRITE_ANY_KEY: &[&str] = &[
    "CREATE POLICY read_keys ON cache FOR SELECT USING (key = 'open' OR key LIKE 'new%')",
    "CREATE POLICY add_keys ON cache FOR INSERT USING (true)",
    "CREATE POLICY change_keys ON cache FOR UPDATE USING (true)",
    "CREATE POLICY remove_keys ON cache FOR DELETE USING (true)",
];
/// The same keys, one policy for every action.
const ONE_POLICY: &[&str] =
    &["CREATE POLICY own_keys ON cache USING (key = 'open' OR key LIKE 'new%')"];
const STORED: &[(&str, &str)] = &[("hits", "5"), ("open", "b"), ("secret", "a")];

fn runtime(setup: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    root(&runtime, &["CREATE KV cache"]);
    root(&runtime, setup);
    runtime
}

fn protected(before: &[&str], policies: &[&str]) -> RedDBRuntime {
    let runtime = runtime(before);
    root(
        &runtime,
        &[
            "KV PUT cache.secret = 'a' TAGS [shared]",
            "KV PUT cache.open = 'b' TAGS [shared]",
            "KV PUT cache.hits = 5",
        ],
    );
    root(&runtime, policies);
    root(&runtime, &["ALTER TABLE cache ENABLE ROW LEVEL SECURITY"]);
    runtime
}

fn root(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
}

fn acting<T>(tenant: Option<&str>, run: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
            clear_current_tenant();
        }
    }
    let _reset = Reset;
    set_current_auth_identity("clerk".into(), Role::Write);
    if let Some(tenant) = tenant {
        set_current_tenant(tenant.into());
    }
    run()
}

fn as_clerk(runtime: &RedDBRuntime, sql: &str) -> RedDBResult<RuntimeQueryResult> {
    acting(None, || runtime.execute_query(sql))
}

fn text(value: Option<&Value>) -> String {
    match value {
        Some(Value::Text(text)) => text.to_string(),
        Some(Value::Integer(number)) => number.to_string(),
        other => format!("{other:?}"),
    }
}

fn keys(result: RedDBResult<RuntimeQueryResult>) -> Vec<String> {
    let mut keys: Vec<_> = result
        .expect("keys")
        .result
        .records
        .iter()
        .map(|row| text(row.get("key")))
        .collect();
    keys.sort();
    keys
}

/// Every stored row, read with the policies off. A duplicate shows up twice.
fn stored(runtime: &RedDBRuntime, collection: &str) -> Vec<(String, String)> {
    root(
        runtime,
        &[&format!(
            "ALTER TABLE {collection} DISABLE ROW LEVEL SECURITY"
        )],
    );
    let mut rows: Vec<_> = runtime
        .execute_query(&format!("SELECT key, value FROM {collection}"))
        .expect("stored rows")
        .result
        .records
        .iter()
        .map(|row| (text(row.get("key")), text(row.get("value"))))
        .collect();
    root(
        runtime,
        &[&format!(
            "ALTER TABLE {collection} ENABLE ROW LEVEL SECURITY"
        )],
    );
    rows.sort();
    rows
}

fn pairs(rows: &[(&str, &str)]) -> Vec<(String, String)> {
    rows.iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

fn assert_refused<T: std::fmt::Debug>(result: RedDBResult<T>, what: &str) {
    let error = result.expect_err(what).to_string();
    assert!(
        error.contains("insert into collection 'cache' denied by row-level security"),
        "{what}: {error}"
    );
}

#[test]
fn a_hidden_key_reads_as_absent() {
    for policies in [MAY_WRITE_ANY_KEY, ONE_POLICY] {
        let runtime = protected(&[], policies);
        let hidden = as_clerk(&runtime, "KV GET cache.secret").expect("get");
        let absent = as_clerk(&runtime, "KV GET cache.nothing").expect("get");
        for column in ["rid", "value", "created_at", "updated_at"] {
            assert_eq!(
                hidden.result.records[0].get(column),
                absent.result.records[0].get(column),
                "{column}"
            );
        }
        let open = as_clerk(&runtime, "KV GET cache.open").expect("get");
        assert_eq!(text(open.result.records[0].get("value")), "b");

        assert_eq!(keys(as_clerk(&runtime, "LIST KV cache")), ["open"]);
        // `hits` sorts first, so a hidden key must not use up the limit.
        assert_eq!(keys(as_clerk(&runtime, "LIST KV cache LIMIT 1")), ["open"]);
        assert!(keys(as_clerk(&runtime, "LIST KV cache PREFIX secret")).is_empty());
        let json = as_clerk(&runtime, "LIST KV cache AS JSON").expect("list");
        let Some(Value::Json(json)) = json.result.records[0].get("value") else {
            panic!("LIST AS JSON returns one document");
        };
        assert_eq!(String::from_utf8_lossy(json), r#"{"open":"b"}"#);

        acting(None, || {
            let entities = EntityUseCases::new(&runtime);
            assert!(entities.get_kv("cache", "secret").expect("get").is_none());
            for (key, value) in [("secret", None), ("open", Some(Value::text("b")))] {
                assert_eq!(
                    runtime
                        .execute_typed_kv_get("cache", None, key)
                        .expect("typed get"),
                    value,
                    "{key}"
                );
            }
        });
    }
}

#[test]
fn a_hidden_key_is_never_replaced_or_duplicated() {
    for versioned in [false, true] {
        for policies in [MAY_WRITE_ANY_KEY, ONE_POLICY] {
            let before: &[&str] = if versioned {
                &["ALTER TABLE cache SET VERSIONED = true"]
            } else {
                &[]
            };
            let runtime = protected(before, policies);
            for sql in [
                "KV PUT cache.secret = 'x'",
                "KV PUT cache.secret = 'x' EXPIRE 60 s",
                "KV PUT cache.secret = 'x' TAGS [mine]",
                "KV PUT cache.secret = 'x' IF NOT EXISTS",
                "KV INCR cache.hits",
                "KV INCR cache.hits BY 2 EXPIRE 60 s",
                "KV DECR cache.hits",
                "KV CAS cache.secret EXPECT NULL SET 'x'",
                "KV CAS cache.secret EXPECT NULL SET 'x' EXPIRE 60 s",
                "INSERT INTO cache KV (key, value) VALUES ('secret', 'x')",
                "INSERT INTO cache KV (key, value) VALUES ('new', 'n'), ('secret', 'x')",
            ] {
                assert_refused(as_clerk(&runtime, sql), sql);
                assert_eq!(stored(&runtime, "cache"), pairs(STORED), "{sql}");
            }
            for if_not_exists in [false, true] {
                let result = acting(None, || {
                    runtime.execute_typed_kv_put(
                        "cache",
                        None,
                        "secret",
                        Value::text("x"),
                        None,
                        if_not_exists,
                    )
                });
                assert_refused(result, "typed put");
            }

            // A guess at the hidden value answers as it does for an absent key.
            for guess in ["a", "wrong"] {
                let sql = format!("KV CAS cache.secret EXPECT '{guess}' SET 'x'");
                let answer = as_clerk(&runtime, &sql).expect(&sql);
                let row = &answer.result.records[0];
                assert_eq!(row.get("ok"), Some(&Value::Boolean(false)), "{sql}");
                assert_eq!(row.get("current"), Some(&Value::Null), "{sql}");
            }

            as_clerk(&runtime, "KV DELETE cache.secret").expect("delete");
            assert!(!acting(None, || {
                runtime.execute_typed_kv_delete("cache", None, "secret")
            })
            .expect("typed delete"));
            assert_eq!(stored(&runtime, "cache"), pairs(STORED), "delete");
            let removed =
                as_clerk(&runtime, "INVALIDATE TAGS [shared] FROM cache").expect("invalidate");
            assert_eq!(removed.affected_rows, 1);
            assert_eq!(
                stored(&runtime, "cache"),
                pairs(&[("hits", "5"), ("secret", "a")]),
                "invalidate"
            );
        }
    }
}

#[test]
fn visible_keys_keep_working() {
    for policies in [MAY_WRITE_ANY_KEY, ONE_POLICY] {
        let runtime = protected(&[], policies);
        for sql in [
            "KV PUT cache.open = 'c'",
            "KV CAS cache.open EXPECT 'c' SET 'd'",
            "KV PUT cache.new = 1 EXPIRE 60 s",
            "KV INCR cache.new BY 4",
            "KV PUT cache.new = 9 IF NOT EXISTS",
            "INSERT INTO cache KV (key, value) VALUES ('new_a', 'x'), ('new_b', 'y')",
            "KV DELETE cache.new_b",
        ] {
            as_clerk(&runtime, sql).expect(sql);
        }
        let mut expected = pairs(STORED);
        expected[1].1 = "d".into();
        expected.extend(pairs(&[("new", "5"), ("new_a", "x")]));
        expected.sort();
        assert_eq!(stored(&runtime, "cache"), expected);
    }
}

#[test]
fn a_visible_key_that_may_not_change_is_not_replaced() {
    let runtime = protected(
        &[],
        &[
            "CREATE POLICY read_keys ON cache FOR SELECT USING (true)",
            "CREATE POLICY add_keys ON cache FOR INSERT USING (true)",
            "CREATE POLICY change_keys ON cache FOR UPDATE USING (key = 'open')",
        ],
    );
    for sql in [
        "KV PUT cache.secret = 'x'",
        "KV INCR cache.hits",
        "KV CAS cache.secret EXPECT 'a' SET 'x'",
    ] {
        assert_refused(as_clerk(&runtime, sql), sql);
    }
    // This one changes nothing, so it only reports that the key exists.
    as_clerk(&runtime, "KV PUT cache.secret = 'x' IF NOT EXISTS").expect("the key is visible");
    assert_eq!(stored(&runtime, "cache"), pairs(STORED));
    as_clerk(&runtime, "KV PUT cache.open = 'c'").expect("allowed");
}

#[test]
fn a_transaction_cannot_change_a_hidden_key() {
    let runtime = protected(&[], MAY_WRITE_ANY_KEY);
    as_clerk(&runtime, "BEGIN").expect("begin");
    as_clerk(&runtime, "KV PUT cache.new = 'n'").expect("a new key");
    assert_refused(
        as_clerk(&runtime, "KV PUT cache.secret = 'x'"),
        "put in a transaction",
    );
    as_clerk(&runtime, "ROLLBACK").expect("rollback");
    assert_eq!(stored(&runtime, "cache"), pairs(STORED));
}

#[test]
fn an_expired_hidden_key_can_be_written_again() {
    let runtime = protected(&["KV PUT cache.old = 'gone' EXPIRE 1 ms"], ONE_POLICY);
    root(
        &runtime,
        &["CREATE POLICY old_keys ON cache FOR INSERT USING (key = 'old')"],
    );
    std::thread::sleep(std::time::Duration::from_millis(20));
    as_clerk(&runtime, "KV PUT cache.old = 'again'").expect("the old value has expired");
}

#[test]
fn one_tenant_cannot_read_or_change_the_keys_of_another() {
    let runtime = runtime(&[
        "CREATE KV shared",
        "KV PUT shared.k_acme = {org: 'acme', v: 1}",
        "KV PUT shared.k_globex = {org: 'globex', v: 2}",
        "ALTER TABLE shared ENABLE TENANCY ON (value.org)",
    ]);
    for (tenant, own, other) in [
        ("acme", "k_acme", "k_globex"),
        ("globex", "k_globex", "k_acme"),
    ] {
        acting(Some(tenant), || {
            assert_eq!(keys(runtime.execute_query("LIST KV shared")), [own]);
            let entities = EntityUseCases::new(&runtime);
            assert!(entities.get_kv("shared", own).expect("own").is_some());
            assert!(entities.get_kv("shared", other).expect("other").is_none());
            let hidden = runtime
                .execute_query(&format!("KV GET shared.{other}"))
                .expect("get");
            assert_eq!(hidden.result.records[0].get("value"), Some(&Value::Null));
            for value in ["{org: 'acme', v: 9}", "{org: 'globex', v: 9}"] {
                let sql = format!("KV PUT shared.{other} = {value}");
                assert!(runtime.execute_query(&sql).is_err(), "{tenant}: {sql}");
            }
            runtime
                .execute_query(&format!("KV PUT shared.{own} = {{org: '{tenant}', v: 3}}"))
                .expect("own key");
            runtime
                .execute_query(&format!("KV DELETE shared.{other}"))
                .expect("delete");
        });
    }
    root(&runtime, &["ALTER TABLE shared DISABLE TENANCY"]);
    let rows = runtime
        .execute_query("SELECT key FROM shared")
        .expect("stored rows");
    assert_eq!(keys(Ok(rows)), ["k_acme", "k_globex"]);
}

/// `acme` owns the values below 100 and `globex` the others. The key `n` has a
/// row of each.
fn duplicated(before: &[&str]) -> RedDBRuntime {
    let runtime = runtime(before);
    root(&runtime, &["KV PUT cache.n = 100 TAGS [theirs]"]);
    // No command adds a second row to a key. An older server could.
    let store = runtime.db().store();
    let rows = store.get_collection("cache").expect("rows");
    let mut second = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow {
            table: "cache".into(),
            row_id: 0,
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(
                [("key", Value::text("n")), ("value", Value::Integer(1))]
                    .map(|(name, value)| (name.to_string(), value))
                    .into(),
            )),
            schema: None,
        }),
    );
    second.set_xmin(rows.query_all(|_| true)[0].xmin);
    store.insert_auto("cache", second).expect("second row");
    root(
        &runtime,
        &[
            "CREATE POLICY own_values ON cache USING \
             ((CURRENT_TENANT() = 'acme' AND value < 100) \
              OR (CURRENT_TENANT() = 'globex' AND value >= 100))",
            "ALTER TABLE cache ENABLE ROW LEVEL SECURITY",
        ],
    );
    assert_eq!(
        stored(&runtime, "cache"),
        pairs(&[("n", "1"), ("n", "100")])
    );
    runtime
}

#[test]
fn each_tenant_keeps_its_own_row_of_a_duplicated_key() {
    let plain: &[&str] = &[];
    let versioned: &[&str] = &["ALTER TABLE cache SET VERSIONED = true"];
    for before in [plain, versioned] {
        for (tenant, own, others) in [("acme", 1, "100"), ("globex", 100, "1")] {
            let runtime = duplicated(before);
            let read = |sql: &str, column: &str| {
                let result = acting(Some(tenant), || runtime.execute_query(sql));
                text(result.expect(sql).result.records[0].get(column))
            };
            let run = |sql: &str| {
                acting(Some(tenant), || runtime.execute_query(sql)).expect(sql);
            };
            let both = |own: i64| {
                let own = own.to_string();
                let mut rows = pairs(&[("n", own.as_str()), ("n", others)]);
                rows.sort();
                rows
            };

            assert_eq!(read("KV GET cache.n", "value"), own.to_string());
            assert_eq!(read("SELECT KV('cache', 'n') AS v", "v"), own.to_string());
            assert_eq!(
                keys(acting(Some(tenant), || runtime.execute_query("LIST KV cache"))),
                ["n"]
            );

            run("KV INCR cache.n");
            assert_eq!(stored(&runtime, "cache"), both(own + 1), "{tenant}: INCR");
            run(&format!(
                "KV CAS cache.n EXPECT {} SET {}",
                own + 1,
                own + 2
            ));
            assert_eq!(stored(&runtime, "cache"), both(own + 2), "{tenant}: CAS");
            run(&format!("KV PUT cache.n = {}", own + 3));
            assert_eq!(stored(&runtime, "cache"), both(own + 3), "{tenant}: PUT");
            run(&format!(
                "INSERT INTO cache KV (key, value) VALUES ('n', {}), ('{tenant}', {own})",
                own + 4
            ));
            run(&format!("KV DELETE cache.{tenant}"));
            assert_eq!(stored(&runtime, "cache"), both(own + 4), "{tenant}: INSERT");
            assert_eq!(read("KV GET cache.n", "value"), (own + 4).to_string());

            run("KV DELETE cache.n");
            assert_eq!(stored(&runtime, "cache"), pairs(&[("n", others)]));
            // The key now belongs to the other tenant alone.
            assert_refused(
                acting(Some(tenant), || {
                    runtime.execute_query(&format!("KV PUT cache.n = {own}"))
                }),
                tenant,
            );
            assert_eq!(stored(&runtime, "cache"), pairs(&[("n", others)]));
        }
    }
}

#[test]
fn a_duplicated_key_does_not_pass_on_the_tags_of_the_other_row() {
    let runtime = duplicated(&[]);
    let run = |sql: &str| acting(Some("acme"), || runtime.execute_query(sql)).expect(sql);
    run("KV INCR cache.n");
    let removed = run("INVALIDATE TAGS [theirs] FROM cache");
    assert_eq!(removed.affected_rows, 0);
    assert_eq!(
        stored(&runtime, "cache"),
        pairs(&[("n", "100"), ("n", "2")])
    );
}

#[test]
fn the_kv_function_follows_the_row_policies() {
    for policies in [MAY_WRITE_ANY_KEY, ONE_POLICY] {
        let runtime = protected(
            &[
                "CREATE TABLE one (id INTEGER)",
                "INSERT INTO one (id) VALUES (1)",
            ],
            policies,
        );
        let read = |sql: &str| {
            text(
                as_clerk(&runtime, sql).expect(sql).result.records[0]
                    .get("v")
                    .filter(|value| !value.is_null()),
            )
        };
        for (key, value) in [("secret", None), ("nothing", None), ("open", Some("b"))] {
            let expected = value.unwrap_or("None");
            for sql in [
                format!("SELECT KV('cache', '{key}') AS v"),
                format!("SELECT KV('cache', '{key}') AS v FROM one"),
                format!("SELECT CASE WHEN 1 = 1 THEN KV('cache', '{key}') END AS v FROM one"),
                format!("SELECT LOWER(KV('cache', '{key}')) AS v FROM one"),
            ] {
                assert_eq!(read(&sql), expected, "{sql}");
            }
            let fallback = format!("SELECT KV('cache', '{key}', 'none') AS v");
            assert_eq!(read(&fallback), value.unwrap_or("none"), "{fallback}");
        }
        // One row at a time, and enough rows for more than one thread.
        let values: Vec<_> = (0..5_000).map(|id| format!("({id})")).collect();
        root(
            &runtime,
            &[
                "CREATE TABLE many (id INTEGER)",
                &format!("INSERT INTO many (id) VALUES {}", values.join(", ")),
            ],
        );
        for (table, rows) in [("one", 1), ("many", 5_000)] {
            for (condition, expected) in [
                ("KV('cache', 'secret') = 'a'", 0),
                ("KV('cache', 'open') = 'b'", rows),
            ] {
                let sql = format!("SELECT id FROM {table} WHERE {condition}");
                let found = as_clerk(&runtime, &sql).expect(&sql).result.records.len();
                assert_eq!(found, expected, "{sql}");
            }
        }
    }
}

#[test]
fn the_kv_function_reads_the_current_value() {
    let runtime = protected(
        &["KV PUT cache.new_old = 'gone' EXPIRE 1 ms"],
        MAY_WRITE_ANY_KEY,
    );
    std::thread::sleep(std::time::Duration::from_millis(20));
    let read = |key: &str| {
        let sql = format!("SELECT KV('cache', '{key}', 'none') AS v");
        let caller = text(as_clerk(&runtime, &sql).expect(&sql).result.records[0].get("v"));
        let embedded = text(runtime.execute_query(&sql).expect(&sql).result.records[0].get("v"));
        assert_eq!(caller, embedded, "{key}");
        caller
    };
    assert_eq!(read("new_old"), "none", "the value has expired");
    assert_eq!(read("open"), "b");
    root(&runtime, &["KV PUT cache.open = 'c'"]);
    assert_eq!(read("open"), "c");
    root(&runtime, &["KV DELETE cache.open"]);
    assert_eq!(read("open"), "none");
}

#[test]
fn a_policy_that_reads_its_own_collection_hides_the_rows() {
    let runtime = protected(
        &[],
        &["CREATE POLICY own_keys ON cache USING (KV('cache', 'open') = 'b')"],
    );
    let value = as_clerk(&runtime, "SELECT KV('cache', 'open') AS v").expect("no crash");
    assert_eq!(value.result.records[0].get("v"), Some(&Value::Null));
    assert_refused(as_clerk(&runtime, "KV PUT cache.open = 'c'"), "put");
    assert_eq!(stored(&runtime, "cache"), pairs(STORED));
}

#[test]
fn a_collection_without_policies_is_unchanged() {
    let runtime = runtime(&["KV PUT cache.secret = 'a'", "KV PUT cache.hits = 5"]);
    for sql in [
        "KV PUT cache.secret = 'x'",
        "KV INCR cache.hits",
        "KV CAS cache.secret EXPECT 'x' SET 'y'",
    ] {
        as_clerk(&runtime, sql).expect(sql);
    }
    assert_eq!(
        keys(as_clerk(&runtime, "LIST KV cache")),
        ["hits", "secret"]
    );
}
