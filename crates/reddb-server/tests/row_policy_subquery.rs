//! Row policies whose condition reads another table. Every statement must see
//! the rows that a SELECT with the same condition would return.
use reddb_server::application::EntityUseCases;
use reddb_server::auth::Role;
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;

const BLOCKED: &str = "id NOT IN (SELECT b_id FROM block)";

fn runtime(setup: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    root(
        &runtime,
        &[
            "CREATE TABLE items (id INT PRIMARY KEY, val INT)",
            "INSERT INTO items (id, val) VALUES (1,0),(2,0),(3,0),(4,0)",
            "CREATE TABLE block (b_id INT)",
            "INSERT INTO block (b_id) VALUES (1),(3)",
        ],
    );
    root(&runtime, setup);
    runtime
}

fn root(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
}

/// `items` protected by one policy for every action.
fn protected(using: &str) -> RedDBRuntime {
    runtime(&[
        &format!("CREATE POLICY p ON items USING ({using})"),
        "ALTER TABLE items ENABLE ROW LEVEL SECURITY",
    ])
}

fn acting<T>(user: &str, run: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
        }
    }
    set_current_auth_identity(user.to_string(), Role::Write);
    let _reset = Reset;
    run()
}

fn as_clerk(runtime: &RedDBRuntime, sql: &str) -> RedDBResult<RuntimeQueryResult> {
    acting("clerk", || runtime.execute_query(sql))
}

fn integers(result: RedDBResult<RuntimeQueryResult>, column: &str) -> Vec<i64> {
    let mut values: Vec<_> = result
        .expect("query")
        .result
        .records
        .iter()
        .map(|row| match row.get(column) {
            Some(Value::Integer(value) | Value::BigInt(value)) => *value,
            other => panic!("expected an integer {column}, found {other:?}"),
        })
        .collect();
    values.sort_unstable();
    values
}

/// Every stored row, read with the policies off.
fn stored(runtime: &RedDBRuntime, table: &str, condition: &str, column: &str) -> Vec<i64> {
    root(
        runtime,
        &[&format!("ALTER TABLE {table} DISABLE ROW LEVEL SECURITY")],
    );
    let sql = format!("SELECT {column} FROM {table} WHERE {condition}");
    let rows = integers(runtime.execute_query(&sql), column);
    root(
        runtime,
        &[&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")],
    );
    rows
}

#[test]
fn select_update_and_delete_follow_a_policy_with_a_subquery() {
    for (using, visible) in [
        (BLOCKED, vec![2, 4]),
        ("NOT (id IN (SELECT b_id FROM block))", vec![2, 4]),
        ("id IN (SELECT b_id FROM block)", vec![1, 3]),
        ("id = (SELECT MAX(b_id) FROM block)", vec![3]),
        ("id <> (SELECT MAX(b_id) FROM block)", vec![1, 2, 4]),
        ("id > 1 AND id NOT IN (SELECT b_id FROM block)", vec![2, 4]),
        (
            "id = 1 OR id NOT IN (SELECT b_id FROM block)",
            vec![1, 2, 4],
        ),
    ] {
        let runtime = protected(using);
        let hidden: Vec<i64> = (1..=4).filter(|id| !visible.contains(id)).collect();
        assert_eq!(
            integers(as_clerk(&runtime, "SELECT id FROM items"), "id"),
            visible,
            "SELECT: {using}"
        );
        as_clerk(&runtime, "UPDATE items SET val = 1").expect(using);
        assert_eq!(
            stored(&runtime, "items", "val = 1", "id"),
            visible,
            "UPDATE: {using}"
        );
        // The caller's own condition cannot widen the policy.
        as_clerk(
            &runtime,
            "UPDATE items SET val = 2 WHERE id IN (SELECT id FROM items) OR id > 0",
        )
        .expect(using);
        assert_eq!(
            stored(&runtime, "items", "val = 2", "id"),
            visible,
            "UPDATE with a subquery: {using}"
        );
        as_clerk(&runtime, "DELETE FROM items").expect(using);
        assert_eq!(
            stored(&runtime, "items", "id > 0", "id"),
            hidden,
            "DELETE: {using}"
        );
    }
}

#[test]
fn point_statements_and_returning_follow_the_policy() {
    let runtime = protected(BLOCKED);
    for (sql, affected) in [
        ("UPDATE items SET val = 5 WHERE id = 1", 0),
        ("UPDATE items SET val = 5 WHERE id = 2", 1),
        ("UPDATE items SET val = val + 1 WHERE id = 3", 0),
        ("UPDATE items SET val = 5 WHERE id IN (1, 3)", 0),
        ("DELETE FROM items WHERE id = 1", 0),
        ("DELETE FROM items WHERE id = 3 AND val = 0", 0),
    ] {
        assert_eq!(
            as_clerk(&runtime, sql).expect(sql).affected_rows,
            affected,
            "{sql}"
        );
    }
    assert_eq!(
        integers(
            as_clerk(&runtime, "UPDATE items SET val = 6 RETURNING id"),
            "id"
        ),
        [2, 4]
    );
    assert_eq!(
        integers(as_clerk(&runtime, "DELETE FROM items RETURNING id"), "id"),
        [2, 4]
    );
    assert_eq!(stored(&runtime, "items", "val = 0", "id"), [1, 3]);
}

#[test]
fn a_row_cannot_be_moved_into_the_blocked_set() {
    let runtime = protected(BLOCKED);
    root(&runtime, &["INSERT INTO block (b_id) VALUES (9)"]);
    let moved = as_clerk(&runtime, "UPDATE items SET id = 9 WHERE id = 2");
    assert!(moved.map_or(true, |result| result.affected_rows == 0));
    assert_eq!(stored(&runtime, "items", "id > 0", "id"), [1, 2, 3, 4]);
}

#[test]
fn insert_checks_a_policy_with_a_subquery() {
    let runtime = runtime(&[
        "CREATE TABLE fresh (id INT PRIMARY KEY, val INT)",
        "CREATE POLICY add_rows ON fresh FOR INSERT USING (id NOT IN (SELECT b_id FROM block))",
        "ALTER TABLE fresh ENABLE ROW LEVEL SECURITY",
    ]);
    for sql in [
        "INSERT INTO fresh (id, val) VALUES (1,0)",
        "INSERT INTO fresh (id, val) VALUES (5,0),(3,0)",
        "INSERT INTO fresh (id, val) SELECT b_id, 0 FROM block",
    ] {
        assert!(as_clerk(&runtime, sql).is_err(), "{sql}");
    }
    as_clerk(&runtime, "INSERT INTO fresh (id, val) VALUES (2,0),(4,0)").expect("allowed rows");
    assert_eq!(stored(&runtime, "fresh", "id > 0", "id"), [2, 4]);
}

#[test]
fn upsert_does_not_change_a_protected_row() {
    let runtime = runtime(&[
        "CREATE POLICY read_rows ON items FOR SELECT USING (true)",
        "CREATE POLICY add_rows ON items FOR INSERT USING (true)",
        "CREATE POLICY change_rows ON items FOR UPDATE USING (id NOT IN (SELECT b_id FROM block))",
        "ALTER TABLE items ENABLE ROW LEVEL SECURITY",
    ]);
    let upsert = |id: i64| {
        as_clerk(
            &runtime,
            &format!(
                "INSERT INTO items (id, val) VALUES ({id},7)
                 ON CONFLICT (id) DO UPDATE SET val = 7"
            ),
        )
    };
    let refused = upsert(1);
    assert!(refused.map_or(true, |result| result.affected_rows == 0));
    upsert(2).expect("allowed upsert");
    assert_eq!(stored(&runtime, "items", "val = 7", "id"), [2]);
}

#[test]
fn joined_mutations_follow_the_policy() {
    let runtime = protected(BLOCKED);
    root(
        &runtime,
        &[
            "CREATE TABLE src (s_id INT, v INT)",
            "INSERT INTO src (s_id, v) VALUES (1,8),(2,8),(3,8)",
        ],
    );
    as_clerk(
        &runtime,
        "UPDATE items AS i SET val = s.v FROM src AS s WHERE i.id = s.s_id",
    )
    .expect("joined update");
    assert_eq!(stored(&runtime, "items", "val = 8", "id"), [2]);
    as_clerk(
        &runtime,
        "DELETE FROM items AS i USING src AS s WHERE i.id = s.s_id",
    )
    .expect("joined delete");
    assert_eq!(stored(&runtime, "items", "id > 0", "id"), [1, 3, 4]);
    as_clerk(
        &runtime,
        "MERGE INTO items AS i USING src AS s ON i.id = s.s_id
         WHEN MATCHED THEN UPDATE SET val = s.v
         WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.s_id, s.v)",
    )
    .expect_err("MERGE into a table with row policies");
}

#[test]
fn documents_follow_the_policy() {
    let runtime = runtime(&[
        "CREATE DOCUMENT notes",
        "INSERT INTO notes DOCUMENT VALUES ({n:1,state:'old'})",
        "INSERT INTO notes DOCUMENT VALUES ({n:2,state:'old'})",
        "INSERT INTO notes DOCUMENT VALUES ({n:3,state:'old'})",
        "CREATE POLICY p ON notes USING (n NOT IN (SELECT b_id FROM block))",
        "ALTER TABLE notes ENABLE ROW LEVEL SECURITY",
    ]);
    assert_eq!(
        integers(as_clerk(&runtime, "SELECT n FROM notes"), "n"),
        [2]
    );
    acting("clerk", || {
        let page = runtime.scan_collection("notes", None, 10).expect("scan");
        assert_eq!((page.total, page.items.len()), (1, 1));
    });
    assert!(as_clerk(
        &runtime,
        "INSERT INTO notes DOCUMENT VALUES ({n:3,state:'new'})"
    )
    .is_err());
    as_clerk(&runtime, "UPDATE notes SET state = 'new'").expect("update documents");
    assert_eq!(stored(&runtime, "notes", "state = 'new'", "n"), [2]);
    as_clerk(&runtime, "DELETE FROM notes").expect("delete documents");
    assert_eq!(stored(&runtime, "notes", "n > 0", "n"), [1, 3]);
}

#[test]
fn key_value_reads_watches_and_deletes_follow_the_policy() {
    let runtime = runtime(&[
        "CREATE TABLE hidden_keys (name TEXT)",
        "INSERT INTO hidden_keys (name) VALUES ('secret')",
        "KV PUT cache.secret = 'a' TAGS [shared]",
        "KV PUT cache.open = 'b' TAGS [shared]",
        "CREATE POLICY p ON cache USING (key NOT IN (SELECT name FROM hidden_keys))",
        "ALTER TABLE cache ENABLE ROW LEVEL SECURITY",
    ]);
    let entities = EntityUseCases::new(&runtime);
    acting("clerk", || {
        assert!(entities.get_kv("cache", "secret").expect("get").is_none());
        assert!(entities.get_kv("cache", "open").expect("get").is_some());
        let events = runtime
            .kv_watch_events_since_prefix("cache", "", 0, 100)
            .expect("watch");
        assert!(!events.is_empty());
        assert!(events.iter().all(|event| event.key == "open"));
        assert!(!entities.delete_kv("cache", "secret").expect("delete"));
        assert!(runtime
            .execute_query("KV PUT cache.secret = 'changed'")
            .is_err());
        let removed = runtime
            .execute_query("INVALIDATE TAGS [shared] FROM cache")
            .expect("invalidate");
        assert_eq!(removed.affected_rows, 1);
    });
    let (value, _) = entities
        .get_kv("cache", "secret")
        .expect("get")
        .expect("the protected key is still there");
    assert_eq!(value, Value::text("a"));
}

#[test]
fn queues_vectors_graphs_and_search_follow_the_policy() {
    let runtime = runtime(&[
        "CREATE QUEUE jobs",
        "QUEUE PUSH jobs {n: 1}",
        "QUEUE PUSH jobs {n: 2}",
        "CREATE POLICY p ON MESSAGES OF jobs USING (payload.n NOT IN (SELECT b_id FROM block))",
        "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY",
        "CREATE VECTOR spots DIM 2 METRIC cosine",
        "INSERT INTO spots VECTOR (dense,content) VALUES ([1.0,0.0],'one') WITH METADATA (n=1)",
        "INSERT INTO spots VECTOR (dense,content) VALUES ([0.8,0.6],'two') WITH METADATA (n=2)",
        "CREATE POLICY p ON spots USING (metadata.n NOT IN (SELECT b_id FROM block))",
        "ALTER TABLE spots ENABLE ROW LEVEL SECURITY",
        "CREATE GRAPH links",
        "INSERT INTO links NODE (label,node_type,n) VALUES ('one','Item',1)",
        "INSERT INTO links NODE (label,node_type,n) VALUES ('two','Item',2)",
        "CREATE POLICY p ON NODES OF links USING (properties.n NOT IN (SELECT b_id FROM block))",
        "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
        "CREATE TABLE people (id INT, name TEXT)",
        "INSERT INTO people (id, name) VALUES (1,'needle one'),(2,'needle two')",
        "CREATE POLICY p ON people USING (id NOT IN (SELECT b_id FROM block))",
        "ALTER TABLE people ENABLE ROW LEVEL SECURITY",
    ]);
    let length = as_clerk(&runtime, "QUEUE LEN jobs").expect("queue length");
    assert_eq!(
        length.result.records[0].get("len"),
        Some(&Value::UnsignedInteger(1))
    );
    let nearest = as_clerk(&runtime, "VECTOR SEARCH spots SIMILAR TO [1.0,0.0] LIMIT 5")
        .expect("vector search");
    assert_eq!(nearest.result.records.len(), 1);
    acting("clerk", || {
        let nodes = runtime.scan_collection("links", None, 10).expect("nodes");
        assert_eq!((nodes.total, nodes.items.len()), (1, 1));
        for collections in [None, Some(vec!["people".to_string()])] {
            let found = runtime
                .search_text("needle".into(), collections, None, None, None, None, false)
                .expect("text search");
            assert_eq!(found.matches.len(), 1);
        }
    });
    let everything = as_clerk(&runtime, "SELECT * FROM ANY").expect("universal read");
    let people = everything
        .result
        .records
        .iter()
        .filter(
            |row| matches!(row.get("name"), Some(Value::Text(name)) if name.starts_with("needle")),
        )
        .count();
    assert_eq!(people, 1);
}

#[test]
fn a_change_in_the_inner_table_applies_to_the_next_statement() {
    let runtime = protected(BLOCKED);
    root(
        &runtime,
        &["SET CONFIG runtime.result_cache.enabled = true"],
    );
    let visible = || integers(as_clerk(&runtime, "SELECT id FROM items"), "id");
    assert_eq!(visible(), [2, 4]);
    assert_eq!(visible(), [2, 4]);
    root(&runtime, &["INSERT INTO block (b_id) VALUES (2)"]);
    assert_eq!(visible(), [4]);
    as_clerk(&runtime, "UPDATE items SET val = 1").expect("update");
    assert_eq!(stored(&runtime, "items", "val = 1", "id"), [4]);
    root(&runtime, &["DELETE FROM block WHERE b_id = 1"]);
    assert_eq!(visible(), [1, 4]);
}

#[test]
fn each_user_gets_the_result_of_their_own_subquery() {
    let runtime = runtime(&[
        "CREATE TABLE owners (o_id INT, who TEXT)",
        "INSERT INTO owners (o_id, who) VALUES (1,'ana'),(2,'ana'),(3,'bob')",
        "CREATE POLICY p ON items USING (id IN (SELECT o_id FROM owners WHERE who = CURRENT_USER()))",
        "ALTER TABLE items ENABLE ROW LEVEL SECURITY",
    ]);
    for (user, ids) in [("ana", vec![1, 2]), ("bob", vec![3]), ("ana", vec![1, 2])] {
        let rows = acting(user, || runtime.execute_query("SELECT id FROM items"));
        assert_eq!(integers(rows, "id"), ids, "{user}");
    }
    acting("bob", || runtime.execute_query("DELETE FROM items")).expect("delete");
    assert_eq!(stored(&runtime, "items", "id > 0", "id"), [1, 2, 4]);
}

#[test]
fn an_empty_block_list_blocks_nothing() {
    for (using, visible) in [
        (BLOCKED, vec![1, 2, 3, 4]),
        ("NOT (id IN (SELECT b_id FROM block))", vec![1, 2, 3, 4]),
        ("id < 3 AND id NOT IN (SELECT b_id FROM block)", vec![1, 2]),
        ("id IN (SELECT b_id FROM block)", vec![]),
        ("id = (SELECT MAX(b_id) FROM block)", vec![]),
        ("id <> (SELECT MAX(b_id) FROM block)", vec![]),
    ] {
        let runtime = protected(using);
        root(&runtime, &["DELETE FROM block"]);
        assert_eq!(
            integers(as_clerk(&runtime, "SELECT id FROM items"), "id"),
            visible,
            "SELECT: {using}"
        );
        as_clerk(&runtime, "UPDATE items SET val = 1").expect(using);
        assert_eq!(
            stored(&runtime, "items", "val = 1", "id"),
            visible,
            "UPDATE: {using}"
        );
        let added = as_clerk(&runtime, "INSERT INTO items (id, val) VALUES (0,0)");
        assert_eq!(added.is_ok(), !visible.is_empty(), "INSERT: {using}");
    }
}

#[test]
fn a_list_without_values_protects_every_row() {
    let runtime = protected(BLOCKED);
    root(&runtime, &["INSERT INTO block (b_id) VALUES (NULL)"]);
    assert!(integers(as_clerk(&runtime, "SELECT id FROM items"), "id").is_empty());
    for sql in ["UPDATE items SET val = 1", "DELETE FROM items"] {
        assert_eq!(as_clerk(&runtime, sql).expect(sql).affected_rows, 0);
    }
    // Only the row without a value is left.
    root(&runtime, &["DELETE FROM block WHERE b_id > 0"]);
    let misspelled = protected("id NOT IN (SELECT b_idd FROM block)");
    let documents = self::runtime(&[
        "CREATE DOCUMENT blocked_notes",
        "INSERT INTO blocked_notes DOCUMENT VALUES ({n:1})",
        "CREATE POLICY p ON items USING (id NOT IN (SELECT m FROM blocked_notes))",
        "ALTER TABLE items ENABLE ROW LEVEL SECURITY",
    ]);
    for runtime in [&runtime, &misspelled, &documents] {
        for sql in [
            "SELECT id FROM items",
            "UPDATE items SET val = 1",
            "DELETE FROM items",
            "INSERT INTO items (id, val) VALUES (8,0)",
        ] {
            assert!(as_clerk(runtime, sql).is_err(), "{sql}");
        }
        assert_eq!(stored(runtime, "items", "val = 0", "id"), [1, 2, 3, 4]);
    }
}

#[test]
fn a_policy_that_needs_itself_is_an_error() {
    let runtime = protected("id IN (SELECT id FROM items)");
    let circular = self::runtime(&[
        "CREATE POLICY p ON items USING (id NOT IN (SELECT b_id FROM block))",
        "ALTER TABLE items ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY q ON block USING (b_id IN (SELECT id FROM items))",
        "ALTER TABLE block ENABLE ROW LEVEL SECURITY",
    ]);
    for runtime in [&runtime, &circular] {
        for sql in [
            "SELECT id FROM items",
            "UPDATE items SET val = 1",
            "DELETE FROM items",
            "INSERT INTO items (id, val) VALUES (8,0)",
        ] {
            let error = as_clerk(runtime, sql).expect_err(sql).to_string();
            assert!(error.contains("infinite recursion"), "{sql}: {error}");
        }
        assert_eq!(stored(runtime, "items", "val = 0", "id"), [1, 2, 3, 4]);
    }
}

#[test]
fn a_policy_with_exists_is_refused_when_it_is_created() {
    let runtime = runtime(&[]);
    for using in [
        "EXISTS (SELECT b_id FROM block)",
        "NOT EXISTS (SELECT b_id FROM block WHERE block.b_id = items.id)",
    ] {
        let sql = format!("CREATE POLICY p ON items USING ({using})");
        assert!(runtime.execute_query(&sql).is_err(), "{sql}");
    }
}

#[test]
fn a_transaction_sees_its_own_change_to_the_inner_table() {
    let runtime = protected(BLOCKED);
    for sql in [
        "BEGIN",
        "INSERT INTO block (b_id) VALUES (2)",
        "UPDATE items SET val = 1",
        "DELETE FROM items WHERE val = 0",
        "COMMIT",
    ] {
        as_clerk(&runtime, sql).expect(sql);
    }
    assert_eq!(stored(&runtime, "items", "val = 1", "id"), [4]);
    assert_eq!(stored(&runtime, "items", "id > 0", "id"), [1, 2, 3, 4]);
}

#[test]
fn a_stored_policy_with_a_subquery_still_applies_after_a_restart() {
    let directory = tempfile::tempdir().expect("directory");
    let open = || {
        RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("db.rdb")))
            .expect("runtime")
    };
    {
        let runtime = open();
        root(
            &runtime,
            &[
                "CREATE TABLE items (id INT PRIMARY KEY, val INT)",
                "INSERT INTO items (id, val) VALUES (1,0),(2,0),(3,0),(4,0)",
                "CREATE TABLE block (b_id INT)",
                "INSERT INTO block (b_id) VALUES (1),(3)",
                "CREATE POLICY p ON items USING (id NOT IN (SELECT b_id FROM block))",
                "ALTER TABLE items ENABLE ROW LEVEL SECURITY",
            ],
        );
        runtime.checkpoint().expect("checkpoint");
    }
    let runtime = open();
    assert_eq!(
        integers(as_clerk(&runtime, "SELECT id FROM items"), "id"),
        [2, 4]
    );
    as_clerk(&runtime, "DELETE FROM items").expect("delete");
    assert_eq!(stored(&runtime, "items", "id > 0", "id"), [1, 3]);
}

#[test]
fn the_subquery_runs_with_the_permissions_of_the_user() {
    use reddb_server::auth::{
        enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
        AuthStore, UserId,
    };
    use std::sync::Arc;

    let runtime = protected(BLOCKED);
    root(
        &runtime,
        &[
            "CREATE TABLE people (id INT, name TEXT)",
            "INSERT INTO people (id, name) VALUES (1,'needle')",
            "CREATE TABLE plain (id INT, name TEXT)",
            "INSERT INTO plain (id, name) VALUES (1,'needle')",
            "CREATE POLICY p ON people USING (id NOT IN (SELECT b_id FROM block))",
            "ALTER TABLE people ENABLE ROW LEVEL SECURITY",
        ],
    );
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    for (user, tables) in [
        ("outsider", r#""table:items","table:people","table:plain""#),
        (
            "clerk",
            r#""table:items","table:people","table:plain","table:block""#,
        ),
    ] {
        store.create_user(user, "p", Role::Write).expect("user");
        let policy = format!(
            r#"{{"id":"{user}","version":1,"statements":[{{"effect":"allow","actions":["select","insert","update","delete"],"resources":["database:*",{tables}]}}]}}"#
        );
        store
            .put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("store policy");
        store
            .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
            .expect("attach policy");
    }
    store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(store);

    let search = |collections: Option<Vec<String>>| {
        runtime.search_text("needle".into(), collections, None, None, None, None, false)
    };
    for sql in [
        "SELECT id FROM items",
        "UPDATE items SET val = 1",
        "UPDATE items SET val = 1 WHERE id = 2",
        "DELETE FROM items",
        "INSERT INTO items (id, val) VALUES (8,0)",
    ] {
        let error = acting("outsider", || runtime.execute_query(sql))
            .expect_err(sql)
            .to_string();
        assert!(error.contains("block"), "{sql}: {error}");
    }
    acting("outsider", || {
        assert!(search(Some(vec!["people".to_string()])).is_err());
        // A policy that fails on one table does not stop a wider search.
        let found = search(None).expect("search every collection");
        assert_eq!(found.matches.len(), 1);
        assert_eq!(found.matches[0].entity.kind.collection(), "plain");
    });
    assert_eq!(stored(&runtime, "items", "val = 0", "id"), [1, 2, 3, 4]);

    as_clerk(&runtime, "UPDATE items SET val = 1").expect("clerk may read the block list");
    assert_eq!(stored(&runtime, "items", "val = 1", "id"), [2, 4]);
}

/// A graph stores an added column under its name, not by position. A
/// policy reads its value, also for `IS NULL`.
#[test]
fn a_policy_on_an_added_graph_column_shows_only_its_nodes() {
    for (using, visible) in [
        ("town = 'acme'", vec![1]),
        ("town IS NULL", vec![2]),
        ("town IS NULL OR town = 'acme'", vec![1, 2]),
        ("NOT (town = 'globex') AND town IS NOT NULL", vec![1]),
    ] {
        let runtime = runtime(&[
            "CREATE GRAPH net",
            "ALTER TABLE net ADD COLUMN town TEXT",
            "INSERT INTO net NODE (label, num, val, town) VALUES ('a', 1, 0, 'acme')",
            "INSERT INTO net NODE (label, num, val) VALUES ('b', 2, 0)",
            "INSERT INTO net NODE (label, num, val, town) VALUES ('c', 3, 0, 'globex')",
            &format!("CREATE POLICY p ON net USING ({using})"),
            "ALTER TABLE net ENABLE ROW LEVEL SECURITY",
        ]);
        let hidden: Vec<i64> = (1..=3).filter(|num| !visible.contains(num)).collect();
        for sql in [
            "SELECT num FROM net",
            "SELECT num FROM net WHERE num > 0",
            "SELECT num FROM (SELECT * FROM net) q",
        ] {
            assert_eq!(
                integers(as_clerk(&runtime, sql), "num"),
                visible,
                "{sql}: {using}"
            );
        }
        as_clerk(&runtime, "UPDATE net NODES SET val = 1").expect(using);
        assert_eq!(
            stored(&runtime, "net", "val = 1", "num"),
            visible,
            "UPDATE: {using}"
        );
        as_clerk(&runtime, "DELETE FROM net").expect(using);
        assert_eq!(
            stored(&runtime, "net", "num > 0", "num"),
            hidden,
            "DELETE: {using}"
        );
    }
}
