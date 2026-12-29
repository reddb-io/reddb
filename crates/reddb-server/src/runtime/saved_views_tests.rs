//! Regular views are still there after a restart.
use super::*;
use std::path::Path;

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("open")
}

fn ok(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// The values of a row in the order of the columns, without the row ids.
fn rows(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result;
    let mut rows: Vec<_> = result
        .records
        .iter()
        .map(|row| {
            let columns = result.columns.iter();
            let cells: Vec<_> = columns.map(|column| (column, row.get(column))).collect();
            format!("{cells:?}")
        })
        .collect();
    rows.sort();
    rows
}

fn with_users(path: &Path) -> RedDBRuntime {
    let runtime = open(path);
    ok(&runtime, "CREATE TABLE users (id INT, name TEXT, n INT)");
    ok(
        &runtime,
        "INSERT INTO users (id, name, n) VALUES (1, 'Ana', 5), (2, 'Bia', 7), (3, 'Caio', 7)",
    );
    ok(&runtime, "CREATE TABLE orders (id INT, user_id INT)");
    ok(
        &runtime,
        "INSERT INTO orders (id, user_id) VALUES (10, 1), (11, 1), (12, 3)",
    );
    runtime
}

#[test]
fn views_give_the_same_rows_after_a_restart() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    let runtime = with_users(&path);
    let bodies = [
        "SELECT * FROM users",
        "SELECT id, name AS who, n * 2 AS twice FROM users WHERE n > 5",
        "SELECT n, COUNT(*) AS c, SUM(id) AS s FROM users GROUP BY n HAVING COUNT(*) > 0",
        "SELECT u.name AS name, o.id AS id FROM users u LEFT JOIN orders o ON o.user_id = u.id",
        "SELECT id FROM users WHERE id NOT IN (SELECT user_id FROM orders)",
        "SELECT id FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id)",
        "SELECT q.id FROM (SELECT id FROM users WHERE name LIKE 'B%') q",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY name DESC) AS r FROM users",
        "SELECT DISTINCT n FROM users ORDER BY n LIMIT 1",
        "SELECT id FROM users WHERE name = 'it''s; -- no' OR name IN ('Ana', 'Caio')",
        "SELECT id, CASE WHEN n > 5 THEN 'x' ELSE 'y' END AS c, n / 2.0 AS h FROM users",
        "SELECT id FROM users UNION ALL SELECT id FROM orders",
        "SELECT name FROM red.collections WHERE name = 'users'",
        "SELECT * FROM red.columns WHERE collection = 'users'",
        // A view that reads another one.
        "SELECT COUNT(*) AS c FROM v0",
    ];
    for (index, body) in bodies.iter().enumerate() {
        ok(&runtime, &format!("CREATE VIEW v{index} AS {body}"));
    }
    ok(
        &runtime,
        "create view \"Quoted name\" as select id from users -- all",
    );
    ok(
        &runtime,
        "WITHIN TENANT 'acme' CREATE VIEW scoped AS SELECT id FROM users",
    );
    let names = (0..bodies.len()).map(|index| format!("v{index}"));
    let names: Vec<_> = names
        .chain(["\"Quoted name\"".to_string(), "scoped".to_string()])
        .collect();
    let answers = |runtime: &RedDBRuntime| -> Vec<_> {
        names
            .iter()
            .map(|name| rows(runtime, &format!("SELECT * FROM {name}")))
            .collect()
    };
    let before = answers(&runtime);
    assert!(before.iter().all(|rows| !rows.is_empty()), "{before:?}");

    // The files as they are now, without a clean stop.
    let killed = directory.path().join("killed");
    std::fs::create_dir(&killed).expect("folder");
    for file in std::fs::read_dir(directory.path()).expect("files") {
        let file = file.expect("file");
        if file.file_type().expect("type").is_file() {
            std::fs::copy(file.path(), killed.join(file.file_name())).expect("copy");
        }
    }
    assert_eq!(answers(&open(&killed.join("data.rdb"))), before);

    drop(runtime);
    assert_eq!(answers(&open(&path)), before);
}

#[test]
fn the_newest_definition_of_a_name_comes_back() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    let runtime = with_users(&path);
    for sql in [
        "CREATE VIEW replaced AS SELECT id FROM users",
        "CREATE OR REPLACE VIEW replaced AS SELECT id FROM users WHERE id = 2",
        "CREATE VIEW IF NOT EXISTS replaced AS SELECT id FROM users WHERE id = 3",
        "CREATE VIEW dropped AS SELECT id FROM users",
        "DROP VIEW dropped",
        "CREATE VIEW stored AS SELECT id FROM users WHERE id = 1",
        "CREATE OR REPLACE MATERIALIZED VIEW stored AS SELECT id FROM users",
        "REFRESH MATERIALIZED VIEW stored",
        "CREATE MATERIALIZED VIEW live AS SELECT id FROM users",
        "REFRESH MATERIALIZED VIEW live",
        "CREATE OR REPLACE VIEW live AS SELECT id FROM users WHERE id = 3",
    ] {
        ok(&runtime, sql);
    }
    let check = |runtime: &RedDBRuntime| {
        let ids = |view: &str| rows(runtime, &format!("SELECT id FROM {view}"));
        let of = |id: u8| rows(runtime, &format!("SELECT id FROM users WHERE id = {id}"));
        assert_eq!(ids("replaced"), of(2));
        assert_eq!(ids("live"), of(3));
        assert_eq!(ids("stored").len(), 3);
        assert!(runtime.execute_query("SELECT id FROM dropped").is_err());
    };
    check(&runtime);
    drop(runtime);
    let runtime = open(&path);
    check(&runtime);
    ok(
        &runtime,
        "INSERT INTO users (id, name, n) VALUES (4, 'Davi', 1)",
    );
    assert_eq!(rows(&runtime, "SELECT id FROM stored").len(), 3);
    ok(&runtime, "DROP MATERIALIZED VIEW stored");
    drop(runtime);
    // Not the regular view that had this name before.
    let runtime = open(&path);
    assert!(runtime.execute_query("SELECT id FROM stored").is_err());
}

#[test]
fn a_table_wins_over_a_saved_view_of_its_name() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    let runtime = with_users(&path);
    ok(&runtime, "CREATE VIEW taken AS SELECT id FROM users");
    ok(&runtime, "CREATE VIEW other AS SELECT id FROM users");
    // An older version has no views after its start.
    runtime.inner.views.write().clear();
    runtime.invalidate_plan_cache();
    ok(&runtime, "CREATE TABLE taken (id INT, note TEXT)");
    ok(&runtime, "INSERT INTO taken (id, note) VALUES (99, 'row')");
    drop(runtime);

    let runtime = open(&path);
    let table = rows(&runtime, "SELECT id, note FROM taken");
    assert_eq!(table.len(), 1);
    assert!(
        table[0].contains("99") && table[0].contains("row"),
        "{table:?}"
    );
    assert_eq!(rows(&runtime, "SELECT id FROM other").len(), 3);
    ok(
        &runtime,
        "INSERT INTO taken (id, note) VALUES (100, 'more')",
    );
    assert_eq!(rows(&runtime, "SELECT id FROM taken").len(), 2);
    let error = runtime
        .execute_query("CREATE OR REPLACE VIEW taken AS SELECT id FROM users")
        .expect_err("the name belongs to the table");
    assert!(error.to_string().contains("already exists"), "{error}");
}

#[test]
fn a_view_that_cannot_be_used_does_not_stop_the_start() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    let runtime = with_users(&path);
    ok(&runtime, "CREATE VIEW fine AS SELECT id FROM users");
    ok(&runtime, "CREATE VIEW broken AS SELECT id FROM orders");
    ok(&runtime, "DROP TABLE orders");
    drop(runtime);

    let runtime = open(&path);
    assert_eq!(rows(&runtime, "SELECT id FROM fine").len(), 3);
    assert!(runtime.execute_query("SELECT id FROM broken").is_err());
    ok(&runtime, "CREATE TABLE orders (id INT, user_id INT)");
    ok(&runtime, "INSERT INTO orders (id, user_id) VALUES (1, 1)");
    assert_eq!(rows(&runtime, "SELECT id FROM broken").len(), 1);

    let store = runtime.db().store();
    let saved = store.try_get_storage_metadata("views.v1").expect("saved");
    let Some(Value::Text(saved)) = saved else {
        panic!("{saved:?}");
    };
    let save = |text: String| {
        store
            .try_set_storage_metadata("views.v1", &crate::serde_json::Value::String(text))
            .expect("save");
    };
    save(saved.replace("FROM orders", "FROM FROM"));
    drop((store, runtime));
    let runtime = open(&path);
    assert_eq!(rows(&runtime, "SELECT id FROM fine").len(), 3);
    assert!(runtime.execute_query("SELECT id FROM broken").is_err());
    // It can be made again.
    ok(
        &runtime,
        "CREATE OR REPLACE VIEW broken AS SELECT id FROM users",
    );
    assert_eq!(rows(&runtime, "SELECT id FROM broken").len(), 3);
}

#[test]
fn a_view_with_a_parameter_is_refused() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = with_users(&directory.path().join("data.rdb"));
    let error = runtime
        .execute_query_with_params(
            "CREATE VIEW some AS SELECT id FROM users WHERE id = $1",
            &[Value::Integer(1)],
        )
        .expect_err("the text has no value");
    assert!(error.to_string().contains("parameter"), "{error}");
    assert!(runtime.execute_query("SELECT id FROM some").is_err());
}
