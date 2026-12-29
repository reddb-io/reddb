use super::super::old_index_entries::before_the_change;
use super::*;
use crate::runtime::impl_core::{clear_current_connection_id, set_current_connection_id};
use crate::RedDBOptions;

fn open(path: &std::path::Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime")
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

fn refusal(runtime: &RedDBRuntime, sql: &str) -> String {
    match runtime.execute_query(sql) {
        Ok(_) => panic!("{sql}: accepted"),
        Err(error) => error.to_string(),
    }
}

fn on(runtime: &RedDBRuntime, connection: u64, sql: &str) {
    set_current_connection_id(connection);
    run(runtime, sql);
    clear_current_connection_id();
}

const SET: &str = "ALTER TABLE t ALTER COLUMN n SET NOT NULL";
const DROP: &str = "ALTER TABLE t ALTER COLUMN n DROP NOT NULL";

/// Rows in memory, on disk, and partly on both.
#[test]
fn set_not_null_counts_the_rows_without_a_value() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("rows.rdb");
    let mut runtime = open(&path);
    run(
        &runtime,
        "CREATE TABLE t (id INT PRIMARY KEY, n INT, m INT)",
    );
    run(
        &runtime,
        "INSERT INTO t (id, n, m) VALUES (1, 1, 1), (2, NULL, 1)",
    );
    run(&runtime, "INSERT INTO t (id, m) VALUES (3, 1)");
    for when in ["in memory", "saved", "after a restart"] {
        if when == "saved" {
            runtime.checkpoint().expect("checkpoint");
        }
        if when == "after a restart" {
            drop(runtime);
            runtime = open(&path);
        }
        let error = refusal(&runtime, SET);
        assert!(error.contains("2 rows have no value"), "{when}: {error}");
        // Nothing of the statement stays.
        let both = "ALTER TABLE t ADD COLUMN extra INT, ALTER COLUMN n SET NOT NULL";
        assert!(refusal(&runtime, both).contains("2 rows"), "{when}");
        run(&runtime, "INSERT INTO t (id, m) VALUES (4, 1)");
        assert!(refusal(&runtime, SET).contains("3 rows"), "{when}");
        run(&runtime, "DELETE FROM t WHERE id = 4");
        assert!(refusal(&runtime, SET).contains("2 rows"), "{when}");
        run(&runtime, "ALTER TABLE t ALTER COLUMN m SET NOT NULL");
        run(&runtime, "ALTER TABLE t ALTER COLUMN m DROP NOT NULL");
    }
    let contract = runtime.db().collection_contract("t").expect("contract");
    let mut columns = contract.declared_columns.iter();
    assert!(!columns.any(|column| column.name == "extra"));

    run(&runtime, "UPDATE t SET n = 7 WHERE id = 2");
    let error = refusal(&runtime, SET);
    assert!(error.contains("1 row has no value"), "{error}");
    run(&runtime, "UPDATE t SET n = 7 WHERE n IS NULL");
    run(&runtime, SET);
    refusal(&runtime, "INSERT INTO t (id, m) VALUES (5, 1)");
    refusal(&runtime, "UPDATE t SET n = NULL WHERE id = 1");
    drop(runtime);
    refusal(&open(&path), "INSERT INTO t (id, m) VALUES (5, 1)");
}

#[test]
fn set_not_null_looks_into_documents() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("rows.rdb"));
    run(&runtime, "CREATE DOCUMENT t");
    run(&runtime, "ALTER TABLE t ADD COLUMN n INT");
    run(
        &runtime,
        r#"INSERT INTO t DOCUMENT VALUES ({"id": 1, "n": 1}), ({"id": 2, "n": null}), ({"id": 3})"#,
    );
    let error = refusal(&runtime, SET);
    assert!(error.contains("2 rows"), "{error}");
    run(&runtime, "DELETE FROM t WHERE n IS NULL");
    run(&runtime, SET);
}

#[test]
fn rows_of_open_transactions_count_only_when_they_matter() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("rows.rdb"));
    run(&runtime, "CREATE TABLE t (id INT PRIMARY KEY, n INT)");
    run(&runtime, "INSERT INTO t (id, n) VALUES (1, 1)");
    for (change, end, accepted) in [
        ("INSERT INTO t (id) VALUES (2)", "ROLLBACK", true),
        ("UPDATE t SET n = NULL WHERE id = 1", "ROLLBACK", true),
        ("INSERT INTO t (id) VALUES (3)", "COMMIT", false),
        ("DELETE FROM t WHERE id = 3", "ROLLBACK", false),
        ("DELETE FROM t WHERE id = 3", "COMMIT", true),
    ] {
        on(&runtime, 7, "BEGIN");
        on(&runtime, 7, change);
        let error = refusal(&runtime, SET);
        assert!(error.contains("uncommitted rows"), "{change}: {error}");
        on(&runtime, 7, end);
        if accepted {
            run(&runtime, SET);
            run(&runtime, DROP);
        } else {
            let error = refusal(&runtime, SET);
            assert!(error.contains("1 row has"), "{change}, {end}: {error}");
        }
    }
    // A row with a value stops nobody.
    on(&runtime, 7, "BEGIN");
    on(&runtime, 7, "INSERT INTO t (id, n) VALUES (9, 9)");
    run(&runtime, SET);
    on(&runtime, 7, "COMMIT");
}

#[test]
fn a_new_not_null_column_needs_a_value_for_every_row() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("rows.rdb");
    let mut runtime = open(&path);
    const ADD: &str = "ALTER TABLE t ADD COLUMN n INT NOT NULL";
    let has_column = |runtime: &RedDBRuntime, name: &str| {
        let contract = runtime.db().collection_contract("t").expect("contract");
        let mut columns = contract.declared_columns.iter();
        columns.any(|column| column.name == name)
    };
    run(&runtime, "CREATE TABLE t (id INT)");
    run(&runtime, "ALTER TABLE t ADD COLUMN m INT NOT NULL");
    run(&runtime, "INSERT INTO t (id, m) VALUES (1, 1), (2, 2)");
    for when in ["in memory", "saved", "after a restart"] {
        if when == "saved" {
            runtime.checkpoint().expect("checkpoint");
        }
        if when == "after a restart" {
            drop(runtime);
            runtime = open(&path);
        }
        let error = refusal(&runtime, ADD);
        assert!(error.contains("2 rows have no value"), "{when}: {error}");
        assert!(error.contains("with a DEFAULT"), "{when}: {error}");
        // Nothing of the statement stays.
        let both = "ALTER TABLE t ADD COLUMN extra INT, ADD COLUMN n INT NOT NULL";
        assert!(refusal(&runtime, both).contains("2 rows"), "{when}");
        let key = "ALTER TABLE t ADD COLUMN n INT PRIMARY KEY";
        assert!(refusal(&runtime, key).contains("2 rows"), "{when}");
        for name in ["n", "extra"] {
            assert!(!has_column(&runtime, name), "{when}: {name}");
        }
        // Rules that need no value.
        let name = when.replace(' ', "_");
        run(&runtime, &format!("ALTER TABLE t ADD COLUMN {name} INT"));
        let default = format!("ALTER TABLE t ADD COLUMN {name}_7 INT NOT NULL DEFAULT 7");
        run(&runtime, &default);
        let sql = format!("SELECT id FROM t WHERE {name}_7 = 7");
        let rows = runtime.execute_query(&sql).expect("read").result.records;
        assert_eq!(rows.len(), 2, "{when}");
    }
    run(&runtime, "DELETE FROM t");
    run(&runtime, ADD);
    let insert = "INSERT INTO t (id, m) VALUES (1, 1)";
    assert!(refusal(&runtime, insert).contains("'n'"));

    // Documents can have the field already.
    run(&runtime, "CREATE DOCUMENT d");
    run(
        &runtime,
        r#"INSERT INTO d DOCUMENT VALUES ({"id": 1, "n": 1}), ({"id": 2})"#,
    );
    let add = "ALTER TABLE d ADD COLUMN n INT NOT NULL";
    let error = refusal(&runtime, add);
    assert!(error.contains("1 row has no value"), "{error}");
    run(&runtime, "DELETE FROM d WHERE id = 2");
    run(&runtime, add);
}

/// Older versions let `SET NOT NULL` through. Such a table can still be
/// changed, and its rows can be read.
#[test]
fn a_column_that_already_is_not_null_stays() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("rows.rdb"));
    run(&runtime, "CREATE TABLE t (id INT PRIMARY KEY, n INT)");
    run(&runtime, "INSERT INTO t (id) VALUES (1)");
    before_the_change(|| run(&runtime, SET));
    run(&runtime, SET);
    run(&runtime, "ALTER TABLE t ADD COLUMN m INT");
    let rows = runtime.execute_query("SELECT id FROM t").expect("read");
    assert_eq!(rows.result.records.len(), 1);
    run(&runtime, DROP);
    let error = refusal(&runtime, SET);
    assert!(error.contains("1 row has"), "{error}");
}
