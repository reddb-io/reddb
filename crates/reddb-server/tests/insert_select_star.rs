//! `INSERT INTO ... SELECT *` stores each value in the column that the order of
//! the statement gives it, or it is refused (B-1150).

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const SETUP: &[&str] = &[
    // The columns are not in alphabetical order.
    "CREATE TABLE a (name TEXT, code TEXT, id INTEGER)",
    "INSERT INTO a (name, code, id) VALUES ('ann', 'c1', 1), ('bob', 'c2', 2)",
    "CREATE TABLE other (title TEXT, label TEXT, num INTEGER)",
    "INSERT INTO other (title, label, num) VALUES ('sun', 'c3', 3)",
    "CREATE TABLE b (x TEXT, y TEXT, z INTEGER)",
];
const BOTH: [&str; 2] = ["ann|c1|1", "bob|c2|2"];

fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in SETUP {
        run(&runtime, sql);
    }
    runtime
}

fn run(runtime: &RedDBRuntime, sql: &str) -> u64 {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .affected_rows
}

fn refused(runtime: &RedDBRuntime, sql: &str) -> String {
    match runtime.execute_query(sql) {
        Ok(_) => panic!("{sql} must be refused"),
        Err(error) => error.to_string(),
    }
}

fn rows(runtime: &RedDBRuntime, table: &str, columns: &[&str]) -> Vec<String> {
    let sql = format!("SELECT {} FROM {table}", columns.join(", "));
    let result = runtime.execute_query(&sql).expect(&sql).result;
    let mut rows: Vec<String> = result
        .records
        .iter()
        .map(|record| {
            let values = columns.iter().map(|column| match record.get(column) {
                None | Some(Value::Null) => "null".to_owned(),
                Some(Value::Text(text)) => text.to_string(),
                Some(value) => value.to_string(),
            });
            values.collect::<Vec<_>>().join("|")
        })
        .collect();
    rows.sort();
    rows
}

/// Runs the statement, reads the target `b` and empties it again.
fn stored(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
    let affected = run(runtime, sql);
    let stored = rows(runtime, "b", &["x", "y", "z"]);
    assert_eq!(affected, stored.len() as u64, "{sql}");
    run(runtime, "DELETE FROM b");
    stored
}

#[test]
fn a_table_gives_its_declared_columns_in_their_order() {
    let runtime = runtime();
    for sql in [
        "INSERT INTO b SELECT * FROM a",
        "INSERT INTO b (x, y, z) SELECT * FROM a",
        "INSERT INTO b SELECT * FROM a ORDER BY id DESC",
        "INSERT INTO b SELECT DISTINCT * FROM a",
        "INSERT INTO b SELECT * FROM a WHERE id < 10 LIMIT 5",
    ] {
        assert_eq!(stored(&runtime, sql), BOTH, "{sql}");
    }
    assert_eq!(
        stored(
            &runtime,
            "INSERT INTO b (y, x, z) SELECT * FROM a WHERE id = 1"
        ),
        ["c1|ann|1"]
    );
}

#[test]
fn a_target_as_wide_as_the_system_fields_gets_none_of_them() {
    let runtime = runtime();
    let columns: Vec<String> = (1..=14).map(|number| format!("c{number}")).collect();
    let list = columns.join(" TEXT, ");
    run(&runtime, &format!("CREATE TABLE wide ({list} TEXT)"));
    run(&runtime, "INSERT INTO wide SELECT * FROM other");
    assert_eq!(rows(&runtime, "wide", &["c1", "c2", "c4"]), ["sun|c3|null"]);
}

#[test]
fn a_select_in_from_a_with_and_a_view_give_their_own_columns() {
    let runtime = runtime();
    run(
        &runtime,
        "CREATE VIEW listed AS SELECT name, code, id FROM a",
    );
    run(&runtime, "CREATE VIEW every AS SELECT * FROM a");
    for sql in [
        "INSERT INTO b SELECT * FROM (SELECT name, code, id FROM a) q",
        "INSERT INTO b SELECT * FROM (SELECT * FROM a) q",
        "INSERT INTO b SELECT * FROM (SELECT * FROM (SELECT * FROM a) p) q",
        "WITH q AS (SELECT name, code, id FROM a) INSERT INTO b SELECT * FROM q",
        "INSERT INTO b SELECT * FROM listed",
        "INSERT INTO b SELECT * FROM every",
        "INSERT INTO b SELECT * FROM every WHERE id > 0",
    ] {
        assert_eq!(stored(&runtime, sql), BOTH, "{sql}");
    }
}

/// Two texts change places without any error if the order is lost.
#[test]
fn computed_columns_keep_their_places() {
    let runtime = runtime();
    for sql in [
        "INSERT INTO b (x, y) SELECT * FROM (SELECT name AS zz, UPPER(name) AS aa FROM a) q",
        "INSERT INTO b (x, y) SELECT * FROM (SELECT name, UPPER(name) FROM a) q",
        "INSERT INTO b (x, y) SELECT * FROM (SELECT a.name, UPPER(a.name) AS big FROM a) q",
    ] {
        assert_eq!(
            stored(&runtime, sql),
            ["ann|ANN|null", "bob|BOB|null"],
            "{sql}"
        );
    }
    // Each name now stands for the other column.
    assert_eq!(
        stored(
            &runtime,
            "INSERT INTO b (x, y) SELECT * FROM (SELECT code AS name, name AS code FROM a) q",
        ),
        ["c1|ann|null", "c2|bob|null"]
    );
    assert_eq!(
        stored(
            &runtime,
            "INSERT INTO b (x, z) SELECT * FROM (SELECT name, COUNT(*) AS c FROM a GROUP BY name) q",
        ),
        ["ann|null|1", "bob|null|1"]
    );
}

#[test]
fn a_union_needs_the_names_of_the_columns() {
    let runtime = runtime();
    assert_eq!(
        stored(
            &runtime,
            "INSERT INTO b SELECT name, code, id FROM a UNION ALL SELECT title, label, num FROM other",
        ),
        ["ann|c1|1", "bob|c2|2", "sun|c3|3"]
    );
    for sql in [
        "INSERT INTO b SELECT * FROM a UNION ALL SELECT * FROM a",
        "INSERT INTO b SELECT * FROM (SELECT * FROM a UNION ALL SELECT * FROM a) q",
    ] {
        let error = refused(&runtime, sql);
        assert!(error.contains("name the columns"), "{sql}: {error}");
    }
}

/// A row can have fields that the table does not declare. `*` has no place for
/// them, and their values must not disappear.
#[test]
fn a_value_without_a_declared_column_is_refused_by_name() {
    let runtime = runtime();
    for (field, value) in [
        ("extra", "'more'"),
        ("kind", "'mine'"),
        ("tenant", "'mine'"),
        ("created_at", "5"),
    ] {
        run(
            &runtime,
            &format!("INSERT INTO a (name, id, {field}) VALUES ('cid', 3, {value})"),
        );
        for sql in [
            "INSERT INTO b SELECT * FROM a",
            "INSERT INTO b SELECT * FROM (SELECT * FROM a) q",
        ] {
            let error = refused(&runtime, sql);
            let expected = format!(
                "column \"{field}\" is not declared in \"a\"; name the columns in the SELECT"
            );
            assert!(error.contains(&expected), "{sql}: {error}");
        }
        assert!(rows(&runtime, "b", &["x", "y", "z"]).is_empty());
        // Only the rows that are copied count, and names always work.
        for sql in [
            "INSERT INTO b SELECT * FROM a WHERE id < 3",
            "INSERT INTO b SELECT name, code, id FROM a WHERE id < 3",
            "INSERT INTO b SELECT * FROM (SELECT name, code, id FROM a) q WHERE id < 3",
        ] {
            assert_eq!(stored(&runtime, sql), BOTH, "{field}: {sql}");
        }
        let named = "INSERT INTO b SELECT * FROM (SELECT name, code, id FROM a) q";
        assert_eq!(stored(&runtime, named).len(), 3, "{field}");
        run(&runtime, "DELETE FROM a WHERE id = 3");
    }
}

#[test]
fn a_table_with_timestamps_and_changed_rows_can_be_copied() {
    let runtime = runtime();
    run(
        &runtime,
        "CREATE TABLE timed (name TEXT, code TEXT, id INTEGER) WITH timestamps = true",
    );
    run(
        &runtime,
        "INSERT INTO timed (name, code, id) VALUES ('ann', 'old', 1), ('bob', 'c2', 2)",
    );
    run(&runtime, "UPDATE timed SET code = 'c1' WHERE id = 1");
    run(&runtime, "UPDATE a SET code = 'c1' WHERE id = 1");
    for sql in [
        "INSERT INTO b SELECT * FROM timed",
        "INSERT INTO b SELECT * FROM a",
    ] {
        assert_eq!(stored(&runtime, sql), BOTH, "{sql}");
    }
    // The target fills its own times, also when a column comes after them.
    run(
        &runtime,
        "CREATE TABLE copied (name TEXT, code TEXT, id INTEGER) WITH timestamps = true",
    );
    for table in ["timed", "copied"] {
        run(
            &runtime,
            &format!("ALTER TABLE {table} ADD COLUMN later TEXT"),
        );
    }
    run(&runtime, "UPDATE timed SET later = 'now' WHERE id = 2");
    run(&runtime, "INSERT INTO copied SELECT * FROM timed");
    assert_eq!(
        rows(&runtime, "copied", &["name", "code", "id", "later"]),
        ["ann|c1|1|null", "bob|c2|2|now"]
    );
}

#[test]
fn a_column_that_the_source_does_not_have_gets_its_default() {
    let runtime = runtime();
    run(
        &runtime,
        "CREATE TABLE longer (name TEXT, code TEXT, id INTEGER, size INTEGER DEFAULT 7, note TEXT)",
    );
    run(&runtime, "INSERT INTO longer SELECT * FROM a");
    assert_eq!(
        rows(&runtime, "longer", &["name", "code", "id", "size", "note"]),
        ["ann|c1|1|7|null", "bob|c2|2|7|null"]
    );
}

#[test]
fn a_column_without_a_value_in_a_row_stays_empty() {
    let runtime = runtime();
    run(&runtime, "INSERT INTO a (name, id) VALUES ('cid', 3)");
    run(&runtime, "ALTER TABLE a ADD COLUMN later TEXT");
    run(&runtime, "ALTER TABLE b ADD COLUMN w TEXT");
    run(&runtime, "INSERT INTO b SELECT * FROM a");
    assert_eq!(
        rows(&runtime, "b", &["x", "y", "z", "w"]),
        ["ann|c1|1|null", "bob|c2|2|null", "cid|null|3|null"]
    );
}

#[test]
fn another_number_of_columns_is_refused() {
    let runtime = runtime();
    run(&runtime, "CREATE TABLE narrow (x TEXT, y TEXT)");
    for sql in [
        "INSERT INTO narrow SELECT * FROM a",
        "INSERT INTO b (x, y) SELECT * FROM a",
        "INSERT INTO narrow SELECT * FROM a WHERE id > 99",
    ] {
        let error = refused(&runtime, sql);
        assert!(
            error.contains("INSERT column count (2) does not match SELECT column count (3)"),
            "{sql}: {error}"
        );
    }
    assert!(rows(&runtime, "narrow", &["x", "y"]).is_empty());
}

#[test]
fn a_source_without_rows_inserts_nothing() {
    let runtime = runtime();
    for sql in [
        "INSERT INTO b SELECT * FROM a WHERE id > 99",
        "INSERT INTO b (x, y, z) SELECT * FROM a WHERE id > 99",
        "INSERT INTO b SELECT * FROM (SELECT name, code, id FROM a) q WHERE id > 99",
    ] {
        assert!(stored(&runtime, sql).is_empty(), "{sql}");
    }
}

#[test]
fn a_source_without_a_known_order_is_refused() {
    let runtime = runtime();
    run(&runtime, "CREATE DOCUMENT papers");
    let papers = "INSERT INTO b SELECT * FROM papers";
    let empty = refused(&runtime, papers);
    assert!(empty.contains("name the columns"), "{empty}");
    run(
        &runtime,
        r#"INSERT INTO papers DOCUMENT VALUES ({"name": "ann", "code": "c1", "id": 1})"#,
    );
    for sql in [
        papers,
        "INSERT INTO b (x, y, z) SELECT * FROM papers",
        "INSERT INTO b SELECT * FROM (SELECT * FROM papers) q",
        "INSERT INTO b SELECT * FROM a JOIN other ON a.id = other.num",
        "INSERT INTO b SELECT * FROM (SELECT * FROM a JOIN other ON a.id = other.num) q",
    ] {
        let error = refused(&runtime, sql);
        assert!(error.contains("name the columns"), "{sql}: {error}");
    }
    assert!(rows(&runtime, "b", &["x", "y", "z"]).is_empty());
    // The way that the message names.
    assert_eq!(
        stored(&runtime, "INSERT INTO b SELECT name, code, id FROM papers"),
        ["ann|c1|1"]
    );
}
