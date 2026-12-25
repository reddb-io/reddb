//! `_entity_id` in a condition is the row ID in every statement, unless the
//! table has a column or a field with this name.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime(statements: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

fn changed(runtime: &RedDBRuntime, sql: &str) -> u64 {
    let answer = runtime.execute_query(sql);
    answer
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .affected_rows
}

/// The values of `column`, in order.
fn column(runtime: &RedDBRuntime, sql: &str, column: &str) -> Vec<String> {
    let answer = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut values: Vec<_> = answer
        .result
        .records
        .iter()
        .map(|record| match record.get(column) {
            Some(Value::Text(text)) => text.to_string(),
            other => format!("{other:?}"),
        })
        .collect();
    values.sort();
    values
}

fn row_id(runtime: &RedDBRuntime, table: &str, name: &str) -> u64 {
    let sql = format!("SELECT rid FROM {table} WHERE name = '{name}'");
    let answer = runtime.execute_query(&sql).expect(&sql);
    match answer.result.records[0].get("rid") {
        Some(Value::UnsignedInteger(rid)) => *rid,
        Some(Value::Integer(rid)) => *rid as u64,
        other => panic!("{sql}: {other:?}"),
    }
}

const TABLE: [&str; 2] = [
    "CREATE TABLE t (name TEXT, v TEXT)",
    "INSERT INTO t (name, v) VALUES ('a', 'old'), ('b', 'old'), ('c', 'old')",
];
const DOCUMENTS: [&str; 4] = [
    "CREATE DOCUMENT t",
    r#"INSERT INTO t DOCUMENT VALUES ({"name": "a", "v": "old"})"#,
    r#"INSERT INTO t DOCUMENT VALUES ({"name": "b", "v": "old"})"#,
    r#"INSERT INTO t DOCUMENT VALUES ({"name": "c", "v": "old"})"#,
];

#[test]
fn a_write_changes_the_rows_that_a_select_finds() {
    for statements in [&TABLE[..], &DOCUMENTS[..]] {
        // `{b}` and `{c}` are the row IDs of the second and the third row.
        for (condition, names) in [
            ("_entity_id = {b}", "b"),
            ("t._entity_id = {b}", "b"),
            ("{b} = _entity_id", "b"),
            ("_entity_id = {b} AND v = 'old'", "b"),
            ("_entity_id = {b} AND v = 'other'", ""),
            ("_entity_id = {b} OR name = 'a'", "a b"),
            ("_entity_id IN ({b}, {c})", "b c"),
            ("_entity_id > {b}", "c"),
            ("NOT (_entity_id = {b})", "a c"),
            ("_entity_id IS NULL", ""),
            ("_entity_id = 1000000", ""),
            ("_entity_id IN (SELECT rid FROM t WHERE name = 'c')", "c"),
        ] {
            let runtime = runtime(statements);
            let (b, c) = (row_id(&runtime, "t", "b"), row_id(&runtime, "t", "c"));
            let condition = condition
                .replace("{b}", &b.to_string())
                .replace("{c}", &c.to_string());
            let expected: Vec<_> = names.split_whitespace().map(str::to_string).collect();
            let what = format!("{}: {condition}", statements[0]);

            let select = format!("SELECT name FROM t WHERE {condition}");
            assert_eq!(column(&runtime, &select, "name"), expected, "{what}");

            let update = format!("UPDATE t SET v = 'new' WHERE {condition}");
            assert_eq!(changed(&runtime, &update), expected.len() as u64, "{what}");
            let new = column(&runtime, "SELECT name FROM t WHERE v = 'new'", "name");
            assert_eq!(new, expected, "{what}");
        }
        let runtime = runtime(statements);
        let b = row_id(&runtime, "t", "b");
        let delete = format!("DELETE FROM t WHERE _entity_id = {b}");
        assert_eq!(changed(&runtime, &delete), 1, "{delete}");
        let left = column(&runtime, "SELECT name FROM t", "name");
        assert_eq!(left, ["a", "c"], "{delete}");
    }
}

#[test]
fn a_parameter_is_a_row_id_too() {
    let runtime = runtime(&TABLE);
    let b = row_id(&runtime, "t", "b") as i64;
    for sql in [
        "UPDATE t SET v = 'new' WHERE _entity_id = $1",
        "DELETE FROM t WHERE _entity_id = $1",
    ] {
        let answer = runtime.execute_query_with_params(sql, &[Value::Integer(b)]);
        assert_eq!(answer.expect(sql).affected_rows, 1, "{sql}");
    }
    assert_eq!(
        column(&runtime, "SELECT name FROM t WHERE v = 'old'", "name"),
        ["a", "c"]
    );
}

/// The row whose ID is the number must stay as it is.
#[test]
fn a_column_or_a_field_with_this_name_keeps_its_meaning() {
    for (create, insert) in [
        (
            "CREATE TABLE t (name TEXT, _entity_id INT)",
            "INSERT INTO t (name, _entity_id) VALUES ('{name}', {number})",
        ),
        (
            "CREATE TABLE t (name TEXT)",
            "INSERT INTO t (name, _entity_id) VALUES ('{name}', {number})",
        ),
        (
            "CREATE DOCUMENT t",
            r#"INSERT INTO t DOCUMENT VALUES ({"name": "{name}", "_entity_id": {number}})"#,
        ),
    ] {
        let runtime = runtime(&[create]);
        let insert = |name: &str, number: u64| {
            let sql = insert
                .replace("{name}", name)
                .replace("{number}", &number.to_string());
            assert_eq!(changed(&runtime, &sql), 1, "{sql}");
        };
        insert("first", 5);
        let first = row_id(&runtime, "t", "first");
        insert("second", first);
        // The limit keeps a document away from the short way for a row ID.
        let select = format!("SELECT name FROM t WHERE _entity_id = {first} LIMIT 9");
        assert_eq!(column(&runtime, &select, "name"), ["second"], "{create}");
        let update = format!("UPDATE t SET name = 'found' WHERE _entity_id = {first}");
        assert_eq!(changed(&runtime, &update), 1, "{create}");
        let names = column(&runtime, "SELECT name FROM t", "name");
        assert_eq!(names, ["first", "found"], "{create}");
        let delete = format!("DELETE FROM t WHERE _entity_id = {first}");
        assert_eq!(changed(&runtime, &delete), 1, "{create}");
        let names = column(&runtime, "SELECT name FROM t", "name");
        assert_eq!(names, ["first"], "{create}");
    }
    let runtime = runtime(&[
        "CREATE TABLE t (name TEXT, _entity_id INT)",
        "INSERT INTO t (name, _entity_id) VALUES ('a', 5)",
    ]);
    for sql in [
        "SELECT * FROM t WHERE _entity_id = 5",
        "SELECT name FROM t WHERE _entity_id = 5",
    ] {
        assert_eq!(column(&runtime, sql, "name"), ["a"], "{sql}");
    }
}
