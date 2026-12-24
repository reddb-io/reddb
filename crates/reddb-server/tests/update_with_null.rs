//! An expression with a `NULL` operand is `NULL`. An `UPDATE` stores that, and
//! doesn't fail for the other rows (B-731).

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const NUMERIC: &[&str] = &[
    "a + 1",
    "a - 1",
    "1 - a",
    "a * 2",
    "a / 2",
    "a % 2",
    "-a",
    "a + b",
    "(a + 1) * 2 - b",
    "ABS(a)",
    "ABS(a + 1)",
    "CAST(a AS TEXT)",
    "CAST(a AS TEXT) || 'x'",
    "COALESCE(CAST(a AS TEXT), 'none')",
    "CONCAT(CAST(a AS TEXT), 'x')",
    "a + NULL",
    "CASE WHEN id > 0 THEN a + 1 ELSE 0 END",
    "COALESCE(a, 0) + 1",
    "a",
];
const TEXT: &[&str] = &[
    "s || 'x'",
    "'x' || s",
    "UPPER(s)",
    "LENGTH(s)",
    "s || s",
    "CONCAT(s, 'x')",
];

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime")
}

fn run(runtime: &RedDBRuntime, sql: &str) -> Vec<(Value, Value)> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut rows: Vec<_> = result
        .result
        .records
        .iter()
        .map(|row| {
            let value = |name| row.get(name).cloned().unwrap_or(Value::Null);
            (value("id"), value("v"))
        })
        .collect();
    rows.sort_by_key(|(id, _)| format!("{id:?}"));
    rows
}

/// Without quotes: the table keeps every result in a `TEXT` column.
fn text(rows: &[(Value, Value)]) -> Vec<String> {
    let line = |(id, v): &(Value, Value)| format!("{id} {v}").replace("'", "");
    rows.iter().map(line).collect()
}

/// Row 1 has every value, row 2 has `NULL`, and row 3 lacks the fields where a
/// collection allows that.
fn fill(runtime: &RedDBRuntime, kind: &str) {
    let sql: &[&str] = match kind {
        "table" => &[
            "CREATE TABLE t (id INT, a INT, b INT, s TEXT, v TEXT)",
            "INSERT INTO t (id, a, b, s) VALUES (1, 7, 2, 'one'), (2, NULL, 2, NULL)",
            "INSERT INTO t (id) VALUES (3)",
        ],
        "open table" => &[
            "CREATE TABLE t (id INT)",
            "ALTER TABLE t SET FLEXIBLE = true",
            "INSERT INTO t (id, a, b, s) VALUES (1, 7, 2, 'one'), (2, NULL, 2, NULL)",
            "INSERT INTO t (id) VALUES (3)",
        ],
        _ => &[
            "CREATE DOCUMENT t",
            "INSERT INTO t DOCUMENT VALUES ({\"id\": 1, \"a\": 7, \"b\": 2, \"s\": \"one\"})",
            "INSERT INTO t DOCUMENT VALUES ({\"id\": 2, \"a\": null, \"b\": 2, \"s\": null})",
            "INSERT INTO t DOCUMENT VALUES ({\"id\": 3})",
        ],
    };
    for sql in sql {
        run(runtime, sql);
    }
}

#[test]
fn an_update_stores_what_a_select_shows() {
    for kind in ["table", "open table", "documents"] {
        for expr in NUMERIC.iter().chain(TEXT) {
            let runtime = runtime();
            fill(&runtime, kind);
            let shown = run(&runtime, &format!("SELECT id, {expr} AS v FROM t"));
            let case = format!("{kind}, {expr}");
            assert_eq!(shown.len(), 3, "{case}");
            let null = expr.contains("NULL");
            assert_eq!(shown[0].1.is_null(), null, "{case}: {shown:?}");
            let returned = run(
                &runtime,
                &format!("UPDATE t SET v = {expr} RETURNING id, v"),
            );
            let stored = run(&runtime, "SELECT id, v FROM t");
            assert_eq!(text(&stored), text(&shown), "{case}");
            assert_eq!(text(&returned), text(&shown), "{case}");
            for (id, value) in &stored[1..] {
                // `CONCAT` leaves out what is `NULL`.
                let null = !expr.contains("COALESCE") && !expr.contains("CONCAT(");
                assert_eq!(value.is_null(), null, "{case}, row {id}: {value:?}");
            }
        }
    }
}

#[test]
fn a_cast_of_null_is_null_and_not_the_text() {
    let runtime = runtime();
    fill(&runtime, "table");
    for (expr, one, missing) in [
        ("CAST(a AS TEXT)", "7", "NULL"),
        ("CAST(a AS FLOAT)", "7", "NULL"),
        ("COALESCE(CAST(a AS TEXT), 'none')", "7", "none"),
        ("CAST(a AS TEXT) || 'x'", "7x", "NULL"),
        ("'x' || CAST(a AS TEXT)", "x7", "NULL"),
        ("COALESCE('x' || CAST(a AS TEXT), 'none')", "x7", "none"),
        ("CONCAT(CAST(a AS TEXT), 'x')", "7x", "x"),
        (
            "CASE WHEN CAST(a AS TEXT) IS NULL THEN 1 ELSE 0 END",
            "0",
            "1",
        ),
    ] {
        let sql = format!("SELECT id, {expr} AS v FROM t");
        let expected = [
            format!("1 {one}"),
            format!("2 {missing}"),
            format!("3 {missing}"),
        ];
        assert_eq!(text(&run(&runtime, &sql)), expected, "{sql}");
    }
}

#[test]
fn insert_select_and_on_conflict_store_null_too() {
    let runtime = runtime();
    fill(&runtime, "table");
    for sql in [
        "CREATE TABLE results (id INT PRIMARY KEY, v INT)",
        "INSERT INTO results (id, v) SELECT id, a + 1 FROM t",
    ] {
        run(&runtime, sql);
    }
    let all = "SELECT id, v FROM results";
    assert_eq!(text(&run(&runtime, all)), ["1 8", "2 NULL", "3 NULL"]);
    run(
        &runtime,
        "INSERT INTO results (id, v) VALUES (2, 5) ON CONFLICT (id) DO UPDATE SET v = v + excluded.v",
    );
    run(
        &runtime,
        "INSERT INTO results (id, v) VALUES (1, NULL) ON CONFLICT (id) DO UPDATE SET v = v + excluded.v",
    );
    assert_eq!(text(&run(&runtime, all)), ["1 NULL", "2 NULL", "3 NULL"]);
}

/// Everything else without a value is still an error, and changes no row.
#[test]
fn other_errors_and_not_null_still_refuse_the_update() {
    let runtime = runtime();
    for sql in [
        "CREATE TABLE t (id INT, a INT, s TEXT, must INT NOT NULL)",
        "INSERT INTO t (id, a, s, must) VALUES (1, 7, 'one', 1), (2, NULL, NULL, 1)",
    ] {
        run(&runtime, sql);
    }
    let plain = runtime
        .execute_query("UPDATE t SET must = NULL WHERE id = 2")
        .expect_err("NOT NULL")
        .to_string();
    for (set, expected) in [
        ("must = a + 1", plain.as_str()),
        ("a = a / 0", ""),
        ("a = s + 1", ""),
        ("a = mising + 1", "mising"),
        ("a = a + mising", "mising"),
        ("a = mising", "mising"),
        ("a = NO_SUCH_FUNCTION(a)", ""),
    ] {
        let sql = format!("UPDATE t SET {set}");
        let error = match runtime.execute_query(&sql) {
            Ok(_) => panic!(
                "{sql} was accepted: {:?}",
                run(&runtime, "SELECT id, a AS v FROM t")
            ),
            Err(error) => error.to_string(),
        };
        assert!(error.contains(expected), "{sql}: {error}");
        let rows = text(&run(&runtime, "SELECT id, a AS v FROM t"));
        assert_eq!(rows, ["1 7", "2 NULL"], "{sql}");
    }
}

#[test]
fn a_short_assignment_says_what_to_write_for_null() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for sql in [
        "CREATE TABLE t (id INTEGER, a INTEGER)",
        "INSERT INTO t (id, a) VALUES (1, 7), (2, NULL)",
    ] {
        run(&runtime, sql);
    }
    let error = runtime
        .execute_query("UPDATE t SET a -= 1")
        .expect_err("NULL")
        .to_string();
    assert!(error.contains("a = COALESCE(a, 0) - ..."), "{error}");
    run(&runtime, "UPDATE t SET a = COALESCE(a, 0) - 1");
    let rows = text(&run(&runtime, "SELECT id, a AS v FROM t"));
    assert_eq!(rows, ["1 6", "2 -1"]);
}
