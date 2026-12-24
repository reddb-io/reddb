//! Which rows a window function sees, and which rows the statement returns.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE t (id INT, n INT, kind TEXT, shop TEXT)",
        "INSERT INTO t (id, n, kind, shop) VALUES (1, 40, 'a', 'x'), (2, 30, 'b', 'x'), \
         (3, 20, 'a', 'y'), (4, 10, 'a', 'x')",
        "CREATE VIEW v AS SELECT id, ROW_NUMBER() OVER (ORDER BY n) AS r FROM t",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

/// The columns `id` and `r` of each row.
fn numbered(runtime: &RedDBRuntime, sql: &str) -> Vec<(i64, i64)> {
    let result = runtime.execute_query(sql).expect(sql).result;
    let number = |value: Option<&Value>| match value {
        Some(Value::Integer(value) | Value::BigInt(value)) => *value,
        Some(Value::UnsignedInteger(value)) => i64::try_from(*value).expect("small"),
        other => panic!("{sql}: {other:?}"),
    };
    let rows = result.records.iter();
    rows.map(|row| (number(row.get("id")), number(row.get("r"))))
        .collect()
}

fn sorted(mut rows: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    rows.sort_unstable();
    rows
}

/// The WHERE and the window may use columns that the list leaves out (B-813).
#[test]
fn a_window_query_reads_columns_that_it_does_not_select() {
    let runtime = runtime();
    for (sql, expected) in [
        (
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS r FROM t WHERE kind = 'a'",
            &[(1, 1), (3, 2), (4, 3)][..],
        ),
        (
            "SELECT id, ROW_NUMBER() OVER (ORDER BY n) AS r FROM t WHERE kind <> 'b' AND id > 1",
            &[(3, 2), (4, 1)],
        ),
        (
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY shop ORDER BY n) AS r FROM t WHERE id < 4",
            &[(1, 2), (2, 1), (3, 1)],
        ),
    ] {
        assert_eq!(sorted(numbered(&runtime, sql)), expected, "{sql}");
    }
}

/// LIMIT and OFFSET choose from rows that already have their number (B-815).
#[test]
fn limit_and_offset_come_after_the_window() {
    let runtime = runtime();
    let window = "SELECT id, ROW_NUMBER() OVER (ORDER BY n) AS r FROM t";
    for (sql, expected) in [
        (
            format!("{window} ORDER BY id LIMIT 2"),
            &[(1, 4), (2, 3)][..],
        ),
        (format!("{window} ORDER BY id LIMIT 1 OFFSET 2"), &[(3, 2)]),
        (format!("{window} ORDER BY id OFFSET 3"), &[(4, 1)]),
        (
            format!("{window} WHERE kind = 'a' ORDER BY id LIMIT 2"),
            &[(1, 3), (3, 2)],
        ),
        (format!("{window} ORDER BY r DESC LIMIT 1"), &[(1, 4)]),
        ("SELECT id, r FROM v ORDER BY id LIMIT 1".into(), &[(1, 4)]),
    ] {
        assert_eq!(numbered(&runtime, &sql), expected, "{sql}");
    }
    let all = numbered(&runtime, window);
    for source in [window, "SELECT * FROM v"] {
        for (part, count) in [("LIMIT 2", 2), ("OFFSET 1", 3), ("LIMIT 1 OFFSET 2", 1)] {
            let sql = format!("{source} {part}");
            let rows = numbered(&runtime, &sql);
            assert_eq!(rows.len(), count, "{sql}: {rows:?}");
            assert!(rows.iter().all(|row| all.contains(row)), "{sql}: {rows:?}");
        }
    }
}
