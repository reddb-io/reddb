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

/// `runtime` with a table to join: two rows for the id 3 and none for 4.
fn runtime_with_orders() -> RedDBRuntime {
    let runtime = runtime();
    for sql in [
        "CREATE TABLE o (oid INT, w INT)",
        "INSERT INTO o (oid, w) VALUES (1, 5), (2, 9), (3, 1), (3, 7)",
        "CREATE TABLE stored (id INT, r INT)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

/// They were NULL in every row, without an error (B-885).
#[test]
fn a_join_refuses_a_window_function_in_its_select_list() {
    let runtime = runtime_with_orders();
    let numbered = "SELECT t.id AS id, ROW_NUMBER() OVER (ORDER BY o.w) AS r \
                    FROM t JOIN o ON o.oid = t.id";
    runtime
        .execute_query(&format!("CREATE VIEW numbered AS {numbered}"))
        .expect("view");
    for sql in [
        numbered.to_string(),
        "SELECT t.id, SUM(o.w) OVER (PARTITION BY t.shop) AS r FROM t LEFT JOIN o ON o.oid = t.id"
            .into(),
        "SELECT t.id, ROW_NUMBER() OVER (ORDER BY o.w) + 1 AS r FROM t JOIN o ON o.oid = t.id"
            .into(),
        "SELECT t.id, CASE WHEN RANK() OVER (ORDER BY o.w) = 1 THEN 1 ELSE 0 END AS r \
         FROM t CROSS JOIN o"
            .into(),
        "SELECT t.id, ROW_NUMBER() OVER (ORDER BY o.w) AS r \
         FROM t JOIN o ON o.oid = t.id JOIN v ON v.id = t.id"
            .into(),
        format!("SELECT id, r FROM ({numbered}) q"),
        format!("WITH q AS ({numbered}) SELECT id, r FROM q"),
        format!("SELECT id FROM t WHERE id IN (SELECT r FROM ({numbered}) q)"),
        "SELECT id, r FROM numbered".into(),
        format!("INSERT INTO stored (id, r) {numbered}"),
    ] {
        let error = match runtime.execute_query(&sql) {
            Err(error) => error.to_string(),
            Ok(result) => panic!("{sql}: {:?}", result.result.records),
        };
        assert!(
            error.contains("a window function in the select list of a JOIN"),
            "{sql}: {error}"
        );
    }
    let stored = runtime
        .execute_query("SELECT id, r FROM stored")
        .expect("stored");
    assert!(stored.result.records.is_empty());
}

/// What the error above tells to write, and a window function on one side.
#[test]
fn a_window_function_around_or_inside_a_join_numbers_the_rows() {
    let runtime = runtime_with_orders();
    let join = "SELECT t.id AS id, t.shop AS shop, o.w AS w FROM t JOIN o ON o.oid = t.id";
    let by_weight = "SELECT id, ROW_NUMBER() OVER (ORDER BY w DESC) AS r";
    let by_shop = "SELECT id, ROW_NUMBER() OVER (PARTITION BY shop ORDER BY w) AS r";
    for (sql, expected) in [
        (
            format!("{by_weight} FROM ({join}) AS q"),
            [(1, 3), (2, 1), (3, 2), (3, 4)],
        ),
        (
            format!("WITH q AS ({join}) {by_weight} FROM q"),
            [(1, 3), (2, 1), (3, 2), (3, 4)],
        ),
        (
            format!("{by_shop} FROM ({join}) AS q"),
            [(1, 1), (2, 2), (3, 1), (3, 2)],
        ),
        (
            "SELECT q.id AS id, q.r AS r \
             FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY n) AS r FROM t) q \
             JOIN o ON o.oid = q.id"
                .into(),
            [(1, 4), (2, 3), (3, 2), (3, 2)],
        ),
        (
            "SELECT v.id AS id, v.r AS r FROM o JOIN v ON o.oid = v.id".into(),
            [(1, 4), (2, 3), (3, 2), (3, 2)],
        ),
    ] {
        assert_eq!(sorted(numbered(&runtime, &sql)), expected, "{sql}");
    }
}
