//! Sort keys that the sort can't compute must be an error. Without one, the
//! rows keep their stored order and `LIMIT` picks the wrong ones.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const ROW_NUMBER: &str = "ROW_NUMBER() OVER (ORDER BY n DESC)";

/// `n` is 5, 9, 1, 7, 3 for `id` 1 to 5.
fn runtime() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, g TEXT, n INT)",
        "INSERT INTO t (id, g, n) VALUES (1, 'a', 5), (2, 'b', 9), (3, 'c', 1), (4, 'a', 7), (5, 'b', 3)",
        "CREATE TABLE o (oid INT PRIMARY KEY)",
        "INSERT INTO o (oid) VALUES (1), (2), (3), (4), (5)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

fn ids(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result
        .records
        .iter()
        .map(|row| match row.get("id") {
            Some(Value::Integer(id) | Value::BigInt(id)) => *id,
            other => panic!("{sql}: expected an integer id, found {other:?}"),
        })
        .collect()
}

fn assert_refused(runtime: &RedDBRuntime, sql: &str, reason: &str) {
    match runtime.execute_query(sql) {
        Ok(result) => panic!(
            "{sql}: must be refused, returned {:?}",
            result.result.records
        ),
        Err(error) => {
            let error = error.to_string();
            assert!(
                error.contains("NOT_YET_SUPPORTED") && error.contains(reason),
                "{sql}: {error}"
            );
        }
    }
}

#[test]
fn a_window_function_as_a_sort_key_is_refused() {
    let runtime = runtime();
    for sql in [
        format!("SELECT id FROM t ORDER BY {ROW_NUMBER}"),
        format!("SELECT id FROM t ORDER BY {ROW_NUMBER} LIMIT 1"),
        format!("SELECT id FROM t ORDER BY 0 + {ROW_NUMBER}"),
        format!("SELECT id FROM t ORDER BY g, {ROW_NUMBER}"),
        format!("SELECT DISTINCT id FROM t ORDER BY {ROW_NUMBER}"),
        format!("SELECT id FROM (SELECT id, n FROM t) s ORDER BY {ROW_NUMBER}"),
        format!("WITH c AS (SELECT id, n FROM t) SELECT id FROM c ORDER BY {ROW_NUMBER}"),
        "SELECT t.id FROM t JOIN o ON o.oid = t.id ORDER BY ROW_NUMBER() OVER (ORDER BY t.n DESC)"
            .to_string(),
        "SELECT g, SUM(n) AS s FROM t GROUP BY g ORDER BY ROW_NUMBER() OVER (ORDER BY SUM(n))"
            .to_string(),
    ] {
        assert_refused(&runtime, &sql, "a window function in ORDER BY");
    }
}

#[test]
fn exists_as_a_sort_key_is_refused() {
    let runtime = runtime();
    // Only a SELECT inside a WHERE accepts EXISTS there.
    let first = "SELECT id FROM t ORDER BY CASE WHEN EXISTS (SELECT 1 FROM o WHERE oid = 1) THEN 0 - id ELSE id END LIMIT 1";
    for sql in [
        format!("SELECT id FROM t WHERE id IN ({first})"),
        format!("DELETE FROM t WHERE id IN ({first})"),
    ] {
        assert_refused(&runtime, &sql, "EXISTS in ORDER BY");
    }
    assert_eq!(
        ids(&runtime, "SELECT id FROM t ORDER BY id"),
        [1, 2, 3, 4, 5]
    );
}

#[test]
fn a_select_list_name_inside_a_sort_expression_is_refused() {
    let runtime = runtime();
    for sql in [
        "SELECT id, n - 6 AS m FROM t ORDER BY ABS(m), id".to_string(),
        "SELECT id, n - 6 AS m FROM t ORDER BY m + 0 LIMIT 1".to_string(),
        "SELECT id, n - 6 AS m FROM (SELECT id, n FROM t) s ORDER BY ABS(m), id".to_string(),
        "SELECT DISTINCT id, n - 6 AS m FROM t ORDER BY ABS(m), id".to_string(),
        "SELECT t.id, t.n - 6 AS m FROM t JOIN o ON o.oid = t.id ORDER BY ABS(m), t.id".to_string(),
        format!("SELECT id, {ROW_NUMBER} AS m FROM t ORDER BY m + 0"),
    ] {
        assert_refused(&runtime, &sql, "'m' from the select list");
    }
}

#[test]
fn a_refused_subquery_deletes_nothing() {
    let runtime = runtime();
    for inner in [
        format!("SELECT id FROM t ORDER BY {ROW_NUMBER} LIMIT 1"),
        "SELECT q.id FROM (SELECT id, n - 6 AS m FROM t ORDER BY ABS(m) LIMIT 1) q".to_string(),
    ] {
        let sql = format!("DELETE FROM t WHERE id IN ({inner})");
        assert_refused(&runtime, &sql, "ORDER BY");
    }
    assert_eq!(
        ids(&runtime, "SELECT id FROM t ORDER BY id"),
        [1, 2, 3, 4, 5]
    );
}

#[test]
fn the_ways_around_and_the_other_sort_keys_stay_right() {
    let runtime = runtime();
    let by_number = [2, 4, 1, 5, 3];
    for sql in [
        "SELECT id FROM t ORDER BY n DESC".to_string(),
        "SELECT id FROM t ORDER BY 0 - n".to_string(),
        format!("SELECT id, {ROW_NUMBER} AS r FROM t ORDER BY r"),
        format!("SELECT id FROM (SELECT id, {ROW_NUMBER} AS r FROM t) s ORDER BY r"),
        format!("SELECT id FROM (SELECT id, {ROW_NUMBER} AS r FROM t) s ORDER BY r + 0"),
        "SELECT t.id AS id FROM t JOIN o ON o.oid = t.id ORDER BY 0 - t.n".to_string(),
    ] {
        assert_eq!(ids(&runtime, &sql), by_number, "{sql}");
    }
    // The distance of `n` from 6: 1, 3, 5, 1, 3.
    let by_distance = [1, 4, 2, 5, 3];
    for sql in [
        "SELECT id, n - 6 AS m FROM t ORDER BY ABS(n - 6), id",
        "SELECT id FROM (SELECT id, n - 6 AS m FROM t) s ORDER BY ABS(m), id",
        // The column of the table wins over the name in the select list.
        "SELECT id, n - 100 AS n FROM t ORDER BY ABS(n - 6), id",
    ] {
        assert_eq!(ids(&runtime, sql), by_distance, "{sql}");
    }
    assert_eq!(
        ids(&runtime, "SELECT id, n - 6 AS m FROM t ORDER BY m"),
        [3, 5, 1, 4, 2]
    );
    // Grouping sorts its own output, so it can read the names in it.
    let groups: Vec<_> = runtime
        .execute_query("SELECT g, SUM(n) AS s FROM t GROUP BY g ORDER BY ABS(s), g")
        .expect("grouped")
        .result
        .records
        .iter()
        .map(|row| row.get("g").cloned())
        .collect();
    assert_eq!(
        groups,
        ["c", "a", "b"].map(|g| Some(Value::text(g.to_string())))
    );
}
