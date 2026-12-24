use super::super::RedDBRuntime;
use reddb_types::Value;

/// The documents sort 1, 3, 2 by `deep.n` and 3, 1, 2 by a field `n` beside it.
fn runtime(beside: bool) -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    };
    run("CREATE DOCUMENT docs");
    run("CREATE TABLE cells (id INTEGER, n INTEGER, info JSON)");
    run("CREATE TABLE marks (id INTEGER, mark TEXT)");
    for (id, deep, n) in [(1, 30, 8), (2, 10, 9), (3, 20, 7)] {
        let beside_field = if beside {
            format!(r#","n":{n}"#)
        } else {
            String::new()
        };
        run(&format!(
            r#"INSERT INTO docs DOCUMENT VALUES ({{"id":{id},"deep":{{"n":-{deep}}},"a":{{"deep":1,"id":2}}{beside_field}}})"#
        ));
        let n = if beside { n.to_string() } else { "NULL".into() };
        run(&format!(
            r#"INSERT INTO cells (id, n, info) VALUES ({id}, {n}, {{"n":-{deep}}})"#
        ));
        run(&format!(
            "INSERT INTO marks (id, mark) VALUES ({id}, 'old')"
        ));
    }
    runtime
}

fn numbers(runtime: &RedDBRuntime, sql: &str, column: &str) -> Vec<i64> {
    let found = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let number = |value: Option<&Value>| match value {
        Some(Value::Integer(n) | Value::BigInt(n)) => *n,
        Some(Value::UnsignedInteger(n)) => *n as i64,
        Some(Value::Float(n)) => *n as i64,
        other => panic!("{sql}: {other:?}"),
    };
    found
        .result
        .records
        .iter()
        .map(|row| number(row.get(column)))
        .collect()
}

#[test]
fn a_sort_reads_a_field_inside_an_object() {
    for (beside, index) in [(false, ""), (true, ""), (true, "BTREE"), (true, "HASH")] {
        let runtime = runtime(beside);
        for table in ["docs", "cells"].iter().filter(|_| !index.is_empty()) {
            let sql = format!("CREATE INDEX {table}_id ON {table} (id) USING {index}");
            runtime.execute_query(&sql).expect(&sql);
        }
        for (table, field) in [("docs", "deep.n"), ("cells", "info.n")] {
            for (rest, expected) in [
                (format!("ORDER BY {field}"), &[1, 3, 2][..]),
                (format!("ORDER BY {field} DESC"), &[2, 3, 1]),
                (format!("ORDER BY {field} LIMIT 1"), &[1]),
                (format!("ORDER BY {field} LIMIT 1 OFFSET 1"), &[3]),
                (format!("WHERE id > 1 ORDER BY {field}"), &[3, 2]),
                (format!("ORDER BY {table}.{field}"), &[1, 3, 2]),
                (format!("ORDER BY ABS({field})"), &[2, 3, 1]),
                (format!("ORDER BY ABS({table}.{field})"), &[2, 3, 1]),
                (format!("WHERE id > 1 ORDER BY {table}.{field}"), &[3, 2]),
                (format!("WHERE id > 1 ORDER BY ABS({field})"), &[2, 3]),
                (format!("WHERE id > 1 ORDER BY {field} DESC LIMIT 1"), &[2]),
                (format!("WHERE id IN (2, 3) ORDER BY {field}"), &[3, 2]),
                (format!("WHERE id = 2 ORDER BY {field}"), &[2]),
            ] {
                let sql = format!("SELECT id FROM {table} {rest}");
                assert_eq!(
                    numbers(&runtime, &sql, "id"),
                    expected,
                    "{beside} {index}: {sql}"
                );
            }
            let sql = format!("SELECT id, {field} AS x FROM {table} ORDER BY x");
            assert_eq!(numbers(&runtime, &sql, "id"), [1, 3, 2], "{beside}: {sql}");
            assert_eq!(numbers(&runtime, &sql, "x"), [-30, -20, -10], "{sql}");
            let sql = format!("SELECT id FROM {table} t ORDER BY t.{field} LIMIT 2");
            assert_eq!(numbers(&runtime, &sql, "id"), [1, 3], "{beside}: {sql}");
        }
        if beside {
            let sql = "SELECT id FROM docs ORDER BY n";
            assert_eq!(numbers(&runtime, sql, "id"), [3, 1, 2], "{sql}");
        }
    }
}

#[test]
fn a_delete_takes_the_first_row_of_such_a_sort() {
    for beside in [false, true] {
        for (table, field) in [("docs", "deep.n"), ("cells", "info.n")] {
            let runtime = runtime(beside);
            let first = format!("(SELECT id FROM {table} ORDER BY {field} LIMIT 1)");
            let sql = format!("DELETE FROM marks WHERE id IN {first}");
            runtime.execute_query(&sql).expect(&sql);
            let left = "SELECT id FROM marks ORDER BY id";
            assert_eq!(numbers(&runtime, left, "id"), [2, 3], "{beside}: {sql}");
        }
    }
}
