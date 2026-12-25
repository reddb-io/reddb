//! A `UNIQUE` index stores the bytes of a value without its type. A text of
//! eight characters, a whole number and a fraction can have the same bytes,
//! and were refused as duplicates of each other.
use std::path::Path;

use reddb_server::{RedDBOptions, RedDBRuntime};

/// Two different values with the same key bytes.
const PAIRS: [(&str, &str); 3] = [
    ("\"abcdefgh\"", "7523094288207667809"),
    ("1.5", "4609434218613702656"),
    ("true", "\"\\u0001\""),
];

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("open runtime")
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn refused(runtime: &RedDBRuntime, sql: &str) {
    let error = runtime
        .execute_query(sql)
        .err()
        .unwrap_or_else(|| panic!("{sql}: a duplicate was stored"));
    assert!(
        error.to_string().contains("duplicate key"),
        "{sql}: {error}"
    );
}

fn count(runtime: &RedDBRuntime, table: &str) -> usize {
    let sql = format!("SELECT n FROM {table}");
    let records = runtime.execute_query(&sql).expect(&sql).result.records;
    records.len()
}

fn insert(table: &str, rows: &[(u32, &str)]) -> String {
    let rows: Vec<_> = rows
        .iter()
        .map(|(n, v)| format!(r#"({{"n": {n}, "v": {v}}})"#))
        .collect();
    format!("INSERT INTO {table} DOCUMENT VALUES {}", rows.join(", "))
}

#[test]
fn values_of_two_types_with_the_same_bytes_are_no_duplicates() {
    let directory = tempfile::tempdir().expect("temporary database");
    let path = directory.path().join("data.rdb");
    let runtime = open(&path);
    let mut tables = Vec::new();
    for method in ["HASH", "BTREE"] {
        for (pair, (one, other)) in PAIRS.into_iter().enumerate() {
            let table = format!("{}_{pair}", method.to_lowercase());
            run(&runtime, &format!("CREATE DOCUMENT {table}"));
            run(
                &runtime,
                &format!("CREATE UNIQUE INDEX {table}_v ON {table} (v) USING {method}"),
            );
            run(&runtime, &insert(&table, &[(1, one)]));
            run(&runtime, &insert(&table, &[(2, other)]));
            tables.push((table, one, other));
        }
    }
    let duplicates_are_refused = |runtime: &RedDBRuntime| {
        for (table, one, other) in &tables {
            for value in [one, other] {
                refused(runtime, &insert(table, &[(9, value)]));
                // Beside a row that is allowed, in one statement.
                refused(runtime, &insert(table, &[(8, "\"free\""), (9, value)]));
            }
            assert_eq!(count(runtime, table), 2, "{table}");
        }
    };
    duplicates_are_refused(&runtime);
    // From here on the index is read from its pages.
    runtime.checkpoint().expect("checkpoint");
    duplicates_are_refused(&runtime);
    drop(runtime);
    let runtime = open(&path);
    duplicates_are_refused(&runtime);

    for (table, one, other) in &tables {
        // A value that is free again, and the other one still taken.
        run(&runtime, &format!("DELETE FROM {table} WHERE n = 1"));
        refused(&runtime, &insert(table, &[(3, other)]));
        run(&runtime, &insert(table, &[(3, one)]));
        refused(&runtime, &insert(table, &[(4, one)]));
        assert_eq!(count(&runtime, table), 2, "{table}");
    }
}

#[test]
fn one_statement_may_store_two_types_with_the_same_bytes() {
    let directory = tempfile::tempdir().expect("temporary database");
    let runtime = open(&directory.path().join("data.rdb"));
    for (pair, (one, other)) in PAIRS.into_iter().enumerate() {
        let table = format!("together_{pair}");
        run(&runtime, &format!("CREATE DOCUMENT {table}"));
        run(&runtime, &insert(&table, &[(1, one), (2, other)]));
        // Building the index over them compares all rows with each other.
        run(
            &runtime,
            &format!("CREATE UNIQUE INDEX {table}_v ON {table} (v) USING HASH"),
        );
        run(&runtime, &format!("DELETE FROM {table} WHERE n < 3"));
        run(&runtime, &insert(&table, &[(3, one), (4, other)]));
        refused(&runtime, &insert(&table, &[(5, one), (6, other)]));
        run(&runtime, &format!("DELETE FROM {table} WHERE n < 5"));
        refused(&runtime, &insert(&table, &[(5, one), (6, one)]));
        assert_eq!(count(&runtime, &table), 0, "{table}");
    }
}

#[test]
fn an_index_over_duplicates_is_still_refused() {
    let directory = tempfile::tempdir().expect("temporary database");
    let runtime = open(&directory.path().join("data.rdb"));
    run(&runtime, "CREATE DOCUMENT twice");
    run(&runtime, &insert("twice", &[(1, "1.5"), (2, "1.5")]));
    for method in ["HASH", "BTREE"] {
        let sql = format!("CREATE UNIQUE INDEX twice_v ON twice (v) USING {method}");
        let error = runtime.execute_query(&sql).expect_err("two equal rows");
        assert!(error.to_string().contains("share the same"), "{error}");
    }
}
