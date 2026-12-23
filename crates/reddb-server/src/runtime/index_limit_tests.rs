//! `LIMIT` counts rows that match the whole condition (`B-410`). An index
//! lookup that checks only a part of it must not stop at the `LIMIT`. Every
//! table here has a twin without an index that shows the right answer.

use std::collections::BTreeSet;
use std::path::Path;

use reddb_types::Value;

use crate::api::RedDBOptions;
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::storage::StorageDeployPreset;
use crate::RedDBRuntime;

const ROWS: i64 = 400;

fn open(path: &Path, on_disk: bool) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path).with_memory_budget(64 * 1024 * 1024);
    let options = if on_disk {
        options.with_bounded_disk_residency(true)
    } else {
        options
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("profile")
    };
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    runtime
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// The ids in the order of the answer.
fn ids(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let records = result.result.records.iter();
    records
        .map(|record| record.get("id").and_then(Value::as_integer).expect("id"))
        .collect()
}

/// `a` rises, `b` falls, and `c`, `d` and `e` repeat with different periods.
fn create(runtime: &RedDBRuntime, name: &str, indexes: &[&str]) {
    run(
        runtime,
        &format!(
            "CREATE TABLE {name} (id INTEGER, a INTEGER, b INTEGER, c INTEGER, d INTEGER, e INTEGER)"
        ),
    );
    let rows: Vec<String> = (0..ROWS)
        .map(|n| format!("({n}, {n}, {}, {}, {}, {})", ROWS - n, n % 50, n % 7, n % 3))
        .collect();
    for part in rows.chunks(100) {
        let sql = format!(
            "INSERT INTO {name} (id, a, b, c, d, e) VALUES {}",
            part.join(", ")
        );
        run(runtime, &sql);
    }
    for (number, index) in indexes.iter().enumerate() {
        let (kind, columns) = index.split_once(' ').unwrap_or(("", index));
        let (concurrently, method) = match kind {
            "hash" => ("", "USING HASH"),
            "concurrently" => ("CONCURRENTLY", "USING BTREE"),
            _ => ("", "USING BTREE"),
        };
        run(
            runtime,
            &format!(
                "CREATE INDEX {concurrently} i_{name}_{number} ON {name} ({columns}) {method}"
            ),
        );
    }
}

const TABLES: [(&str, &[&str]); 8] = [
    ("two_ranges", &["btree a", "btree b"]),
    ("equal_and_range", &["hash d", "btree a"]),
    ("two_equal_and_range", &["hash d", "hash e", "btree a"]),
    ("pair", &["btree d,a"]),
    ("triple", &["btree d,e,a"]),
    ("two_ranges_c", &["concurrently a", "concurrently b"]),
    ("pair_c", &["concurrently d,a"]),
    ("triple_c", &["concurrently d,e,a"]),
];

const CONDITIONS: [&str; 16] = [
    "a > 1",
    "a BETWEEN 20 AND 300",
    "a IN (3, 53, 54, 103, 153)",
    "a > 1 AND b < 390",
    "a > 1 AND b < 390 AND c = 3",
    "c = 3 AND a > 1 AND b < 390",
    "a > 1 AND b < 390 AND c = 3 AND d = 4",
    "a > 1 AND b < 390 AND c = 77",
    "d = 3 AND a > 5",
    "d = 3 AND a > 5 AND c = 3",
    "a > 5 AND c = 3 AND d = 3",
    "d = 3 AND e = 1 AND a > 5",
    "d = 3 AND e = 1 AND a > 5 AND b < 200",
    "d IN (1, 3) AND a > 5 AND c = 3",
    "d BETWEEN 1 AND 3 AND e = 1 AND c > 40",
    "a IN (3, 53, 54, 103, 153) AND b > 5 AND c = 3",
];

fn assert_limits(runtime: &RedDBRuntime, when: &str) {
    for condition in CONDITIONS {
        let all: Vec<i64> = ids(
            runtime,
            &format!("SELECT id FROM plain WHERE {condition} ORDER BY id"),
        );
        let matching: BTreeSet<i64> = all.iter().copied().collect();
        for (table, _) in TABLES {
            let select = format!("SELECT id FROM {table} WHERE {condition}");
            for (limit, offset) in [(1, 0), (5, 0), (10, 0), (10, 4), (1000, 0)] {
                let window = match offset {
                    0 => format!("LIMIT {limit}"),
                    _ => format!("LIMIT {limit} OFFSET {offset}"),
                };
                // Without ORDER BY any matching rows are right, but not fewer.
                let sql = format!("{select} {window}");
                let found = ids(runtime, &sql);
                let distinct: BTreeSet<i64> = found.iter().copied().collect();
                assert_eq!(
                    found.len(),
                    all.len().saturating_sub(offset).min(limit),
                    "{when}: {sql}"
                );
                assert_eq!(distinct.len(), found.len(), "{when}, twice: {sql}");
                assert!(distinct.is_subset(&matching), "{when}, wrong row: {sql}");

                let sql = format!("{select} ORDER BY a DESC {window}");
                let expected: Vec<i64> =
                    all.iter().rev().skip(offset).take(limit).copied().collect();
                assert_eq!(ids(runtime, &sql), expected, "{when}: {sql}");
            }
        }
    }
}

#[test]
fn b410_limit_counts_rows_that_match_the_whole_condition() {
    for on_disk in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("limit.rdb");
        let runtime = open(&path, on_disk);
        create(&runtime, "plain", &[]);
        for (table, indexes) in TABLES {
            create(&runtime, table, indexes);
        }
        assert_limits(&runtime, "before a restart");
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        let runtime = open(&path, on_disk);
        assert_limits(&runtime, "after a restart");
    }
}

#[test]
fn b410_writes_reach_every_row() {
    for on_disk in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory.path().join("writes.rdb"), on_disk);
        create(&runtime, "plain", &[]);
        for (table, indexes) in TABLES {
            create(&runtime, table, indexes);
        }
        for (number, condition) in CONDITIONS.iter().enumerate() {
            let number = number + 1000;
            for sql in [
                format!("UPDATE {{t}} SET e = {number} WHERE {condition}"),
                format!(
                    "DELETE FROM {{t}} WHERE {condition} AND id < {}",
                    number - 900
                ),
            ] {
                run(&runtime, &sql.replace("{t}", "plain"));
                let rows = "SELECT id FROM {t} WHERE e = {n} OR id >= 0 ORDER BY e, id"
                    .replace("{n}", &number.to_string());
                let expected = ids(&runtime, &rows.replace("{t}", "plain"));
                for (table, _) in TABLES {
                    run(&runtime, &sql.replace("{t}", table));
                    assert_eq!(
                        ids(&runtime, &rows.replace("{t}", table)),
                        expected,
                        "{table}: {sql}"
                    );
                }
            }
        }
    }
}

/// Rows of an open transaction are in the index already, but not in the answer.
#[test]
fn b410_limit_skips_rows_of_an_open_transaction() {
    for on_disk in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory.path().join("open.rdb"), on_disk);
        create(&runtime, "items", &["btree a"]);
        set_current_connection_id(41001);
        run(&runtime, "BEGIN");
        let rows: Vec<String> = (0..20)
            .map(|n| format!("({}, {}, 0, 0, 0, 0)", 1000 + n, n - 100))
            .collect();
        run(
            &runtime,
            &format!(
                "INSERT INTO items (id, a, b, c, d, e) VALUES {}",
                rows.join(", ")
            ),
        );
        set_current_connection_id(41002);
        let found = ids(&runtime, "SELECT id FROM items WHERE a > -500 LIMIT 10");
        assert_eq!(found.len(), 10, "on disk: {on_disk}");
        assert!(found.iter().all(|id| *id < 1000), "{found:?}");
        set_current_connection_id(41001);
        run(&runtime, "ROLLBACK");
        clear_current_connection_id();
    }
}

/// The index can still list deleted rows. They must not use up the `LIMIT`.
#[test]
fn b410_deleted_rows_do_not_use_up_the_limit() {
    for on_disk in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory.path().join("deleted.rdb"), on_disk);
        create(&runtime, "never_updated", &["btree a"]);
        create(&runtime, "updated", &["btree a"]);
        run(&runtime, "UPDATE updated SET e = 9 WHERE id = 399");
        for table in ["never_updated", "updated"] {
            run(&runtime, &format!("DELETE FROM {table} WHERE id < 200"));
            for (condition, right) in [("a >= 0", 10), ("a BETWEEN 195 AND 202", 3)] {
                let sql = format!("SELECT id FROM {table} WHERE {condition} LIMIT 10");
                assert_eq!(
                    ids(&runtime, &sql).len(),
                    right,
                    "on disk: {on_disk}: {sql}"
                );
            }
        }
    }
}
