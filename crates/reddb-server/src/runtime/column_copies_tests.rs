//! A checkpoint asked for by a client answers when the data is saved. The
//! column copies for analytic queries follow in the background (B-1196).

use std::path::Path;
use std::time::{Duration, Instant};

use reddb_engine::storage::scan_metrics::capture;
use reddb_types::Value;

use super::RedDBRuntime;
use crate::RedDBOptions;

const ROWS: i64 = 6_000;
const SUM: &str = "SELECT COUNT(*) AS n, SUM(total) AS s FROM sales";

fn open(path: &Path) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    runtime
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn insert(runtime: &RedDBRuntime, from: i64, to: i64) {
    let ids: Vec<i64> = (from..to).collect();
    for part in ids.chunks(500) {
        let rows: Vec<String> = part.iter().map(|id| format!("({id}, {id}, 'x')")).collect();
        let rows = rows.join(", ");
        run(
            runtime,
            &format!("INSERT INTO sales (id, total, note) VALUES {rows}"),
        );
    }
}

fn filled(path: &Path) -> RedDBRuntime {
    let runtime = open(path);
    run(
        &runtime,
        "CREATE TABLE sales (id BIGINT PRIMARY KEY, total BIGINT, note TEXT)",
    );
    insert(&runtime, 0, ROWS);
    runtime
}

/// How the sum is read, after a check that it is right.
fn plan(runtime: &RedDBRuntime, rows: i64) -> String {
    let answer = runtime.execute_query(SUM).expect(SUM).result;
    assert_eq!(answer.records[0].get("n"), Some(&Value::Integer(rows)));
    let sum = Value::Integer((0..rows).sum());
    assert_eq!(answer.records[0].get("s"), Some(&sum));
    let explain = format!("EXPLAIN ANALYZE {SUM}");
    let plan = runtime.execute_query(&explain).expect("plan").result;
    match plan.records[0].get("table_scan") {
        Some(Value::Text(scan)) => scan.to_string(),
        other => panic!("table_scan is {other:?}"),
    }
}

fn hold(runtime: &RedDBRuntime, hold: bool) {
    let tasks = runtime.background_tasks.as_ref().expect("tasks");
    tasks.hold_column_copies(&runtime.inner, hold);
}

fn wait(what: &str, done: impl Fn() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < Duration::from_secs(60), "{what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn wait_until_inside_the_table(runtime: &RedDBRuntime) {
    let tasks = runtime.background_tasks.as_ref().expect("tasks");
    wait("the worker reaches the table", || {
        tasks.holds_column_copies()
    });
}

fn wait_until_built(runtime: &RedDBRuntime) {
    let tasks = runtime.background_tasks.as_ref().expect("tasks");
    wait("the columns are built", || !tasks.builds_column_copies());
}

#[test]
fn the_answer_comes_before_the_columns() {
    let folder = tempfile::tempdir().expect("folder");
    let runtime = filled(&folder.path().join("data.rdb"));
    hold(&runtime, true);
    runtime.checkpoint_without_columns().expect("checkpoint");
    wait_until_inside_the_table(&runtime);
    // Queries read the rows meanwhile, and other calls don't wait either.
    assert_eq!(plan(&runtime, ROWS), "rows");
    for _ in 0..3 {
        runtime.checkpoint_without_columns().expect("checkpoint");
    }
    hold(&runtime, false);
    wait_until_built(&runtime);
    assert_eq!(plan(&runtime, ROWS), "columnar");
    // Nothing is left to build.
    let (_, work) = capture(|| runtime.checkpoint().expect("checkpoint"));
    assert_eq!(work.projection_rows_scanned, 0);
}

#[test]
fn a_stop_does_not_wait_for_the_columns() {
    let folder = tempfile::tempdir().expect("folder");
    let path = folder.path().join("data.rdb");
    {
        let runtime = filled(&path);
        hold(&runtime, true);
        runtime.checkpoint_without_columns().expect("checkpoint");
        wait_until_inside_the_table(&runtime);
        // The worker would stand here for ever.
    }
    {
        let runtime = open(&path);
        assert_eq!(plan(&runtime, ROWS), "rows");
        runtime.checkpoint().expect("checkpoint");
        assert_eq!(plan(&runtime, ROWS), "columnar");
    }
    crate::storage::compact::scrub_paged(&path).expect("no page is lost or used twice");
}

#[test]
fn a_changed_table_ends_the_pass_and_the_next_one_reads_only_the_change() {
    let folder = tempfile::tempdir().expect("folder");
    let path = folder.path().join("data.rdb");
    {
        let runtime = filled(&path);
        runtime.checkpoint().expect("checkpoint");
        insert(&runtime, ROWS, ROWS + 1);
        hold(&runtime, true);
        runtime.checkpoint_without_columns().expect("checkpoint");
        wait_until_inside_the_table(&runtime);
        insert(&runtime, ROWS + 1, ROWS + 2);
        hold(&runtime, false);
        wait_until_built(&runtime);
        assert_eq!(plan(&runtime, ROWS + 2), "rows");

        let (_, work) = capture(|| runtime.checkpoint().expect("checkpoint"));
        assert_eq!(plan(&runtime, ROWS + 2), "columnar");
        // Two full groups of 2,048 rows didn't change.
        assert_eq!(work.projection_rows_scanned, ROWS as u64 + 2 - 4_096);
    }
    crate::storage::compact::scrub_paged(&path).expect("no page is lost or used twice");
}

#[test]
fn a_definition_can_change_during_the_pass() {
    for change in [
        "DROP TABLE sales",
        "TRUNCATE TABLE sales",
        "ALTER TABLE sales ADD COLUMN extra INTEGER",
    ] {
        let folder = tempfile::tempdir().expect("folder");
        let path = folder.path().join("data.rdb");
        {
            let runtime = filled(&path);
            hold(&runtime, true);
            runtime.checkpoint_without_columns().expect("checkpoint");
            wait_until_inside_the_table(&runtime);
            run(&runtime, change);
            hold(&runtime, false);
            wait_until_built(&runtime);
            if change.starts_with("DROP") {
                run(
                    &runtime,
                    "CREATE TABLE sales (id BIGINT PRIMARY KEY, total BIGINT, note TEXT)",
                );
            }
            if !change.starts_with("ALTER") {
                insert(&runtime, 0, ROWS);
            }
            assert_eq!(plan(&runtime, ROWS), "rows", "{change}");
            runtime.checkpoint_without_columns().expect("checkpoint");
            wait_until_built(&runtime);
            assert_eq!(plan(&runtime, ROWS), "columnar", "{change}");
            runtime.checkpoint().expect("checkpoint");
        }
        crate::storage::compact::scrub_paged(&path)
            .unwrap_or_else(|error| panic!("{change}: {error}"));
    }
}
