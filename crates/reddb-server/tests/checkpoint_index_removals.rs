//! A checkpoint removes the entries of changed and deleted rows from every
//! index, one leaf at a time. The indexes must match the table exactly after
//! each checkpoint, also when the process stopped in the middle of one.
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::time::{Duration, Instant};

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const TABLE: &str = "entries";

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

fn assert_indexes_match_the_table(runtime: &RedDBRuntime, when: &str) {
    let findings = runtime
        .verify_persisted_indexes(TABLE)
        .expect("compare the indexes with the table");
    assert!(findings.is_empty(), "{when}: {findings:?}");
}

#[test]
fn neighbouring_index_entries_are_removed_together() {
    const ROWS: usize = 6_000;
    const CHANGED: usize = 2_000;
    let directory = tempfile::tempdir().expect("temporary database");
    let runtime = open(&directory.path().join("data.rdb"));
    run(
        &runtime,
        "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
    );
    run(
        &runtime,
        "CREATE TABLE entries (id INT, a INT, b INT, c INT, d INT, note TEXT)",
    );
    for column in ["a", "b", "c", "d"] {
        run(
            &runtime,
            &format!("CREATE INDEX by_{column} ON entries ({column}) USING BTREE"),
        );
    }
    for first in (0..ROWS).step_by(500) {
        let rows = (first..first + 500)
            .map(|id| format!("({id},{id},{id},{id},{id},'before')"))
            .collect::<Vec<_>>()
            .join(",");
        run(
            &runtime,
            &format!("INSERT INTO entries (id,a,b,c,d,note) VALUES {rows}"),
        );
    }
    runtime.checkpoint().expect("first checkpoint");
    run(
        &runtime,
        &format!("DELETE FROM entries WHERE id < {CHANGED}"),
    );

    let pager = runtime.db().store().pager().expect("pager").clone();
    let before = pager.cache_stats();
    runtime.checkpoint().expect("checkpoint of the deletions");
    let after = pager.cache_stats();
    let reads = after.hits + after.misses - before.hits - before.misses;
    eprintln!("page reads for {CHANGED} deleted rows with four indexes: {reads}");
    assert_indexes_match_the_table(&runtime, "after the deletions");
    assert!(
        reads < 8 * CHANGED as u64,
        "{reads} page reads to remove {CHANGED} rows from four indexes"
    );
}

type Row = (Option<i64>, Option<i64>, Option<String>, i64);

struct Numbers(u64);

impl Numbers {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (mixed ^ (mixed >> 31)) % limit
    }
}

/// Statement `number` of the load, and what it does to the expected rows. It
/// depends on nothing but its number, so both processes know it.
fn statement(number: u64, mut rows: Option<&mut BTreeMap<i64, Row>>) -> Vec<String> {
    let mut numbers = Numbers(number);
    let text = |value: Option<i64>| value.map_or("NULL".to_string(), |value| value.to_string());
    if number % 4 == 1 {
        let mut values = Vec::new();
        for offset in 0..120 {
            let id = (number * 1_000 + offset) as i64;
            // Few values, so that many rows share one; every eighth is NULL.
            let same = (numbers.below(8) != 0).then(|| numbers.below(40) as i64);
            let ordered = (numbers.below(8) != 0).then(|| numbers.below(5_000) as i64);
            let single = (numbers.below(8) != 0).then(|| format!("u{id}"));
            let quoted = single
                .as_ref()
                .map_or("NULL".to_string(), |value| format!("'{value}'"));
            values.push(format!(
                "({id},{},{},{quoted},0)",
                text(same),
                text(ordered)
            ));
            if let Some(rows) = rows.as_deref_mut() {
                rows.insert(id, (same, ordered, single, 0));
            }
        }
        return vec![format!(
            "INSERT INTO entries (id,same,ordered,single,n) VALUES {}",
            values.join(",")
        )];
    }
    // One of the last forty inserted groups of rows, or the last eight.
    let group = number.saturating_sub(numbers.below(160)) / 4 * 4 + 1;
    let kept = number.saturating_sub(160) as i64 * 1_000;
    let (from, to) = if numbers.below(6) == 0 {
        (number.saturating_sub(32) as i64 * 1_000, i64::MAX / 2)
    } else {
        let from = (group * 1_000 + numbers.below(60)) as i64;
        (from, from + 1 + numbers.below(90) as i64)
    };
    let range = format!("WHERE id >= {from} AND id < {to}");
    let choice = numbers.below(6);
    let value = numbers.below(40) as i64;
    let change = match choice {
        0 => format!("UPDATE entries SET same = {value} {range}"),
        1 => format!("UPDATE entries SET same = NULL {range}"),
        2 => format!("UPDATE entries SET ordered = ordered + 1 {range} AND ordered IS NOT NULL"),
        3 => format!("UPDATE entries SET n = n + 1 {range}"),
        4 => format!("UPDATE entries SET single = NULL WHERE id = {from}"),
        // Keeps the table small, however long the load runs.
        5 if value < 20 => format!("DELETE FROM entries WHERE id < {kept}"),
        _ => format!("DELETE FROM entries WHERE id >= {from} AND id < {to} AND id % 3 = 0"),
    };
    if numbers.below(7) == 0 {
        return vec!["BEGIN".into(), change, "ROLLBACK".into()];
    }
    if let Some(rows) = rows {
        match choice {
            4 => {
                if let Some(row) = rows.get_mut(&from) {
                    row.2 = None;
                }
            }
            5 if value < 20 => rows.retain(|id, _| *id >= kept),
            5 => rows.retain(|id, _| !(from..to).contains(id) || id % 3 != 0),
            _ => {
                for (_, row) in rows.range_mut(from..to) {
                    match choice {
                        0 => row.0 = Some(value),
                        1 => row.0 = None,
                        2 => row.1 = row.1.map(|value| value + 1),
                        _ => row.3 += 1,
                    }
                }
            }
        }
    }
    vec![change]
}

const WORKER: &str = "REDDB_TEST_INDEX_REMOVALS_PATH";
const FIRST: &str = "REDDB_TEST_INDEX_REMOVALS_FIRST";
const STATEMENTS_PER_CHECKPOINT: u64 = 12;

/// Not a test of its own: the process that the test below kills.
#[test]
fn index_removal_worker() {
    let Some(path) = std::env::var_os(WORKER) else {
        return;
    };
    let first: u64 = std::env::var(FIRST)
        .expect("first statement")
        .parse()
        .expect("statement number");
    let runtime = open(Path::new(&path));
    for number in first.. {
        for sql in statement(number, None) {
            run(&runtime, &sql);
        }
        println!("\ndone {number}");
        if number % STATEMENTS_PER_CHECKPOINT == 0 {
            println!("\ncheckpoint {number}");
            runtime.checkpoint().expect("checkpoint");
        }
    }
}

fn stored_rows(runtime: &RedDBRuntime) -> BTreeMap<i64, Row> {
    let number = |value: Option<&Value>| match value {
        Some(Value::Integer(value)) => Some(*value),
        Some(Value::Null) | None => None,
        other => panic!("not a number: {other:?}"),
    };
    let text = |value: Option<&Value>| match value {
        Some(Value::Text(value)) => Some(value.to_string()),
        Some(Value::Null) | None => None,
        other => panic!("not a text: {other:?}"),
    };
    let answer = runtime
        .execute_query("SELECT id, same, ordered, single, n FROM entries")
        .expect("read every row");
    let count = answer.result.records.len();
    let rows: BTreeMap<i64, Row> = answer
        .result
        .records
        .iter()
        .map(|row| {
            (
                number(row.get("id")).expect("id"),
                (
                    number(row.get("same")),
                    number(row.get("ordered")),
                    text(row.get("single")),
                    number(row.get("n")).expect("n"),
                ),
            )
        })
        .collect();
    assert_eq!(rows.len(), count, "a row appears twice");
    rows
}

fn count(runtime: &RedDBRuntime, condition: &str) -> usize {
    runtime
        .execute_query(&format!("SELECT id FROM entries WHERE {condition}"))
        .expect(condition)
        .result
        .records
        .len()
}

#[test]
fn indexes_match_the_table_after_a_stop_during_the_removals() {
    const STOPS: u64 = 4;
    let directory = tempfile::tempdir().expect("temporary database");
    let path = directory.path().join("data.rdb");
    let runtime = open(&path);
    run(
        &runtime,
        "CREATE TABLE entries (id INT, same INT, ordered INT, single TEXT, n INT)",
    );
    run(
        &runtime,
        "CREATE INDEX by_same ON entries (same) USING HASH",
    );
    run(
        &runtime,
        "CREATE INDEX by_ordered ON entries (ordered) USING BTREE",
    );
    run(
        &runtime,
        "CREATE UNIQUE INDEX by_single ON entries (single)",
    );
    runtime.graceful_shutdown(false).expect("close");
    drop(runtime);

    let mut expected = BTreeMap::new();
    let mut next = 1;
    let mut checkpoint_time = Duration::from_millis(20);
    for stop in 0..STOPS {
        let mut worker = std::process::Command::new(std::env::current_exe().expect("this test"))
            .args(["--exact", "index_removal_worker", "--nocapture"])
            .env(WORKER, &path)
            .env(FIRST, next.to_string())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("start the worker");
        let mut lines = BufReader::new(worker.stdout.take().expect("output")).lines();
        let mut done = next - 1;
        let mut checkpoints = 0;
        let mut started = Instant::now();
        let mut acknowledge = |line: &str| {
            if let Some(number) = line.strip_prefix("done ") {
                done = number.parse().expect("statement number");
            }
        };
        while let Some(line) = lines.next() {
            let line = line.expect("line of the worker");
            acknowledge(&line);
            if line.starts_with("done ") && checkpoints == 3 {
                checkpoint_time = started.elapsed();
                checkpoints += 1;
            } else if line.starts_with("checkpoint ") {
                checkpoints += 1;
                started = Instant::now();
                if checkpoints >= 5 {
                    break;
                }
            }
        }
        assert!(checkpoints >= 5, "the worker ended by itself");
        std::thread::sleep(checkpoint_time * stop as u32 / STOPS as u32);
        worker.kill().expect("stop the worker");
        worker.wait().expect("end of the worker");
        for line in lines.map_while(Result::ok) {
            acknowledge(&line);
        }

        for number in next..=done {
            statement(number, Some(&mut expected));
        }
        let mut with_the_last = expected.clone();
        statement(done + 1, Some(&mut with_the_last));
        next = done + 2;

        let runtime = open(&path);
        let stored = stored_rows(&runtime);
        assert!(
            stored == expected || stored == with_the_last,
            "stop {stop}: {} rows stored, {} expected",
            stored.len(),
            expected.len()
        );
        expected = stored;
        runtime.checkpoint().expect("checkpoint after the stop");
        assert_indexes_match_the_table(&runtime, &format!("after stop {stop}"));
        for value in [0, 7, 39] {
            let same = expected.values().filter(|row| row.0 == Some(value)).count();
            assert_eq!(count(&runtime, &format!("same = {value}")), same);
        }
        let ordered = expected
            .values()
            .filter(|row| row.1.is_some_and(|value| (100..900).contains(&value)))
            .count();
        assert_eq!(
            count(&runtime, "ordered >= 100 AND ordered < 900"),
            ordered,
            "stop {stop}"
        );
        if let Some(single) = expected.values().find_map(|row| row.2.clone()) {
            assert_eq!(count(&runtime, &format!("single = '{single}'")), 1);
            runtime
                .execute_query(&format!(
                    "INSERT INTO entries (id,single,n) VALUES (-1,'{single}',0)"
                ))
                .expect_err("the value exists already");
        }
        runtime.graceful_shutdown(false).expect("close");
    }
}
