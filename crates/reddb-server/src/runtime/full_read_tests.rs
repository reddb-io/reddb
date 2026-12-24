//! Full reads while other sessions change the rows, and while the segments of
//! the table are sealed, merged and saved (B-789).
use super::*;
use crate::replication::cdc::ChangeRecord;
use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
use crate::replication::ReplicationConfig;
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const ROWS: i64 = 1200;
const WRITERS: i64 = 3;
const READS: i64 = 150;
/// The value of a row is its id times this, plus the number of its changes.
const SCALE: i64 = 1_000_000;

fn run(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn number(record: &UnifiedRecord, name: &str) -> i64 {
    match record.get(name) {
        Some(Value::Integer(number)) | Some(Value::BigInt(number)) => *number,
        Some(Value::UnsignedInteger(number)) => *number as i64,
        Some(Value::Float(number)) => *number as i64,
        other => panic!("{name}: {other:?}"),
    }
}

/// `(id, v)` of the rows that `condition` finds, in the order of their ids.
fn rows(runtime: &RedDBRuntime, condition: &str) -> Vec<(i64, i64)> {
    let sql = format!("SELECT id, v FROM numbers WHERE {condition}");
    let mut found: Vec<_> = run(runtime, &sql)
        .result
        .records
        .iter()
        .map(|record| (number(record, "id"), number(record, "v")))
        .collect();
    found.sort_unstable();
    found
}

/// Every id of `ids` once, each with a value of its own.
fn check(found: &[(i64, i64)], ids: std::ops::Range<i64>, when: &str) {
    let expected: Vec<i64> = ids.clone().collect();
    let got: Vec<i64> = found.iter().map(|(id, _)| *id).collect();
    if got != expected {
        let missing: Vec<_> = ids.filter(|id| !got.contains(id)).collect();
        let twice: Vec<_> = got.windows(2).filter(|two| two[0] == two[1]).collect();
        panic!("{when}: missing {missing:?}, more than once {twice:?}");
    }
    for (id, v) in found {
        assert_eq!(v / SCALE, *id, "{when}: value {v} of row {id}");
    }
}

/// Changes the rows of one writer until `stop`, and returns their last values.
fn write(runtime: &RedDBRuntime, writer: i64, stop: &AtomicBool) -> BTreeMap<i64, i64> {
    let mut values: BTreeMap<i64, i64> = (0..ROWS)
        .filter(|id| id % WRITERS == writer)
        .map(|id| (id, id * SCALE))
        .collect();
    let ids: Vec<i64> = values.keys().copied().collect();
    let change = |sql: String| {
        let changed = run(runtime, &sql).affected_rows;
        assert_eq!(changed, 1, "{sql}");
    };
    let mut turn = 0_usize;
    while !stop.load(Ordering::Acquire) {
        turn += 1;
        let id = ids[turn * 7919 % ids.len()];
        let other = ids[(turn * 7919 + 1) % ids.len()];
        let next = values[&id] + 1;
        match turn % 5 {
            0 => {
                run(runtime, "BEGIN");
                change(format!("DELETE FROM numbers WHERE id = {id}"));
                change(format!("INSERT INTO numbers (id, v) VALUES ({id}, {next})"));
                run(runtime, "COMMIT");
            }
            1 => {
                run(runtime, "BEGIN");
                change(format!("UPDATE numbers SET v = 5 WHERE id = {id}"));
                change(format!("DELETE FROM numbers WHERE id = {other}"));
                run(runtime, "ROLLBACK");
                continue;
            }
            2 => {
                run(runtime, "BEGIN");
                change(format!("UPDATE numbers SET v = v + 1 WHERE id = {id}"));
                run(runtime, "SAVEPOINT a");
                change(format!("DELETE FROM numbers WHERE id = {other}"));
                run(runtime, "ROLLBACK TO SAVEPOINT a");
                run(runtime, "COMMIT");
            }
            _ => change(format!("UPDATE numbers SET v = v + 1 WHERE id = {id}")),
        }
        values.insert(id, next);
    }
    values
}

/// Reads the whole table and parts of it.
fn read(runtime: &RedDBRuntime, reader: i64) {
    for turn in 0..READS {
        let when = format!("reader {reader}, read {turn}");
        match turn % 4 {
            0 => check(
                &rows(runtime, &format!("v >= -{}", turn + 1)),
                0..ROWS,
                &when,
            ),
            1 => check(&rows(runtime, &format!("v + {turn} >= 0")), 0..ROWS, &when),
            2 => {
                let first = turn * 31 % (ROWS - 300);
                let (low, high) = (first * SCALE, (first + 300) * SCALE - 1);
                let found = rows(runtime, &format!("v BETWEEN {low} AND {high}"));
                check(&found, first..first + 300, &when);
            }
            _ => {
                let sql = format!(
                    "SELECT COUNT(*) AS n, SUM(id) AS s FROM numbers WHERE v + {turn} >= 0"
                );
                let result = run(runtime, &sql).result;
                let found = (
                    number(&result.records[0], "n"),
                    number(&result.records[0], "s"),
                );
                assert_eq!(found, (ROWS, ROWS * (ROWS - 1) / 2), "{when}");
            }
        }
    }
}

/// A transaction finds what it found at its start, in every way to read it.
fn read_again(runtime: &RedDBRuntime, stop: &AtomicBool) -> usize {
    let mut transactions = 0;
    while !stop.load(Ordering::Acquire) {
        run(runtime, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        let start = rows(runtime, "v >= 0");
        check(&start, 0..ROWS, "at the start of a transaction");
        for turn in 1..=10 {
            assert!(
                rows(runtime, &format!("v >= -{turn}")) == start,
                "read {turn}"
            );
            let (low, high) = (turn * 50 * SCALE, (turn * 50 + 100) * SCALE);
            let part: Vec<_> = start
                .iter()
                .copied()
                .filter(|(_, v)| (low..=high).contains(v))
                .collect();
            let found = rows(runtime, &format!("v BETWEEN {low} AND {high}"));
            assert!(found == part, "part {turn} of a transaction");
        }
        run(runtime, ["COMMIT", "ROLLBACK"][transactions % 2]);
        transactions += 1;
    }
    transactions
}

#[test]
fn full_reads_find_every_row_once_while_rows_and_segments_change() {
    let directory = tempfile::tempdir().expect("folder");
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
    let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
    run(&runtime, "CREATE TABLE numbers (id INTEGER, v INTEGER)");
    let ids: Vec<i64> = (0..ROWS).collect();
    for part in ids.chunks(100) {
        let values: Vec<String> = part
            .iter()
            .map(|id| format!("({id}, {})", id * SCALE))
            .collect();
        let sql = format!("INSERT INTO numbers (id, v) VALUES {}", values.join(", "));
        run(&runtime, &sql);
    }
    let table = runtime
        .db()
        .store()
        .get_collection("numbers")
        .expect("numbers");
    table.force_seal().expect("seal");

    let stop = AtomicBool::new(false);
    let values = std::thread::scope(|scope| {
        let (runtime, table, stop) = (&runtime, &table, &stop);
        let session = |connection: u64| {
            set_current_connection_id(connection);
            Connection
        };
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                scope.spawn(move || {
                    let _session = session(78_900 + writer as u64);
                    write(runtime, writer, stop)
                })
            })
            .collect();
        let old = scope.spawn(move || {
            let _session = session(78_910);
            read_again(runtime, stop)
        });
        let segments = scope.spawn(move || {
            let mut turn = 0;
            while !stop.load(Ordering::Acquire) {
                table.force_seal().expect("seal");
                table.run_maintenance().expect("merge");
                turn += 1;
                if turn % 40 == 0 {
                    runtime.flush().expect("checkpoint");
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        });
        let readers: Vec<_> = (0..2)
            .map(|reader| {
                scope.spawn(move || {
                    let _session = session(78_920 + reader as u64);
                    read(runtime, reader);
                })
            })
            .collect();
        let read: Vec<_> = readers.into_iter().map(|reader| reader.join()).collect();
        stop.store(true, Ordering::Release);
        segments.join().expect("seal and merge");
        assert!(old.join().expect("transactions") > 0);
        let mut values = BTreeMap::new();
        for writer in writers {
            values.extend(writer.join().expect("writer"));
        }
        for reader in read {
            reader.expect("reader");
        }
        values
    });

    let merged = table.stats().consolidation.runs_completed;
    assert!(merged > 0, "no segments were merged meanwhile");
    let expected: Vec<(i64, i64)> = values.into_iter().collect();
    assert!(expected.iter().any(|(id, v)| v % SCALE > 0 && *id < ROWS));
    assert!(rows(&runtime, "v >= 0") == expected, "at the end");
    runtime.flush().expect("checkpoint");
    assert!(rows(&runtime, "v >= -1") == expected, "after a checkpoint");
    drop(table);
    drop(runtime);
    let runtime = RedDBRuntime::with_options(options).expect("reopen");
    assert!(rows(&runtime, "v >= -2") == expected, "after a restart");
    check(&rows(&runtime, "v + 1 > 0"), 0..ROWS, "after a restart");
}

/// The same on a replica, where each change of a row arrives as the whole row.
#[test]
fn full_reads_of_a_replica_find_every_row_once() {
    let options = RedDBOptions::in_memory().with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options).expect("primary");
    let replica = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("replica");
    let position = AtomicU64::new(0);
    let follow = |sql: &str| {
        run(&primary, sql);
        let applier = LogicalChangeApplier::new(position.load(Ordering::Acquire));
        let log = primary.primary_replication().expect("a primary");
        let since = applier.last_applied_lsn();
        for (_, bytes) in log.wal_buffer.read_since(since, usize::MAX) {
            let change = ChangeRecord::decode(&bytes).expect("a change");
            applier
                .apply(&replica.db(), &change, ApplyMode::Replica)
                .expect("apply");
        }
        position.store(applier.last_applied_lsn(), Ordering::Release);
    };
    follow("CREATE TABLE numbers (id INTEGER, v INTEGER)");
    let values: Vec<String> = (0..ROWS)
        .map(|id| format!("({id}, {})", id * SCALE))
        .collect();
    for part in values.chunks(100) {
        let sql = format!("INSERT INTO numbers (id, v) VALUES {}", part.join(", "));
        follow(&sql);
    }
    let table = replica
        .db()
        .store()
        .get_collection("numbers")
        .expect("numbers");
    table.force_seal().expect("seal");

    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let (replica, table, stop, follow) = (&replica, &table, &stop, &follow);
        let changes = scope.spawn(move || {
            let mut turn = 0;
            while !stop.load(Ordering::Acquire) {
                turn += 1;
                let first = turn * 7919 % (ROWS - 20);
                let last = if turn % 3 == 0 { first + 19 } else { first };
                follow(&format!(
                    "UPDATE numbers SET v = v + 1 WHERE id BETWEEN {first} AND {last}"
                ));
                if turn % 10 == 0 {
                    table.force_seal().expect("seal");
                    table.run_maintenance().expect("merge");
                }
            }
            turn
        });
        let readers: Vec<_> = (0..2)
            .map(|reader| scope.spawn(move || read(replica, reader)))
            .collect();
        let read: Vec<_> = readers.into_iter().map(|reader| reader.join()).collect();
        stop.store(true, Ordering::Release);
        assert!(changes.join().expect("changes") > 10);
        for reader in read {
            reader.expect("reader");
        }
    });
    let expected = rows(&primary, "v >= 0");
    check(&expected, 0..ROWS, "the primary");
    assert!(rows(&replica, "v >= 0") == expected, "at the end");
}

/// Leaves no connection behind on a thread.
struct Connection;

impl Drop for Connection {
    fn drop(&mut self) {
        clear_current_connection_id();
    }
}
