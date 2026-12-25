//! A reader sees all changes of a transaction or a statement, or none.
use super::*;
use crate::runtime::index_store::MutationTestPhase;
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

fn run(runtime: &RedDBRuntime, sql: &str) -> u64 {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .affected_rows
}

/// `COUNT(*)` and `SUM(v)` of the table.
fn totals(runtime: &RedDBRuntime) -> (i64, i64) {
    let answer = runtime
        .execute_query("SELECT COUNT(*) AS n, SUM(v) AS s FROM t")
        .expect("totals");
    let number = |name: &str| match answer.result.records[0].get(name) {
        Some(Value::Integer(number) | Value::BigInt(number)) => *number,
        Some(Value::UnsignedInteger(number)) => *number as i64,
        Some(Value::Float(number)) => *number as i64,
        other => panic!("{name}: {other:?}"),
    };
    (number("n"), number("s"))
}

/// Rows 1 to `rows` with the value 0 in the first half and 100 in the second.
fn table(rows: i64) -> (tempfile::TempDir, RedDBOptions, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("folder");
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
    let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    run(&runtime, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    let ids: Vec<i64> = (1..=rows).collect();
    for part in ids.chunks(500) {
        let values: Vec<String> = part
            .iter()
            .map(|id| format!("({id}, {})", if *id > rows / 2 { 100 } else { 0 }))
            .collect();
        run(
            &runtime,
            &format!("INSERT INTO t (id, v) VALUES {}", values.join(",")),
        );
    }
    (directory, options, runtime)
}

/// Repeats `write` for two seconds beside three readers, whose answers must
/// all pass `check`.
fn beside_readers(
    runtime: &RedDBRuntime,
    write: impl Fn(i64) + Sync,
    check: impl Fn((i64, i64)) -> bool + Sync,
) {
    let stop = AtomicBool::new(false);
    let reads = AtomicU64::new(0);
    std::thread::scope(|scope| {
        let readers: Vec<_> = (0..3)
            .map(|_| {
                scope.spawn(|| {
                    while !stop.load(Ordering::Acquire) {
                        let found = totals(runtime);
                        if !check(found) {
                            stop.store(true, Ordering::Release);
                            panic!("a reader saw a part of a change: {found:?}");
                        }
                        reads.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        let writer = scope.spawn(|| {
            set_current_connection_id(82_200);
            let started = Instant::now();
            let mut turn = 0;
            while !stop.load(Ordering::Acquire) && started.elapsed() < Duration::from_secs(2) {
                write(turn);
                turn += 1;
            }
            clear_current_connection_id();
            turn
        });
        let turns = writer.join();
        stop.store(true, Ordering::Release);
        for reader in readers {
            reader.join().expect("reader");
        }
        println!(
            "{} changes beside {} reads",
            turns.expect("writer"),
            reads.load(Ordering::Relaxed)
        );
    });
}

#[test]
fn a_transaction_with_savepoints_is_visible_at_once() {
    let (_directory, _, runtime) = table(200);
    let want = totals(&runtime);
    beside_readers(
        &runtime,
        |turn| {
            run(&runtime, "BEGIN");
            // Every step takes from one row and gives to another.
            for step in 0..20 {
                let (from, to) = (1 + step, 101 + step);
                let amount = turn % 7 + 1;
                run(
                    &runtime,
                    &format!("UPDATE t SET v = v - {amount} WHERE id = {from}"),
                );
                run(&runtime, &format!("SAVEPOINT s{step}"));
                run(
                    &runtime,
                    &format!("UPDATE t SET v = v + {amount} WHERE id = {to}"),
                );
                if step % 2 == 0 {
                    run(&runtime, &format!("RELEASE SAVEPOINT s{step}"));
                }
            }
            run(&runtime, "COMMIT");
        },
        |found| found == want,
    );
    assert_eq!(totals(&runtime), want);
}

#[test]
fn an_update_of_many_rows_is_visible_at_once() {
    let (_directory, _, runtime) = table(1_000);
    let want = totals(&runtime);
    beside_readers(
        &runtime,
        |_| assert_eq!(run(&runtime, "UPDATE t SET v = 100 - v"), 1_000),
        |found| found == want,
    );
}

#[test]
fn an_insert_and_a_delete_of_many_rows_are_visible_at_once() {
    let (_directory, _, runtime) = table(1_000);
    let want = totals(&runtime);
    beside_readers(
        &runtime,
        |turn| {
            let first = 10_000 + turn * 500;
            let values: Vec<String> = (first..first + 500)
                .map(|id| format!("({id}, 3)"))
                .collect();
            run(
                &runtime,
                &format!("INSERT INTO t (id, v) VALUES {}", values.join(",")),
            );
            assert_eq!(run(&runtime, "DELETE FROM t WHERE id >= 10000"), 500);
        },
        |found| found == want || found == (want.0 + 500, want.1 + 1_500),
    );
}

/// Runs `sql`, and `during` after each part of it that was stored. Returns how
/// many parts there were.
///
/// An `UPDATE` of a table keeps the publication lock between its parts, and so
/// does one of documents that calculates the new value. Other threads can read
/// then, but not write.
fn after_each_part(
    runtime: &RedDBRuntime,
    sql: &str,
    during: impl Fn(u64) + Send + Sync + 'static,
) -> u64 {
    let parts = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&parts);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |table, phase| {
            if table == "t" && phase == MutationTestPhase::StoragePublished {
                during(seen.fetch_add(1, Ordering::SeqCst) + 1);
            }
        })));
    run(runtime, sql);
    runtime.index_store_ref().set_mutation_test_hook(None);
    parts.load(Ordering::SeqCst)
}

/// Runs `work` on another thread and connection.
fn elsewhere(work: impl FnOnce() + Send + 'static) {
    let (done, is_done) = mpsc::channel();
    let other = std::thread::spawn(move || {
        set_current_connection_id(82_201);
        work();
        clear_current_connection_id();
        let _ = done.send(());
    });
    match is_done.recv_timeout(Duration::from_secs(60)) {
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("it waits for the writer"),
        _ => other.join().expect("the other connection"),
    }
}

/// How many rows there are and the sum of `v`, from the rows themselves. An
/// aggregate of a whole table waits for the publication lock.
fn read_rows(runtime: &RedDBRuntime) -> (i64, i64) {
    let answer = runtime
        .execute_query("SELECT id, v FROM t")
        .expect("all rows");
    let number =
        |row: &crate::storage::query::unified::UnifiedRecord, name: &str| match row.get(name) {
            Some(Value::Integer(number) | Value::BigInt(number)) => *number,
            Some(Value::UnsignedInteger(number)) => *number as i64,
            Some(Value::Float(number)) => *number as i64,
            other => panic!("{name}: {other:?}"),
        };
    let rows = &answer.result.records;
    let ids: std::collections::HashSet<i64> = rows.iter().map(|row| number(row, "id")).collect();
    assert_eq!(ids.len(), rows.len(), "a row is there twice");
    (
        rows.len() as i64,
        rows.iter().map(|row| number(row, "v")).sum(),
    )
}

/// An `UPDATE` stores its rows in parts, the last one here with a single row.
const LARGE: i64 = 2 * super::impl_dml::UPDATE_APPLY_CHUNK_SIZE as i64 + 1;

/// The same rows as [`table`], as documents.
fn documents(rows: i64) -> (tempfile::TempDir, RedDBOptions, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("folder");
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
    let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    run(&runtime, "CREATE DOCUMENT t");
    let ids: Vec<i64> = (1..=rows).collect();
    for part in ids.chunks(500) {
        let values: Vec<String> = part
            .iter()
            .map(|id| {
                let v = if *id > rows / 2 { 100 } else { 0 };
                format!("({{\"id\":{id},\"v\":{v}}})")
            })
            .collect();
        run(
            &runtime,
            &format!("INSERT INTO t DOCUMENT VALUES {}", values.join(",")),
        );
    }
    (directory, options, runtime)
}

#[test]
fn a_large_update_shows_none_of_its_parts() {
    for (model, sql) in [
        (table as fn(i64) -> _, "UPDATE t SET v = v + 7"),
        (table, "UPDATE t SET v = 7"),
        (documents, "UPDATE t SET v = v + 7"),
        (documents, "UPDATE t SET v = 7"),
    ] {
        let (_directory, _, runtime) = model(LARGE);
        let before = read_rows(&runtime);
        let reader = runtime.clone();
        let parts = after_each_part(&runtime, sql, move |part| {
            let reader = reader.clone();
            elsewhere(move || {
                assert_eq!(read_rows(&reader), before, "{sql}: after part {part}");
            });
        });
        assert_eq!(parts, 3, "{sql}");
        let want = if sql.contains("v + 7") {
            before.1 + 7 * LARGE
        } else {
            7 * LARGE
        };
        assert_eq!(read_rows(&runtime), (LARGE, want), "{sql}");
        // Every way to a row leads to its new version.
        for id in [1, LARGE / 2, LARGE] {
            let row = runtime
                .execute_query(&format!("SELECT v FROM t WHERE id = {id}"))
                .expect("row");
            assert_eq!(row.result.records.len(), 1, "{sql}: row {id}");
        }
    }
}

/// The `id` of a document with `v` = 7. The parts of an `UPDATE` don't follow
/// the order of `id`.
fn a_changed_document(runtime: &RedDBRuntime) -> i64 {
    let mut changed = None;
    let table = runtime.db().store().get_collection("t").expect("t");
    table.for_each_entity(|document| {
        let fields = crate::application::ports::entity_row_fields_snapshot(document);
        let number = |name: &str| {
            let (_, value) = fields.iter().find(|(field, _)| field == name)?;
            value.to_string().parse::<f64>().ok()
        };
        if number("v") == Some(7.0) {
            changed = number("id");
        }
        changed.is_none()
    });
    changed.expect("a part of the update is stored") as i64
}

/// Rows of a part that is in the log belong to the statement, although no
/// reader sees them yet.
#[test]
fn a_transaction_between_two_parts_cannot_change_the_same_row() {
    for sql in ["UPDATE t SET v = 1 WHERE id =", "DELETE FROM t WHERE id ="] {
        let (_directory, _, runtime) = documents(LARGE);
        let other = runtime.clone();
        after_each_part(&runtime, "UPDATE t SET v = 7", move |part| {
            let other = other.clone();
            if part == 1 {
                elsewhere(move || {
                    let id = a_changed_document(&other);
                    run(&other, "BEGIN");
                    let written = other
                        .execute_query(&format!("{sql} {id}"))
                        .map(|answer| answer.affected_rows);
                    let ended = other.execute_query("COMMIT").map(|_| ());
                    println!("{sql} {id}: {written:?}, {ended:?}");
                    let stored = written.is_ok_and(|rows| rows > 0) && ended.is_ok();
                    let _ = other.execute_query("ROLLBACK");
                    assert!(!stored, "{sql} {id}: both writers changed the same version");
                });
            }
        });
        assert_eq!(read_rows(&runtime), (LARGE, 7 * LARGE), "{sql}");
    }
}
/// The same for one row, between its record in the log and its commit.
#[test]
fn a_transaction_cannot_change_a_row_that_is_logged() {
    let directory = tempfile::tempdir().expect("folder");
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("data.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0),
    )
    .expect("runtime");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    run(&runtime, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    run(&runtime, "INSERT INTO t (id, v) VALUES (1, 0), (2, 0)");

    let (began, has_begun) = mpsc::channel();
    let (logged, is_logged) = mpsc::channel();
    let (ended, has_ended) = mpsc::channel();
    let has_ended = parking_lot::Mutex::new(has_ended);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |table, phase| {
            if table == "t" && phase == MutationTestPhase::LoggedBeforeCommit {
                let _ = logged.send(());
                // It may also wait for this writer.
                let _ = has_ended.lock().recv_timeout(Duration::from_secs(2));
            }
        })));
    let other = runtime.clone();
    let transaction = std::thread::spawn(move || {
        set_current_connection_id(82_202);
        run(&other, "BEGIN");
        assert_eq!(read_rows(&other), (2, 0));
        began.send(()).expect("the test waits");
        is_logged
            .recv_timeout(Duration::from_secs(60))
            .expect("the update did not reach the moment the test is for");
        let written = other.execute_query("UPDATE t SET v = 1 WHERE id = 1");
        let committed = other.execute_query("COMMIT");
        println!("{:?}, {:?}", written.is_ok(), committed.is_ok());
        let stored = written.is_ok() && committed.is_ok();
        let _ = other.execute_query("ROLLBACK");
        clear_current_connection_id();
        let _ = ended.send(());
        stored
    });
    has_begun
        .recv_timeout(Duration::from_secs(60))
        .expect("the other transaction");
    run(&runtime, "UPDATE t SET v = v + 7 WHERE id = 1");
    let stored = transaction.join().expect("the other transaction");
    runtime.index_store_ref().set_mutation_test_hook(None);
    assert_eq!(read_rows(&runtime), (2, 7));
    assert!(!stored, "both writers changed the same version");
}

/// A checkpoint between two parts keeps the parts that are in the log.
#[test]
fn a_checkpoint_between_two_parts_keeps_the_update() {
    for (model, name) in [(table as fn(i64) -> _, "table"), (documents, "documents")] {
        let (directory, options, runtime) = model(LARGE);
        let other = runtime.clone();
        let folder = directory.path().to_path_buf();
        let copy = tempfile::tempdir().expect("copy");
        let target = copy.path().to_path_buf();
        let parts = after_each_part(&runtime, "UPDATE t SET v = 7", move |part| {
            if part == 2 {
                // The thread of the statement, as for a large table.
                other
                    .checkpoint_for_volume_delta(|| {})
                    .expect("checkpoint");
                copy_folder(&folder, &target);
            }
        });
        assert_eq!(parts, 3, "{name}");
        assert_eq!(read_rows(&runtime), (LARGE, 7 * LARGE), "{name}");
        drop(runtime);
        let runtime = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(
            read_rows(&runtime),
            (LARGE, 7 * LARGE),
            "{name}: after a restart"
        );
        drop(runtime);
        // After a kill at that moment every row is there once.
        let killed = RedDBOptions::persistent(copy.path().join("data.rdb"));
        let runtime = RedDBRuntime::with_options(killed).expect("open the copy");
        let (rows, sum) = read_rows(&runtime);
        println!("{name}: {sum} after a kill between two parts");
        assert_eq!(rows, LARGE, "{name}");
    }
}

/// What a kill leaves of a statement that was not finished (B-829).
#[test]
#[ignore = "an UPDATE of more than 2,048 rows is not in one piece in the log yet"]
fn a_kill_between_two_parts_leaves_none_of_the_update() {
    let (directory, _, runtime) = table(LARGE);
    let before = read_rows(&runtime);
    let folder = directory.path().to_path_buf();
    let copy = tempfile::tempdir().expect("copy");
    let target = copy.path().to_path_buf();
    after_each_part(&runtime, "UPDATE t SET v = v + 7", move |part| {
        if part == 1 {
            copy_folder(&folder, &target);
        }
    });
    drop(runtime);
    let killed = RedDBOptions::persistent(copy.path().join("data.rdb"));
    let runtime = RedDBRuntime::with_options(killed).expect("open the copy");
    assert_eq!(read_rows(&runtime), before, "a part of the update survived");
}

fn copy_folder(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).expect("folder");
    for entry in std::fs::read_dir(from).expect("folder") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_folder(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy");
        }
    }
}
