//! COMMIT waits for the disk without the lock of the store, so transactions
//! share a flush (B-1203). Until the flush nobody sees or hears of one, and
//! nobody may change the same row beside it.

use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use super::MutationTestPhase;
use crate::api::DurabilityMode;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::path::Path;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;

const LONG: Duration = Duration::from_secs(30);

type Answer = Result<Vec<i64>, String>;

fn open(directory: &Path) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.join("data.rdb"))
            .with_durability_mode(DurabilityMode::WalDurableGrouped),
    )
    .expect("runtime");
    // The first statement that could use the answer cache writes a row for it.
    // No test here is about that write.
    run(&rt, 1, "SELECT 1").expect("first statement");
    rt
}

/// A database with the tables `t (id, v)` and `other (id, v)`. Both have a row:
/// the first one of a table also creates an index and waits for that.
fn with_tables(directory: &Path) -> RedDBRuntime {
    let rt = open(directory);
    for sql in [
        "CREATE TABLE t (id INTEGER, v INTEGER)",
        "CREATE TABLE other (id INTEGER, v INTEGER)",
        "INSERT INTO t (id, v) VALUES (1, 0)",
        "INSERT INTO other (id, v) VALUES (1, 0)",
    ] {
        run(&rt, 1, sql).expect(sql);
    }
    rt
}

/// Runs a statement. The answer has the values of the column `v`.
fn run(rt: &RedDBRuntime, connection: u64, sql: &str) -> Answer {
    set_current_connection_id(connection);
    let result = rt.execute_query(sql);
    clear_current_connection_id();
    let result = result.map_err(|error| error.to_string())?;
    let values = result.result.records.iter();
    let values = values.filter_map(|record| match record.get("v") {
        Some(Value::Integer(value)) => Some(*value),
        _ => None,
    });
    Ok(values.collect())
}

fn ask(rt: &RedDBRuntime, connection: u64, sql: &str) -> Receiver<Answer> {
    let (send, receive) = channel();
    let (rt, sql) = (rt.clone(), sql.to_string());
    std::thread::spawn(move || {
        let answer = run(&rt, connection, &sql);
        // The test opens the files again after the last answer.
        drop(rt);
        let _ = send.send(answer);
    });
    receive
}

/// A transaction that has done `statements` and is still open.
fn begin(rt: &RedDBRuntime, connection: u64, statements: &[&str]) {
    for sql in ["BEGIN"].iter().chain(statements) {
        run(rt, connection, sql).expect(sql);
    }
}

/// Tells of every COMMIT whose changes are in the queue of the log.
fn queued(rt: &RedDBRuntime) -> Receiver<()> {
    let (send, receive) = channel();
    let send = parking_lot::Mutex::new(send);
    rt.index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == MutationTestPhase::TransactionQueued {
                let _ = send.lock().send(());
            }
        })));
    receive
}

#[track_caller]
fn silent(answer: &Receiver<Answer>) {
    let heard = answer.recv_timeout(Duration::from_millis(300));
    assert!(
        matches!(heard, Err(RecvTimeoutError::Timeout)),
        "an answer before the flush: {heard:?}"
    );
}

#[track_caller]
fn stored(answer: Receiver<Answer>) {
    answer.recv_timeout(LONG).expect("answer").expect("stored");
}

fn values(rt: &RedDBRuntime, table: &str) -> Vec<i64> {
    let sql = format!("SELECT v FROM {table}");
    let mut values = run(rt, 99, &sql).expect("values");
    values.sort_unstable();
    values
}

#[test]
fn transactions_wait_for_the_same_flush() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = with_tables(directory.path());
    for client in 2..10 {
        let insert = format!("INSERT INTO t (id, v) VALUES ({client}, {client})");
        begin(&rt, client, &[&insert]);
    }
    let in_queue = queued(&rt);
    let store = rt.db().store();
    let disk = store.test_hold_wal();
    let commits: Vec<_> = (2..10).map(|client| ask(&rt, client, "COMMIT")).collect();
    for _ in 2..10 {
        in_queue
            .recv_timeout(LONG)
            .expect("a COMMIT waits for the lock of another one");
    }
    // A single statement goes on as well.
    let rows = store.get_collection("other").expect("other");
    let before = rows.count();
    let insert = ask(&rt, 10, "INSERT INTO other (id, v) VALUES (2, 1)");
    let end = std::time::Instant::now() + LONG;
    while rows.count() == before {
        assert!(std::time::Instant::now() < end, "the INSERT waits");
        std::thread::sleep(Duration::from_millis(1));
    }
    for answer in commits.iter().chain([&insert]) {
        silent(answer);
    }
    assert_eq!(values(&rt, "t"), [0], "seen before the flush");
    drop(disk);
    for answer in commits.into_iter().chain([insert]) {
        stored(answer);
    }
    let all: Vec<i64> = [0].into_iter().chain(2..10).collect();
    assert_eq!(values(&rt, "t"), all);
    drop((rows, store, rt));
    let rt = open(directory.path());
    assert_eq!(values(&rt, "t"), all);
    assert_eq!(values(&rt, "other"), [0, 1]);
}

#[test]
fn nobody_changes_a_row_of_a_transaction_that_waits_for_the_disk() {
    for change in [
        "UPDATE t SET v = v + 10 WHERE id = 1",
        "DELETE FROM t WHERE id = 1",
    ] {
        let directory = tempfile::tempdir().expect("directory");
        let rt = with_tables(directory.path());
        begin(&rt, 2, &["UPDATE t SET v = v + 1 WHERE id = 1"]);
        begin(&rt, 3, &[change]);
        begin(&rt, 4, &["SELECT v FROM t"]);
        begin(&rt, 5, &[]);
        let in_queue = queued(&rt);
        let store = rt.db().store();
        let disk = store.test_hold_wal();
        let first = ask(&rt, 2, "COMMIT");
        in_queue.recv_timeout(LONG).expect("queued");
        // One that changed the row before, one that has read it, and one that
        // has done nothing yet. What they take back waits for the disk too.
        let second = ask(&rt, 3, "COMMIT");
        let others = [4, 5].map(|client| {
            let (send, receive) = channel();
            let rt = rt.clone();
            std::thread::spawn(move || {
                let answer = run(&rt, client, change).and_then(|_| run(&rt, client, "COMMIT"));
                let _ = run(&rt, client, "ROLLBACK");
                drop(rt);
                let _ = send.send(answer);
            });
            receive
        });
        assert!(
            in_queue.recv_timeout(Duration::from_millis(500)).is_err(),
            "a second change of the row is in the log"
        );
        silent(&first);
        drop(disk);
        stored(first);
        let refused = second.recv_timeout(LONG).expect("answer");
        let error = refused.expect_err("both changed the row");
        assert!(error.contains("serialization conflict"), "{error}");
        for other in others {
            let refused = other.recv_timeout(LONG).expect("answer");
            assert!(refused.is_err(), "{change}: {refused:?}");
        }
        assert_eq!(values(&rt, "t"), [1], "{change}");
        drop((store, rt));
        assert_eq!(values(&open(directory.path()), "t"), [1], "{change}");
    }
}

/// A single statement has waited for the disk without the lock before.
#[test]
fn a_transaction_does_not_replace_a_single_update_that_waits_for_the_disk() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = with_tables(directory.path());
    let store = rt.db().store();
    let rows = store.get_collection("t").expect("t");
    let disk = store.test_hold_wal();
    let versions = rows.count();
    let single = ask(&rt, 2, "UPDATE t SET v = v + 1 WHERE id = 1");
    let end = std::time::Instant::now() + LONG;
    while rows.count() == versions {
        assert!(std::time::Instant::now() < end, "the UPDATE waits");
        std::thread::sleep(Duration::from_millis(1));
    }
    let (send, transaction) = channel();
    let other = rt.clone();
    std::thread::spawn(move || {
        let change = "UPDATE t SET v = v + 1 WHERE id = 1";
        let result = ["BEGIN", change, "COMMIT"]
            .into_iter()
            .try_for_each(|sql| run(&other, 3, sql).map(drop));
        let _ = run(&other, 3, "ROLLBACK");
        let _ = send.send(result);
    });
    // Enough for the COMMIT to get as far as it can.
    std::thread::sleep(Duration::from_millis(500));
    drop(disk);
    stored(single);
    let transaction = transaction.recv_timeout(LONG).expect("answer");
    let changes = 1 + i64::from(transaction.is_ok());
    assert_eq!(values(&rt, "t"), [changes], "{transaction:?}");
}

#[test]
fn after_a_failed_flush_nothing_of_the_transactions_is_left() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = with_tables(directory.path());
    let insert = "INSERT INTO other (id, v) VALUES (2, 5)";
    begin(&rt, 2, &["UPDATE t SET v = 5 WHERE id = 1", insert]);
    begin(&rt, 3, &["INSERT INTO t (id, v) VALUES (3, 6)"]);
    begin(&rt, 4, &["DELETE FROM other WHERE id = 1"]);
    let in_queue = queued(&rt);
    let store = rt.db().store();
    let mut disk = store.test_hold_wal();
    let commits = [2, 3, 4].map(|client| ask(&rt, client, "COMMIT"));
    for _ in &commits {
        in_queue.recv_timeout(LONG).expect("queued");
    }
    disk.test_fail_flush_after(0);
    drop(disk);
    for commit in commits {
        let answer = commit.recv_timeout(LONG).expect("answer");
        assert!(answer.is_err(), "{answer:?}");
    }
    let tables = |rt: &RedDBRuntime| (values(rt, "t"), values(rt, "other"));
    assert_eq!(tables(&rt), (vec![0], vec![0]));
    // The log may miss something in the middle now: nothing more goes into it.
    assert!(run(&rt, 5, insert).is_err());
    assert!(rt.checkpoint().is_err());
    drop((store, rt));
    assert_eq!(tables(&open(directory.path())), (vec![0], vec![0]));
}

/// The save cuts the log. What it doesn't save itself must stay there.
#[test]
fn a_checkpoint_beside_a_waiting_commit_loses_nothing() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = with_tables(directory.path());
    rt.checkpoint().expect("the tables are on disk");
    let changes = [
        "UPDATE t SET v = 7 WHERE id = 1",
        "INSERT INTO t (id, v) VALUES (2, 8)",
        "SAVEPOINT kept",
        "INSERT INTO t (id, v) VALUES (3, 9)",
        "RELEASE SAVEPOINT kept",
        "SAVEPOINT undone",
        "INSERT INTO t (id, v) VALUES (4, 10)",
        "ROLLBACK TO SAVEPOINT undone",
        "DELETE FROM other WHERE id = 1",
    ];
    begin(&rt, 2, &changes);
    begin(&rt, 3, &["INSERT INTO t (id, v) VALUES (5, 11)"]);
    let in_queue = queued(&rt);
    let store = rt.db().store();
    let disk = store.test_hold_wal();
    let commit = ask(&rt, 2, "COMMIT");
    in_queue.recv_timeout(LONG).expect("queued");
    let saver = rt.clone();
    let save = std::thread::spawn(move || saver.checkpoint().map_err(|error| error.to_string()));
    // A client that goes away can't take back what is in the log.
    let gone = rt.clone();
    let gone = std::thread::spawn(move || gone.rollback_connection(2).map(drop));
    std::thread::sleep(Duration::from_millis(300));
    assert!(!save.is_finished(), "saved before the flush");
    begin(&rt, 4, &["SELECT v FROM other"]);
    silent(&commit);
    drop(disk);
    stored(commit);
    save.join().expect("save").expect("saved");
    gone.join().expect("gone").expect("nothing to roll back");
    let expected = || (vec![7, 8, 9], Vec::<i64>::new());
    let tables = |rt: &RedDBRuntime| (values(rt, "t"), values(rt, "other"));
    assert_eq!(tables(&rt), expected());
    // One that began beside it has the whole state from before.
    for table in ["t", "other"] {
        let sql = format!("SELECT v FROM {table}");
        assert_eq!(run(&rt, 4, &sql), Ok(vec![0]), "{table}");
    }
    run(&rt, 4, "ROLLBACK").expect("end");
    // As after a kill: the other transaction is still open.
    let copy = tempfile::tempdir().expect("copy");
    for file in std::fs::read_dir(directory.path()).expect("files") {
        let file = file.expect("file");
        if file.file_type().expect("type").is_file() {
            std::fs::copy(file.path(), copy.path().join(file.file_name())).expect("copy");
        }
    }
    assert_eq!(tables(&open(copy.path())), expected());
}

/// Transfers between a few rows, with saves in between: the sum stays, and
/// every confirmed transfer is counted.
#[test]
fn many_transactions_on_the_same_rows_keep_the_sum() {
    const CLIENTS: u64 = 8;
    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE TABLE t (id INTEGER, v INTEGER)").expect("table");
    for id in 0..4 {
        run(&rt, 1, &format!("INSERT INTO t (id, v) VALUES ({id}, 100)")).expect("row");
    }
    run(&rt, 1, "CREATE TABLE done (id INTEGER, v INTEGER)").expect("table");
    let confirmed: usize = std::thread::scope(|scope| {
        let clients: Vec<_> = (0..CLIENTS)
            .map(|client| {
                let rt = &rt;
                scope.spawn(move || {
                    let mut confirmed = 0;
                    for n in 0..40 {
                        let (from, to) = ((client + n) % 4, (client + n + 1) % 4);
                        let note = client * 100 + n;
                        let statements = [
                            "BEGIN".to_string(),
                            format!("UPDATE t SET v = v - 1 WHERE id = {from}"),
                            format!("UPDATE t SET v = v + 1 WHERE id = {to}"),
                            format!("INSERT INTO done (id, v) VALUES ({note}, 1)"),
                            "COMMIT".to_string(),
                        ];
                        let done = statements
                            .iter()
                            .try_for_each(|sql| run(rt, client + 2, sql).map(drop));
                        if done.is_ok() {
                            confirmed += 1;
                        } else {
                            let _ = run(rt, client + 2, "ROLLBACK");
                        }
                        if n % 8 == client {
                            rt.checkpoint().expect("checkpoint");
                        }
                    }
                    confirmed
                })
            })
            .collect();
        clients
            .into_iter()
            .map(|client| client.join().expect("client"))
            .sum()
    });
    assert!(confirmed > 0);
    let check = |rt: &RedDBRuntime| {
        let accounts = values(rt, "t");
        assert_eq!((accounts.len(), accounts.iter().sum()), (4, 400));
        assert_eq!(values(rt, "done").len(), confirmed);
    };
    check(&rt);
    drop(rt);
    check(&open(directory.path()));
}
