//! A `COMMIT` waits for the disk without the lock of the store, so that one
//! flush serves several clients. These tests stop it inside that wait and look
//! at it from outside.

use super::index_store::MutationTestPhase::{self, TransactionWalCommitted, WaitingForDisk};
use crate::runtime::mvcc::set_current_connection_id;
use crate::{RedDBOptions, RedDBRuntime};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

const LONG: Duration = Duration::from_secs(60);
/// Long enough for a statement that doesn't have to wait.
const SHORT: Duration = Duration::from_millis(400);

/// The store that a server gets for a new path. Naming `bounded_disk_residency`
/// as `false` would select the one with the log inside of the data file.
fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped),
    )
    .expect("open")
}

/// What an HTTP or gRPC client sends for the row with `id` 2 of `d`.
const PATCH: &str = "patch row 2";
const REMOVE: &str = "delete row 2";

fn call(runtime: &RedDBRuntime, name: &str) -> Result<u64, String> {
    use crate::application::entity::{DeleteEntityInput, PatchEntityInput};
    use crate::application::ports::RuntimeEntityPort;
    let rows = runtime.db().store().get_collection("d").expect("d");
    let found = rows.query_all(|row| {
        use reddb_types::Value::{BigInt, Integer};
        let id = row.data.as_row().and_then(|row| row.get_field("id"));
        matches!(id, Some(BigInt(2) | Integer(2)))
    });
    let id = found.first().expect("a version of row 2").logical_id();
    let collection = "d".to_string();
    let changed = if name == PATCH {
        runtime
            .patch_entity(PatchEntityInput {
                collection,
                id,
                payload: crate::json!({"fields": crate::json!({"v": "x"})}),
                operations: Vec::new(),
            })
            .map(|_| true)
    } else {
        runtime
            .delete_entity(DeleteEntityInput { collection, id })
            .map(|answer| answer.deleted)
    };
    changed.map(u64::from).map_err(|error| error.to_string())
}

/// Runs `sql` as a client of its own. Returns the number of rows, or the error.
fn run(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<u64, String> {
    set_current_connection_id(client);
    if [PATCH, REMOVE].contains(&sql) {
        return call(runtime, sql);
    }
    match runtime.execute_query(sql) {
        Ok(answer) if sql.starts_with("SELECT") => Ok(answer.result.records.len() as u64),
        Ok(answer) => Ok(answer.affected_rows),
        Err(error) => Err(error.to_string()),
    }
}

fn ok(runtime: &RedDBRuntime, client: u64, sql: &str) -> u64 {
    run(runtime, client, sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// The files as a kill at this moment would leave them.
fn killed(from: &Path) -> (tempfile::TempDir, RedDBRuntime) {
    let to = tempfile::tempdir().expect("copy directory");
    for file in std::fs::read_dir(from).expect("list files") {
        let file = file.expect("file");
        if file.file_type().expect("file type").is_file() {
            std::fs::copy(file.path(), to.path().join(file.file_name())).expect("copy");
        }
    }
    let runtime = open(&to.path().join("data.rdb"));
    (to, runtime)
}

/// Client 1 commits and stops the first time it reaches `phase`. `outside` runs
/// then; the `COMMIT` goes on when it calls its last argument, or at its end.
/// Returns the answer of the `COMMIT`.
fn paused(
    runtime: &RedDBRuntime,
    phase: MutationTestPhase,
    outside: impl FnOnce(&dyn Fn()),
) -> Result<u64, String> {
    let (reached, is_reached) = mpsc::channel();
    let (go_on, may_go_on) = mpsc::channel::<()>();
    let may_go_on = Mutex::new(may_go_on);
    let first = AtomicBool::new(true);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |at, now| {
            if now == phase && at.is_empty() && first.swap(false, Ordering::SeqCst) {
                let _ = reached.send(());
                let _ = may_go_on.lock().expect("receiver").recv_timeout(LONG);
            }
        })));
    let answer = std::thread::scope(|scope| {
        let writer = scope.spawn(|| run(runtime, 1, "COMMIT"));
        is_reached
            .recv_timeout(LONG)
            .unwrap_or_else(|_| panic!("COMMIT never reached {phase:?}"));
        let release = move || {
            let _ = go_on.send(());
        };
        outside(&release);
        release();
        writer.join().expect("writer")
    });
    runtime.index_store_ref().set_mutation_test_hook(None);
    answer
}

/// The answer of client 2 to `sql`, and whether it came only after the
/// `COMMIT` could go on.
fn beside(runtime: &RedDBRuntime, sql: &str, release: &dyn Fn()) -> (Result<u64, String>, bool) {
    std::thread::scope(|scope| {
        let (done, is_done) = mpsc::channel();
        scope.spawn(move || {
            let _ = done.send(run(runtime, 2, sql));
        });
        let early = is_done.recv_timeout(SHORT).ok();
        release();
        let waited = early.is_none();
        let answer = early.unwrap_or_else(|| {
            is_done
                .recv_timeout(LONG)
                .unwrap_or_else(|_| panic!("{sql} waits for ever"))
        });
        (answer, waited)
    })
}

fn waits(runtime: &RedDBRuntime, sql: &str, release: &dyn Fn()) -> Result<u64, String> {
    let (answer, waited) = beside(runtime, sql, release);
    assert!(waited, "{sql} didn't wait: {answer:?}");
    answer
}

struct Kind {
    name: &'static str,
    setup: &'static [&'static str],
    /// What client 1 has done when it commits.
    open: &'static [&'static str],
    /// Reads rows of the transaction: how many before it, how many after.
    read: &'static str,
    before: u64,
    after: u64,
}

const TRANSACTION: &Kind = &Kind {
    name: "one table",
    setup: &[
        "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
        "CREATE INDEX d_v ON d (v) USING HASH",
        "INSERT INTO d (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    ],
    open: &[
        "BEGIN",
        "UPDATE d SET v = 'new' WHERE id = 2",
        "DELETE FROM d WHERE id = 1",
        "INSERT INTO d (id, v) VALUES (5, 'new')",
    ],
    read: "SELECT id FROM d WHERE v = 'new'",
    before: 0,
    after: 2,
};

const KINDS: &[&Kind] = &[
    TRANSACTION,
    &Kind {
        name: "two tables and a savepoint",
        setup: &[
            "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
            "CREATE TABLE e (id BIGINT PRIMARY KEY, v TEXT)",
        ],
        open: &[
            "BEGIN",
            "INSERT INTO d (id, v) VALUES (1, 'a')",
            "SAVEPOINT s",
            "INSERT INTO e (id, v) VALUES (1, 'b')",
            "RELEASE SAVEPOINT s",
            "SAVEPOINT t",
            "UPDATE d SET v = 'c' WHERE id = 1",
        ],
        read: "SELECT d.id FROM d JOIN e ON d.id = e.id",
        before: 0,
        after: 1,
    },
];

fn prepared(kind: &Kind) -> (tempfile::TempDir, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("data.rdb"));
    ok(&runtime, 9, "CREATE TABLE other (id BIGINT PRIMARY KEY)");
    for sql in kind.setup {
        ok(&runtime, 9, sql);
    }
    store_an_answer(&runtime, kind.read);
    for sql in kind.open {
        ok(&runtime, 1, sql);
    }
    (directory, runtime)
}

/// From its first stored answer on, a store logs with each write that the
/// answers before it are out of date. Every real server is in that state.
fn store_an_answer(runtime: &RedDBRuntime, sql: &str) {
    for _ in 0..200 {
        ok(runtime, 9, sql);
        if runtime.result_cache_metrics().0 > 0 {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("the answer to {sql} is never stored");
}

fn assert_rows(runtime: &RedDBRuntime, kind: &Kind, rows: u64, when: &str) {
    runtime.invalidate_result_cache();
    assert_eq!(ok(runtime, 9, kind.read), rows, "{}: {when}", kind.name);
}

/// `sql` of client 2 ends while the `COMMIT` is stopped.
fn goes_on(runtime: &RedDBRuntime, sql: &str) -> Result<u64, String> {
    std::thread::scope(|scope| {
        let (done, is_done) = mpsc::channel();
        scope.spawn(move || {
            let _ = done.send(run(runtime, 2, sql));
        });
        is_done
            .recv_timeout(LONG / 2)
            .unwrap_or_else(|_| panic!("{sql} waits for the COMMIT"))
    })
}

#[test]
fn others_write_while_a_commit_waits_for_the_disk() {
    let other = "INSERT INTO other (id) VALUES (1)";
    for kind in KINDS {
        let (_directory, runtime) = prepared(kind);
        paused(&runtime, WaitingForDisk, |_| {
            assert_eq!(goes_on(&runtime, other), Ok(1), "{}", kind.name);
        })
        .unwrap_or_else(|error| panic!("{}: {error}", kind.name));
        assert_rows(&runtime, kind, kind.after, "at the end");
    }
    for (sql, read, rows) in [
        (
            "DELETE FROM d WHERE id = 3",
            "SELECT id FROM d WHERE id = 3",
            0,
        ),
        (
            "UPDATE d SET v = 'x' WHERE id = 3",
            "SELECT id FROM d WHERE v = 'x'",
            1,
        ),
        (
            "UPDATE d SET v = 'x' WHERE id IN (3, 4)",
            "SELECT id FROM d WHERE v = 'x'",
            1,
        ),
        (
            "INSERT INTO d (id, v) VALUES (4, 'x')",
            "SELECT id FROM d WHERE v = 'x'",
            1,
        ),
    ] {
        let (directory, runtime) = prepared(TRANSACTION);
        paused(&runtime, WaitingForDisk, |_| {
            assert_eq!(goes_on(&runtime, sql), Ok(1), "{sql}");
        })
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
        for runtime in [&runtime, &killed(directory.path()).1] {
            runtime.invalidate_result_cache();
            assert_eq!(ok(runtime, 9, read), rows, "{sql}");
            assert_rows(runtime, TRANSACTION, TRANSACTION.after, sql);
        }
    }
}

#[test]
fn a_reader_sees_no_change_that_is_not_on_the_disk() {
    for kind in KINDS {
        for phase in [WaitingForDisk, TransactionWalCommitted] {
            let (_directory, runtime) = prepared(kind);
            paused(&runtime, phase, |_| {
                assert_rows(&runtime, kind, kind.before, "during the wait");
                ok(&runtime, 3, "BEGIN ISOLATION LEVEL REPEATABLE READ");
                assert_eq!(ok(&runtime, 3, kind.read), kind.before, "{}", kind.name);
            })
            .unwrap_or_else(|error| panic!("{}: {error}", kind.name));
            assert_rows(&runtime, kind, kind.after, "at the end");
            assert_eq!(ok(&runtime, 3, kind.read), kind.before, "{}", kind.name);
            ok(&runtime, 3, "COMMIT");
        }
    }
}

#[test]
fn a_kill_leaves_the_whole_transaction_or_nothing() {
    for kind in KINDS {
        // Queued, not yet written: this process holds the only copy.
        let (directory, runtime) = prepared(kind);
        paused(&runtime, WaitingForDisk, |_| {
            assert_rows(&killed(directory.path()).1, kind, kind.before, "queued");
        })
        .expect(kind.name);
        // Written, not yet visible to anybody.
        let (directory, runtime) = prepared(kind);
        paused(&runtime, TransactionWalCommitted, |_| {
            assert_rows(&killed(directory.path()).1, kind, kind.after, "written");
        })
        .expect(kind.name);
        assert_rows(&killed(directory.path()).1, kind, kind.after, "confirmed");
    }
}

/// A checkpoint must not read the end of the log with a record before it whose
/// transaction it then finds open: it would cut a confirmed `COMMIT` away.
#[test]
fn a_checkpoint_waits_for_a_commit_that_is_on_the_disk() {
    for kind in KINDS {
        let (directory, runtime) = prepared(kind);
        std::thread::scope(|scope| {
            let (done, is_done) = mpsc::channel();
            let runtime = &runtime;
            paused(runtime, TransactionWalCommitted, |release| {
                scope.spawn(move || {
                    let _ = done.send(runtime.checkpoint().map_err(|error| error.to_string()));
                });
                let early = is_done.recv_timeout(SHORT);
                release();
                assert!(early.is_err(), "{}: checkpoint: {early:?}", kind.name);
            })
            .expect(kind.name);
            is_done
                .recv_timeout(LONG)
                .expect("checkpoint ends")
                .expect("checkpoint");
        });
        let copy = killed(directory.path()).1;
        assert_rows(&copy, kind, kind.after, "after a kill");
    }
}

/// The transaction marks its number while it holds the epoch of its log lane.
/// If it needed the lock of the store for that, a checkpoint that holds this
/// lock and wants the epoch would wait for ever.
#[test]
fn a_commit_becomes_visible_without_the_lock_of_the_store() {
    for kind in KINDS {
        let (_directory, runtime) = prepared(kind);
        paused(&runtime, TransactionWalCommitted, |release| {
            let store = runtime.db().store();
            let _locked = store.vault_publication_lock.lock();
            assert_rows(&runtime, kind, kind.before, "during the wait");
            release();
            let end = std::time::Instant::now() + LONG / 2;
            loop {
                runtime.invalidate_result_cache();
                if ok(&runtime, 9, kind.read) == kind.after {
                    break;
                }
                assert!(std::time::Instant::now() < end, "{}", kind.name);
                std::thread::yield_now();
            }
        })
        .unwrap_or_else(|error| panic!("{}: {error}", kind.name));
    }
}

/// Nothing of the transaction stays, and no number stays open.
#[test]
fn a_failed_flush_undoes_the_whole_transaction() {
    for kind in KINDS {
        let (directory, runtime) = prepared(kind);
        let answer = paused(&runtime, WaitingForDisk, |_| {
            runtime.db().store().test_fail_wal_flush_after(0);
        });
        assert!(answer.is_err(), "{}: {answer:?}", kind.name);
        assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
        assert!(!runtime.snapshot_manager().any_confirming());
        for runtime in [&runtime, &killed(directory.path()).1] {
            assert_rows(runtime, kind, kind.before, "after the failed flush");
        }
    }
}

/// Whoever wants a row of the transaction waits for it. It then gets what it
/// gets right after a `COMMIT`, or an error that leaves nothing of it behind.
#[test]
fn writers_of_the_same_row_wait_for_the_commit() {
    let cases = [
        (true, "UPDATE d SET v = 'x' WHERE id = 2"),
        (true, "UPDATE d SET v = 'x' WHERE id IN (2, 3)"),
        (true, "DELETE FROM d WHERE id = 2"),
        (true, "DELETE FROM d WHERE id = 1"),
        (false, "UPDATE d SET v = 'x' WHERE id = 1"),
        (false, "UPDATE d SET v = 'x' WHERE id = 2"),
        (false, "UPDATE d SET v = 'x' WHERE id IN (2, 3)"),
        (false, "DELETE FROM d WHERE id = 1"),
        (false, "DELETE FROM d WHERE id = 2"),
        (false, PATCH),
        (false, REMOVE),
        // The key of the deleted row, of the changed one and of the new one.
        (false, "INSERT INTO d (id, v) VALUES (1, 'x')"),
        (false, "INSERT INTO d (id, v) VALUES (2, 'x')"),
        (false, "INSERT INTO d (id, v) VALUES (5, 'x')"),
        (false, "INSERT INTO d (id, v) VALUES (6, 'x'), (1, 'x')"),
        (false, "INSERT INTO d (id, v) VALUES (6, 'x'), (5, 'x')"),
        (true, "INSERT INTO d (id, v) VALUES (1, 'x')"),
        (true, "INSERT INTO d (id, v) VALUES (5, 'x')"),
        (
            false,
            "INSERT INTO d (id, v) VALUES (1, 'x') ON CONFLICT (id) DO NOTHING",
        ),
        (
            false,
            "INSERT INTO d (id, v) VALUES (5, 'x') ON CONFLICT (id) DO NOTHING",
        ),
        (
            false,
            "INSERT INTO d (id, v) VALUES (2, 'x') ON CONFLICT (id) DO UPDATE SET v = 'x'",
        ),
    ];
    let rows = |runtime: &RedDBRuntime| {
        runtime.invalidate_result_cache();
        [
            "SELECT id FROM d",
            "SELECT id FROM d WHERE v = 'x'",
            "SELECT id FROM d WHERE v = 'new'",
            "SELECT id FROM d WHERE id = 1",
            "SELECT id FROM d WHERE id = 2",
            "SELECT id FROM d WHERE id = 5",
        ]
        .map(|sql| ok(runtime, 9, sql))
    };
    let mut wrong = Vec::new();
    for (begin, sql) in cases {
        let start = |runtime: &RedDBRuntime| {
            if begin {
                ok(runtime, 2, "BEGIN");
            }
        };
        let end = |runtime: &RedDBRuntime, answer: Result<u64, String>| {
            let answer = match begin {
                true => {
                    let committed = run(runtime, 2, "COMMIT");
                    answer.and_then(|rows| committed.map(|_| rows))
                }
                false => answer,
            };
            (answer, rows(runtime))
        };
        let (_directory, runtime) = prepared(TRANSACTION);
        start(&runtime);
        ok(&runtime, 1, "COMMIT");
        let without = rows(&runtime);
        let answer = run(&runtime, 2, sql);
        let expected = end(&runtime, answer);

        let (directory, runtime) = prepared(TRANSACTION);
        start(&runtime);
        let mut answer = None;
        paused(&runtime, WaitingForDisk, |release| {
            answer = Some(beside(&runtime, sql, release));
        })
        .expect("COMMIT");
        let (answer, waited) = answer.expect("answer");
        let found = end(&runtime, answer);
        let step = format!(
            "begin: {begin}, {sql}: waited: {waited}, {found:?}, right after a COMMIT: {expected:?}"
        );
        println!("{step}");
        let same = found.0.is_ok() == expected.0.is_ok() && found.1 == expected.1;
        let refused = matches!(&found.0, Err(error) if error.contains("conflict"));
        if !waited || !same && !(refused && found.1 == without) {
            wrong.push(step.clone());
        }
        let copy = rows(&killed(directory.path()).1);
        if copy != found.1 {
            wrong.push(format!("after a kill: {copy:?}, {step}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Two transactions wrote the same row. The second one to commit learns the
/// result of the first one, which is already in the log.
#[test]
fn a_commit_waits_for_the_commit_of_the_same_row() {
    for fails in [false, true] {
        let (directory, runtime) = prepared(TRANSACTION);
        ok(&runtime, 2, "BEGIN");
        ok(&runtime, 2, "INSERT INTO other (id) VALUES (1)");
        ok(&runtime, 2, "UPDATE d SET v = 'x' WHERE id = 2");
        let mut second = None;
        let first = paused(&runtime, WaitingForDisk, |release| {
            if fails {
                runtime.db().store().test_fail_wal_flush_after(0);
            }
            second = Some(waits(&runtime, "COMMIT", release));
        });
        assert_eq!(first.is_err(), fails, "{first:?}");
        // After a failed flush the log takes no other transaction.
        assert!(matches!(second, Some(Err(_))), "{second:?}");
        let new = if fails { 0 } else { TRANSACTION.after };
        for runtime in [&runtime, &killed(directory.path()).1] {
            assert_rows(runtime, TRANSACTION, new, "at the end");
            assert_eq!(ok(runtime, 9, "SELECT id FROM d"), 3);
            assert_eq!(ok(runtime, 9, "SELECT id FROM d WHERE v = 'x'"), 0);
            assert_eq!(ok(runtime, 9, "SELECT id FROM other"), 0);
        }
        assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
    }
}

#[test]
fn a_commit_does_not_wait_for_the_commit_of_other_rows() {
    let (directory, runtime) = prepared(TRANSACTION);
    ok(&runtime, 2, "BEGIN");
    ok(&runtime, 2, "UPDATE d SET v = 'x' WHERE id = 3");
    paused(&runtime, WaitingForDisk, |_| {
        let answer = goes_on(&runtime, "COMMIT");
        assert!(answer.is_ok(), "{answer:?}");
        assert_rows(&runtime, TRANSACTION, 0, "during the wait");
    })
    .expect("the first commit");
    for runtime in [&runtime, &killed(directory.path()).1] {
        assert_rows(runtime, TRANSACTION, TRANSACTION.after, "at the end");
        assert_eq!(ok(runtime, 9, "SELECT id FROM d WHERE v = 'x'"), 1);
    }
}

/// The records of four clients are in the log when its flush fails. Each of
/// them gets an error, and none of the four is there then or after a kill.
#[test]
fn a_failed_flush_reaches_every_client_behind_it() {
    let clients = [1_u64, 2, 3, 4];
    let (directory, runtime) = prepared(TRANSACTION);
    ok(&runtime, 1, "ROLLBACK");
    for client in clients {
        let id = 10 + client;
        ok(&runtime, client, "BEGIN");
        let sql = format!("INSERT INTO d (id, v) VALUES ({id}, 'new')");
        ok(&runtime, client, &sql);
    }
    ok(&runtime, 2, "UPDATE d SET v = 'new' WHERE id = 2");
    ok(&runtime, 3, "DELETE FROM d WHERE id = 3");
    let (reached, is_reached) = mpsc::channel();
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let hook_gate = Arc::clone(&gate);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, now| {
            if now == WaitingForDisk {
                let _ = reached.send(());
                let open = hook_gate.0.lock().expect("gate");
                let _ = hook_gate.1.wait_timeout_while(open, LONG, |open| !*open);
            }
        })));
    std::thread::scope(|scope| {
        let runtime = &runtime;
        let commits = clients.map(|client| scope.spawn(move || run(runtime, client, "COMMIT")));
        for _ in clients {
            is_reached.recv_timeout(LONG).expect("all four wait");
        }
        runtime.db().store().test_fail_wal_flush_after(0);
        *gate.0.lock().expect("gate") = true;
        gate.1.notify_all();
        for commit in commits {
            let answer = commit.join().expect("client");
            assert!(answer.is_err(), "{answer:?}");
        }
    });
    runtime.index_store_ref().set_mutation_test_hook(None);
    assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
    assert!(!runtime.snapshot_manager().any_confirming());
    for runtime in [&runtime, &killed(directory.path()).1] {
        assert_rows(runtime, TRANSACTION, 0, "after the failed flush");
        assert_eq!(ok(runtime, 9, "SELECT id FROM d"), 3);
    }
}

#[test]
fn definition_commands_wait_for_a_commit() {
    for (sql, left) in [
        ("DROP TABLE d", None),
        ("DROP COLLECTION d", None),
        ("TRUNCATE TABLE d", Some(0)),
        ("ALTER TABLE d ADD COLUMN w INT DEFAULT 7", Some(3)),
        ("CREATE INDEX d_w ON d (v) USING BTREE", Some(3)),
    ] {
        let (directory, runtime) = prepared(TRANSACTION);
        paused(&runtime, WaitingForDisk, |release| {
            waits(&runtime, sql, release).unwrap_or_else(|error| panic!("{sql}: {error}"));
        })
        .expect("COMMIT");
        runtime.invalidate_result_cache();
        for runtime in [&runtime, &killed(directory.path()).1] {
            let found = run(runtime, 9, "SELECT id FROM d").ok();
            assert_eq!(found, left, "{sql}");
        }
    }
}

/// The number of the transaction is still open, so its old rows are live.
#[test]
fn vacuum_keeps_the_rows_that_a_commit_has_not_confirmed() {
    let (directory, runtime) = prepared(TRANSACTION);
    paused(&runtime, WaitingForDisk, |_| {
        assert!(runtime.snapshot_manager().oldest_active_xid().is_some());
        ok(&runtime, 2, "VACUUM d");
        assert_rows(&runtime, TRANSACTION, TRANSACTION.before, "after VACUUM");
        assert_eq!(ok(&runtime, 9, "SELECT id FROM d"), 3);
    })
    .expect("COMMIT");
    for runtime in [&runtime, &killed(directory.path()).1] {
        assert_rows(runtime, TRANSACTION, TRANSACTION.after, "at the end");
    }
}

/// These keep the lock of the store: a serializable transaction, one with a
/// message in a queue, one in a table that keeps its history.
#[test]
fn other_transactions_keep_the_lock_of_the_store() {
    for (setup, begin, write) in [
        (
            &["CREATE TABLE q (id BIGINT PRIMARY KEY)"][..],
            "BEGIN ISOLATION LEVEL SERIALIZABLE",
            "INSERT INTO q (id) VALUES (1)",
        ),
        (&["CREATE QUEUE q"][..], "BEGIN", "QUEUE PUSH q 'message'"),
        (
            &[
                "CREATE TABLE q (id BIGINT PRIMARY KEY)",
                "ALTER TABLE q SET VERSIONED = true",
            ][..],
            "BEGIN",
            "INSERT INTO q (id) VALUES (1)",
        ),
    ] {
        let (_directory, runtime) = prepared(TRANSACTION);
        ok(&runtime, 1, "ROLLBACK");
        for sql in setup {
            ok(&runtime, 1, sql);
        }
        ok(&runtime, 1, begin);
        ok(&runtime, 1, write);
        let waited = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&waited);
        runtime
            .index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |_, now| {
                if now == WaitingForDisk {
                    seen.store(true, Ordering::SeqCst);
                }
            })));
        ok(&runtime, 1, "COMMIT");
        runtime.index_store_ref().set_mutation_test_hook(None);
        assert!(!waited.load(Ordering::SeqCst), "{write}");
    }
}

/// Nobody clears the stored answers here, unlike in the other tests.
#[test]
fn stored_answers_follow_the_commit() {
    for fails in [false, true] {
        for kind in KINDS {
            let (_directory, runtime) = prepared(kind);
            let read_twice = || [(); 2].map(|()| ok(&runtime, 9, kind.read));
            let answer = paused(&runtime, WaitingForDisk, |_| {
                assert_eq!(read_twice(), [kind.before; 2], "{}: wait", kind.name);
                if fails {
                    runtime.db().store().test_fail_wal_flush_after(0);
                }
            });
            assert_eq!(answer.is_err(), fails, "{}: {answer:?}", kind.name);
            let rows = if fails { kind.before } else { kind.after };
            assert_eq!(read_twice(), [rows; 2], "{}: fails: {fails}", kind.name);
        }
    }
}

/// Counts the flushes: with right answers only, nobody would notice that each
/// `COMMIT` has gone back to a flush of its own.
#[test]
fn commits_of_eight_clients_share_their_flushes() {
    const CLIENTS: u64 = 8;
    const ROUNDS: u64 = 5;
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("data.rdb"));
    let table = "CREATE TABLE d (id BIGINT PRIMARY KEY, n BIGINT)";
    ok(&runtime, 9, table);
    for id in 0..2 * CLIENTS {
        let sql = format!("INSERT INTO d (id, n) VALUES ({id}, 0)");
        ok(&runtime, 9, &sql);
    }
    store_an_answer(&runtime, "SELECT id FROM d WHERE n = 7");
    // The records of all eight are in the log before one of them waits.
    let arrived = Arc::new((Mutex::new(0_u64), std::sync::Condvar::new()));
    let seen = Arc::clone(&arrived);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, now| {
            if now == WaitingForDisk {
                let mut count = seen.0.lock().expect("count");
                *count += 1;
                let all = count.div_ceil(CLIENTS) * CLIENTS;
                seen.1.notify_all();
                let _ = seen.1.wait_timeout_while(count, LONG, |count| *count < all);
            }
        })));
    let before = runtime.db().store().wal_fsync_count();
    for _ in 0..ROUNDS {
        std::thread::scope(|scope| {
            for client in 0..CLIENTS {
                let runtime = &runtime;
                scope.spawn(move || {
                    ok(runtime, 10 + client, "BEGIN");
                    for id in [client, client + CLIENTS] {
                        let sql = format!("UPDATE d SET n = n + 1 WHERE id = {id}");
                        assert_eq!(ok(runtime, 10 + client, &sql), 1);
                    }
                    ok(runtime, 10 + client, "COMMIT");
                });
            }
        });
    }
    let flushes = runtime.db().store().wal_fsync_count() - before;
    runtime.index_store_ref().set_mutation_test_hook(None);
    let commits = CLIENTS * ROUNDS;
    println!("{commits} commits, {flushes} flushes");
    assert_eq!(*arrived.0.lock().expect("count"), commits);
    assert!(flushes * 2 < commits, "{flushes} for {commits} commits");
    for runtime in [&runtime, &killed(directory.path()).1] {
        let sql = format!("SELECT id FROM d WHERE n = {ROUNDS}");
        assert_eq!(ok(runtime, 9, &sql), 2 * CLIENTS);
    }
}
