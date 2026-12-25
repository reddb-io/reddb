//! A statement waits for the disk without the lock of the whole store. These
//! tests stop a writer inside that wait and look at it from outside.
use super::index_store::MutationTestPhase::{
    self, DeleteVisibilityCommitted, LoggedBeforeCommit, WaitingForDisk,
};
use crate::runtime::mvcc::set_current_connection_id;
use crate::{RedDBOptions, RedDBRuntime};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

const LONG: Duration = Duration::from_secs(60);
/// Long enough for a statement that doesn't have to wait.
const SHORT: Duration = Duration::from_millis(400);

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

/// Client 1 runs `sql` and stops the first time `collection` reaches `phase`.
/// `outside` runs then; the writer goes on when it calls its last argument, or
/// at its end. Returns the writer's answer.
fn paused(
    runtime: &RedDBRuntime,
    collection: &'static str,
    phase: MutationTestPhase,
    sql: &str,
    outside: impl FnOnce(&dyn Fn()),
) -> Result<u64, String> {
    let (reached, is_reached) = mpsc::channel();
    let (go_on, may_go_on) = mpsc::channel::<()>();
    let may_go_on = Mutex::new(may_go_on);
    let first = AtomicBool::new(true);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |at, now| {
            if now == phase && at == collection && first.swap(false, Ordering::SeqCst) {
                let _ = reached.send(());
                let _ = may_go_on.lock().expect("receiver").recv_timeout(LONG);
            }
        })));
    let answer = std::thread::scope(|scope| {
        let writer = scope.spawn(|| run(runtime, 1, sql));
        is_reached
            .recv_timeout(LONG)
            .unwrap_or_else(|_| panic!("{sql} never reached {phase:?}"));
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

/// `sql` of client 2 doesn't end while the writer is stopped, and ends after.
/// Returns its answer.
fn waits(runtime: &RedDBRuntime, sql: &str, release: &dyn Fn()) -> Result<u64, String> {
    std::thread::scope(|scope| {
        let (done, is_done) = mpsc::channel();
        scope.spawn(move || {
            let _ = done.send(run(runtime, 2, sql));
        });
        if let Ok(answer) = is_done.recv_timeout(SHORT) {
            release();
            panic!("{sql} didn't wait: {answer:?}");
        }
        release();
        is_done
            .recv_timeout(LONG)
            .unwrap_or_else(|_| panic!("{sql} waits for ever"))
    })
}

/// One kind of statement that used to wait for the disk with the store locked.
struct Kind {
    name: &'static str,
    setup: &'static [&'static str],
    /// What the writer runs before, in a transaction.
    open: &'static [&'static str],
    sql: &'static str,
    /// Reads the rows of the statement: how many before it, how many after.
    read: &'static str,
    before: u64,
    after: u64,
}

const KINDS: &[Kind] = &[
    Kind {
        name: "one row",
        setup: &[
            "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
            "INSERT INTO d (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        ],
        open: &[],
        sql: "DELETE FROM d WHERE id = 2",
        read: "SELECT id FROM d",
        before: 3,
        after: 2,
    },
    Kind {
        name: "a row read through an index",
        setup: &[
            "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
            "CREATE INDEX d_v ON d (v) USING BTREE",
            "INSERT INTO d (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'b')",
        ],
        open: &[],
        sql: "DELETE FROM d WHERE v = 'b'",
        read: "SELECT id FROM d WHERE v = 'b'",
        before: 2,
        after: 0,
    },
    Kind {
        name: "an update of two rows",
        setup: &[
            "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
            "INSERT INTO d (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        ],
        open: &[],
        sql: "UPDATE d SET v = 'new' WHERE id IN (1, 2)",
        read: "SELECT id FROM d WHERE v = 'new'",
        before: 0,
        after: 2,
    },
    Kind {
        name: "a document with a unique index",
        setup: &[
            "CREATE DOCUMENT d",
            "CREATE UNIQUE INDEX d_code ON d (code) USING HASH",
            r#"INSERT INTO d DOCUMENT VALUES ({"code":1,"v":"a"})"#,
        ],
        open: &[],
        sql: r#"INSERT INTO d DOCUMENT VALUES ({"code":2,"v":"b"})"#,
        read: "SELECT code FROM d",
        before: 1,
        after: 2,
    },
    Kind {
        name: "two documents",
        setup: &["CREATE DOCUMENT d"],
        open: &[],
        sql: r#"INSERT INTO d DOCUMENT VALUES ({"code":1}), ({"code":2})"#,
        read: "SELECT code FROM d",
        before: 0,
        after: 2,
    },
    Kind {
        name: "a new document with ON CONFLICT",
        setup: &[
            "CREATE DOCUMENT d",
            "CREATE UNIQUE INDEX d_code ON d (code) USING HASH",
        ],
        open: &[],
        sql: r#"INSERT INTO d DOCUMENT VALUES ({"code":1,"v":"a"}) ON CONFLICT (code) DO UPDATE SET v = 'b'"#,
        read: "SELECT code FROM d WHERE v = 'a'",
        before: 0,
        after: 1,
    },
    Kind {
        name: "a transaction",
        setup: &[
            "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
            "INSERT INTO d (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        ],
        open: &[
            "BEGIN",
            "UPDATE d SET v = 'new' WHERE id = 2",
            "DELETE FROM d WHERE id = 1",
            "INSERT INTO d (id, v) VALUES (5, 'new')",
        ],
        sql: "COMMIT",
        read: "SELECT id FROM d WHERE v = 'new'",
        before: 0,
        after: 2,
    },
    Kind {
        name: "a transaction with two tables and a savepoint",
        setup: &[
            "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
            "CREATE TABLE e (id BIGINT PRIMARY KEY, v TEXT)",
        ],
        open: &[
            "BEGIN",
            "INSERT INTO d (id, v) VALUES (1, 'a')",
            "SAVEPOINT s",
            "INSERT INTO e (id, v) VALUES (1, 'b')",
        ],
        sql: "COMMIT",
        read: "SELECT d.id FROM d JOIN e ON d.id = e.id",
        before: 0,
        after: 1,
    },
];
const TRANSACTION: &Kind = &KINDS[6];

/// These waited without the lock of the store before, but kept the lock of
/// their table. The log keeps their numbers apart from the epoch of a lane.
const ONE_ROW: &[Kind] = &[
    Kind {
        name: "an update of one row",
        setup: &[
            "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
            "INSERT INTO d (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        ],
        open: &[],
        sql: "UPDATE d SET v = 'new' WHERE id = 2",
        read: "SELECT id FROM d WHERE v = 'new'",
        before: 0,
        after: 1,
    },
    Kind {
        name: "an update of one row with a function",
        setup: &[
            "CREATE TABLE d (id BIGINT PRIMARY KEY, v TEXT)",
            "INSERT INTO d (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        ],
        open: &[],
        sql: "UPDATE d SET v = LOWER('NEW') WHERE id = 2",
        read: "SELECT id FROM d WHERE v = 'new'",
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
    for sql in kind.open {
        ok(&runtime, 1, sql);
    }
    (directory, runtime)
}

fn assert_rows(runtime: &RedDBRuntime, kind: &Kind, rows: u64, when: &str) {
    runtime.invalidate_result_cache();
    assert_eq!(ok(runtime, 9, kind.read), rows, "{}: {when}", kind.name);
}

#[test]
fn others_write_while_a_statement_waits_for_the_disk() {
    for kind in KINDS.iter().chain(ONE_ROW) {
        let (_directory, runtime) = prepared(kind);
        paused(&runtime, "d", WaitingForDisk, kind.sql, |_| {
            std::thread::scope(|scope| {
                let (done, is_done) = mpsc::channel();
                let runtime = &runtime;
                scope.spawn(move || {
                    let _ = done.send(run(runtime, 2, "INSERT INTO other (id) VALUES (1)"));
                });
                let answer = is_done.recv_timeout(LONG / 2);
                assert_eq!(answer, Ok(Ok(1)), "{}", kind.name);
            });
        })
        .unwrap_or_else(|error| panic!("{}: {error}", kind.name));
        assert_rows(&runtime, kind, kind.after, "at the end");
    }
}

/// The statement releases the lock of its table too, once it is in the log.
#[test]
fn others_write_other_rows_of_the_same_table_meanwhile() {
    for kind in [&KINDS[0], &KINDS[2], TRANSACTION, &ONE_ROW[0], &ONE_ROW[1]] {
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
            // Without a value for each column: this one locks the table.
            (
                "INSERT INTO d (id) VALUES (4)",
                "SELECT id FROM d WHERE id = 4",
                1,
            ),
        ] {
            let (directory, runtime) = prepared(kind);
            paused(&runtime, "d", WaitingForDisk, kind.sql, |_| {
                std::thread::scope(|scope| {
                    let (done, is_done) = mpsc::channel();
                    let runtime = &runtime;
                    scope.spawn(move || {
                        let _ = done.send(run(runtime, 2, sql));
                    });
                    let answer = is_done.recv_timeout(LONG / 2);
                    assert_eq!(answer, Ok(Ok(1)), "{}, {sql}", kind.name);
                });
            })
            .unwrap_or_else(|error| panic!("{}, {sql}: {error}", kind.name));
            for runtime in [&runtime, &killed(directory.path()).1] {
                runtime.invalidate_result_cache();
                assert_eq!(ok(runtime, 9, read), rows, "{}, {sql}", kind.name);
            }
        }
    }
}

#[test]
fn a_reader_sees_no_change_that_is_not_on_the_disk() {
    for kind in KINDS.iter().chain(ONE_ROW) {
        for phase in [WaitingForDisk, LoggedBeforeCommit] {
            let (_directory, runtime) = prepared(kind);
            paused(&runtime, "d", phase, kind.sql, |_| {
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
fn a_kill_leaves_the_whole_statement_or_nothing() {
    for kind in KINDS.iter().chain(ONE_ROW) {
        // Queued, not yet written: this process holds the only copy.
        let (directory, runtime) = prepared(kind);
        paused(&runtime, "d", WaitingForDisk, kind.sql, |_| {
            assert_rows(&killed(directory.path()).1, kind, kind.before, "queued");
        })
        .expect(kind.name);
        // Written, not yet visible to anybody.
        let (directory, runtime) = prepared(kind);
        paused(&runtime, "d", LoggedBeforeCommit, kind.sql, |_| {
            assert_rows(&killed(directory.path()).1, kind, kind.after, "written");
        })
        .expect(kind.name);
        assert_rows(&killed(directory.path()).1, kind, kind.after, "confirmed");
    }
}

/// More rows than one chunk: still one batch in the log.
#[test]
fn a_kill_never_leaves_a_part_of_a_large_deletion() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("data.rdb"));
    ok(&runtime, 9, "CREATE TABLE d (id BIGINT PRIMARY KEY)");
    let values: Vec<String> = (0..6_000).map(|id| format!("({id})")).collect();
    for values in values.chunks(1_000) {
        let sql = format!("INSERT INTO d (id) VALUES {}", values.join(", "));
        ok(&runtime, 9, &sql);
    }
    let sql = "DELETE FROM d WHERE id < 5000";
    paused(&runtime, "d", WaitingForDisk, sql, |_| {
        let rows = ok(&killed(directory.path()).1, 9, "SELECT id FROM d");
        assert_eq!(rows, 6_000, "queued");
    })
    .expect("deletion");
    let rows = ok(&killed(directory.path()).1, 9, "SELECT id FROM d");
    assert_eq!(rows, 1_000, "confirmed");
}

/// A checkpoint must not read the end of the log with a record before it whose
/// transaction it then finds open: it would cut a confirmed statement away.
#[test]
fn a_checkpoint_waits_for_a_statement_that_is_on_the_disk() {
    for kind in KINDS {
        let (directory, runtime) = prepared(kind);
        std::thread::scope(|scope| {
            let (done, is_done) = mpsc::channel();
            let runtime = &runtime;
            paused(runtime, "d", LoggedBeforeCommit, kind.sql, |release| {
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
        assert_rows(
            &killed(directory.path()).1,
            kind,
            kind.after,
            "after a kill",
        );
    }
}

/// A writer marks its number while it holds the epoch of its log lane. If it
/// needed the lock of the store for that, a checkpoint that holds this lock and
/// wants the epoch would wait for ever.
#[test]
fn a_statement_becomes_visible_without_the_lock_of_the_store() {
    for kind in KINDS {
        let (_directory, runtime) = prepared(kind);
        paused(&runtime, "d", LoggedBeforeCommit, kind.sql, |release| {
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

/// The flush of any of these statements fails: nothing of it stays.
#[test]
fn a_failed_flush_undoes_the_whole_statement() {
    for kind in KINDS.iter().chain(ONE_ROW) {
        let (directory, runtime) = prepared(kind);
        let answer = paused(&runtime, "d", WaitingForDisk, kind.sql, |_| {
            runtime.db().store().test_fail_wal_flush_after(0);
        });
        assert!(answer.is_err(), "{}: {answer:?}", kind.name);
        assert_rows(&runtime, kind, kind.before, "after the failed flush");
        assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
        assert_rows(
            &killed(directory.path()).1,
            kind,
            kind.before,
            "after a kill",
        );
    }
}

/// The saved index still has the entry of the deleted row. Its key is free.
#[test]
fn a_kill_before_the_index_entries_are_removed_frees_the_key() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("data.rdb"));
    ok(
        &runtime,
        9,
        "CREATE TABLE d (id BIGINT PRIMARY KEY, mail TEXT UNIQUE)",
    );
    ok(
        &runtime,
        9,
        "INSERT INTO d (id, mail) VALUES (1, 'a'), (2, 'b')",
    );
    runtime.checkpoint().expect("save the rows");
    let sql = "DELETE FROM d WHERE id = 2";
    let mut copies = Vec::new();
    paused(&runtime, "d", DeleteVisibilityCommitted, sql, |_| {
        copies.push(killed(directory.path()));
        runtime.checkpoint().expect("checkpoint in between");
        copies.push(killed(directory.path()));
    })
    .expect("deletion");
    for (_directory, copy) in &copies {
        assert_eq!(ok(copy, 9, "SELECT id FROM d WHERE id = 2"), 0);
        assert_eq!(ok(copy, 9, "SELECT id FROM d WHERE mail = 'b'"), 0);
        ok(copy, 9, "INSERT INTO d (id, mail) VALUES (2, 'b')");
        assert_eq!(ok(copy, 9, "SELECT id FROM d WHERE mail = 'b'"), 1);
        assert!(run(copy, 9, "INSERT INTO d (id, mail) VALUES (3, 'b')").is_err());
    }
}

/// Whoever wants the same row waits, then finds what it finds after a
/// statement that ended before it.
#[test]
fn writers_of_a_row_that_is_being_written_wait() {
    let tables = [&KINDS[0], &KINDS[2], TRANSACTION, &ONE_ROW[0], &ONE_ROW[1]];
    let cases = [
        (true, "UPDATE d SET v = 'x' WHERE id = 2"),
        (true, "UPDATE d SET v = 'x' WHERE id IN (2, 3)"),
        (true, "DELETE FROM d WHERE id = 2"),
        (false, "UPDATE d SET v = 'x' WHERE id = 2"),
        (false, "UPDATE d SET v = 'x' WHERE id IN (2, 3)"),
        (false, "DELETE FROM d WHERE id = 2"),
        (false, PATCH),
        (false, REMOVE),
        (false, "INSERT INTO d (id, v) VALUES (2, 'again')"),
        (
            false,
            "INSERT INTO d (id, v) VALUES (2, 'x') ON CONFLICT (id) DO UPDATE SET v = 'x'",
        ),
    ];
    let cases = tables
        .iter()
        .flat_map(|table| cases.iter().map(move |(begin, sql)| (*table, *begin, *sql)));
    for (table, begin, sql) in cases {
        let start = |runtime: &RedDBRuntime| {
            if begin {
                ok(runtime, 2, "BEGIN");
            }
        };
        let end = |runtime: &RedDBRuntime, answer: Result<u64, String>| {
            let committed = begin.then(|| run(runtime, 2, "COMMIT").is_ok());
            runtime.invalidate_result_cache();
            let rows = ["SELECT id FROM d", "SELECT id FROM d WHERE v = 'x'"];
            (
                answer.is_ok(),
                answer.ok(),
                committed,
                rows.map(|sql| ok(runtime, 9, sql)),
            )
        };
        println!("{}, {sql}, begin: {begin}", table.name);
        let (_directory, runtime) = prepared(table);
        start(&runtime);
        ok(&runtime, 1, table.sql);
        let answer = run(&runtime, 2, sql);
        let expected = end(&runtime, answer);

        let (directory, runtime) = prepared(table);
        start(&runtime);
        let mut answer = None;
        paused(&runtime, "d", WaitingForDisk, table.sql, |release| {
            answer = Some(waits(&runtime, sql, release));
        })
        .expect(table.name);
        let found = end(&runtime, answer.expect("answer"));
        assert_eq!(found, expected, "{}, {sql}, begin: {begin}", table.name);
        let copy = killed(directory.path()).1;
        assert_eq!(
            ok(&copy, 9, "SELECT id FROM d"),
            expected.3[0],
            "{sql}: after a kill"
        );
    }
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
        let first = paused(&runtime, "d", WaitingForDisk, "COMMIT", |release| {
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
    paused(&runtime, "d", WaitingForDisk, "COMMIT", |_| {
        std::thread::scope(|scope| {
            let (done, is_done) = mpsc::channel();
            let runtime = &runtime;
            scope.spawn(move || {
                let _ = done.send(run(runtime, 2, "COMMIT"));
            });
            let answer = is_done.recv_timeout(LONG / 2);
            assert!(matches!(answer, Ok(Ok(_))), "{answer:?}");
        });
        assert_rows(&runtime, TRANSACTION, 0, "during the wait");
    })
    .expect("the first commit");
    for runtime in [&runtime, &killed(directory.path()).1] {
        assert_rows(runtime, TRANSACTION, TRANSACTION.after, "at the end");
        assert_eq!(ok(runtime, 9, "SELECT id FROM d WHERE v = 'x'"), 1);
    }
}

#[test]
fn definition_commands_wait_for_a_writer() {
    for (kind, rows) in [(&KINDS[0], 2), (TRANSACTION, 3)] {
        for (sql, left) in [
            ("DROP TABLE d", None),
            ("DROP COLLECTION d", None),
            ("TRUNCATE TABLE d", Some(0)),
            ("ALTER TABLE d ADD COLUMN w INT DEFAULT 7", Some(rows)),
            ("ALTER TABLE d DROP COLUMN v", Some(rows)),
            ("CREATE INDEX d_v ON d (v) USING BTREE", Some(rows)),
        ] {
            let name = kind.name;
            let (directory, runtime) = prepared(kind);
            paused(&runtime, "d", WaitingForDisk, kind.sql, |release| {
                waits(&runtime, sql, release)
                    .unwrap_or_else(|error| panic!("{name}, {sql}: {error}"));
            })
            .expect(name);
            runtime.invalidate_result_cache();
            for runtime in [&runtime, &killed(directory.path()).1] {
                let found = run(runtime, 9, "SELECT id FROM d").ok();
                assert_eq!(found, left, "{name}, {sql}");
            }
        }
    }
}

/// The number of the deletion is still open, so its row is a live row.
#[test]
fn vacuum_keeps_a_row_whose_deletion_is_not_confirmed() {
    let (directory, runtime) = prepared(&KINDS[0]);
    let answer = paused(&runtime, "d", WaitingForDisk, KINDS[0].sql, |_| {
        assert!(runtime.snapshot_manager().oldest_active_xid().is_some());
        ok(&runtime, 2, "VACUUM d");
        assert_rows(&runtime, &KINDS[0], 3, "after VACUUM");
    });
    assert_eq!(answer, Ok(1));
    assert_rows(&runtime, &KINDS[0], 2, "at the end");
    assert_rows(&killed(directory.path()).1, &KINDS[0], 2, "after a kill");
}

/// Two deletions wait, the flush fails: neither is confirmed, not then and not
/// by a later flush, and both rows are back.
#[test]
fn a_failed_flush_confirms_nobody_behind_it() {
    let (directory, runtime) = prepared(&KINDS[0]);
    let (reached, is_reached) = mpsc::channel();
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let hook_gate = Arc::clone(&gate);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |at, now| {
            if now == WaitingForDisk && at == "d" {
                let _ = reached.send(());
                let open = hook_gate.0.lock().expect("gate");
                let _ = hook_gate.1.wait_timeout_while(open, LONG, |open| !*open);
            }
        })));
    std::thread::scope(|scope| {
        let writers = [1_u64, 3].map(|id| {
            let runtime = &runtime;
            scope.spawn(move || run(runtime, id, &format!("DELETE FROM d WHERE id = {id}")))
        });
        for _ in 0..2 {
            is_reached.recv_timeout(LONG).expect("both wait");
        }
        runtime.db().store().test_fail_wal_flush_after(0);
        *gate.0.lock().expect("gate") = true;
        gate.1.notify_all();
        for writer in writers {
            let answer = writer.join().expect("writer");
            assert!(answer.is_err(), "{answer:?}");
        }
    });
    runtime.index_store_ref().set_mutation_test_hook(None);
    assert!(run(&runtime, 2, "DELETE FROM d WHERE id = 2").is_err());
    assert!(runtime.db().store().sync_control_metadata().is_err());
    assert_rows(&runtime, &KINDS[0], 3, "after the failed flush");
    assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
    assert_rows(&killed(directory.path()).1, &KINDS[0], 3, "after a kill");
}
