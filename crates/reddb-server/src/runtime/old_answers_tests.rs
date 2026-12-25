//! What a write does with the kept answers of earlier reads: it neither waits
//! for the disk because of them, nor lets anybody read an old one.

use super::index_store::MutationTestPhase::TransactionWalCommitted;
use crate::runtime::mvcc::set_current_connection_id;
use crate::{RedDBOptions, RedDBRuntime};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

const READ: &str = "SELECT id FROM t WHERE n = 7 ORDER BY id";

/// The store that a server gets for a new path.
fn open(path: &Path) -> RedDBRuntime {
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped),
    )
    .expect("open");
    runtime.stop_background_tasks_for_test();
    runtime
}

/// Runs `sql` as a client of its own. Returns the number of rows.
fn ok(runtime: &RedDBRuntime, client: u64, sql: &str) -> usize {
    set_current_connection_id(client);
    let answer = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    answer.result.records.len()
}

/// `t` with three rows of `n = 7`, and `other`.
fn tables(path: &Path) -> RedDBRuntime {
    let runtime = open(path);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, n INT)",
        "INSERT INTO t (id, n) VALUES (1, 7), (2, 7), (3, 7), (4, 0), (5, 0)",
        "CREATE TABLE other (id INT PRIMARY KEY)",
    ] {
        ok(&runtime, 1, sql);
    }
    runtime
}

/// Reads until the answer is in the database file.
fn save_the_answer(runtime: &RedDBRuntime) -> usize {
    let rows = ok(runtime, 1, READ);
    assert_eq!(ok(runtime, 1, READ), rows);
    runtime.inner.result_blob_entries.write().quiet_until = Some(std::time::Instant::now());
    runtime.promote_volatile_result_cache_entry();
    let kept = runtime.inner.result_blob_entries.read();
    assert_eq!(kept.waiting().count(), 0, "the answer was not saved");
    assert!(!kept.is_empty());
    rows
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

/// Writes of client 1 in the order in which they run, and how many rows
/// [`READ`] finds afterwards.
const WRITES: [(&[&str], usize); 7] = [
    (&["UPDATE t SET n = 7 WHERE id = 4"], 4),
    (&["INSERT INTO t (id, n) VALUES (10, 7)"], 5),
    (&["DELETE FROM t WHERE id = 1"], 4),
    (
        &[
            "BEGIN",
            "UPDATE t SET n = n + 1 WHERE id = 2",
            "UPDATE t SET n = n + 1 WHERE id = 3",
            "COMMIT",
        ],
        2,
    ),
    (
        &[
            "BEGIN",
            "INSERT INTO t (id, n) VALUES (11, 7)",
            "DELETE FROM t WHERE id = 10",
            "UPDATE t SET n = 7 WHERE id = 5",
            "COMMIT",
        ],
        3,
    ),
    (&["BEGIN", "UPDATE t SET n = 0 WHERE id = 5", "ROLLBACK"], 3),
    (&["INSERT INTO other (id) VALUES (1)"], 3),
];

/// Counts the flushes: with right answers only, nobody would notice that a
/// write waits for the disk once more for each kept answer it makes old.
#[test]
fn a_write_never_waits_for_the_disk_because_of_an_old_answer() {
    let flushes = |with_answers: bool| -> Vec<u64> {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = tables(&directory.path().join("data.rdb"));
        if !with_answers {
            ok(
                &runtime,
                1,
                "SET CONFIG runtime.result_cache.enabled = false",
            );
        }
        WRITES
            .iter()
            .map(|(statements, rows)| {
                if with_answers {
                    save_the_answer(&runtime);
                }
                let before = runtime.db().store().wal_fsync_count();
                for sql in *statements {
                    ok(&runtime, 1, sql);
                }
                let flushes = runtime.db().store().wal_fsync_count() - before;
                assert_eq!(ok(&runtime, 2, READ), *rows, "{statements:?}");
                flushes
            })
            .collect()
    };
    let without = flushes(false);
    println!("flushes without answers: {without:?}");
    assert_eq!(without[3], 1, "one flush for one COMMIT");
    assert_eq!(flushes(true), without);
}

/// The copy of an answer in the database file is old after a write, and the
/// write leaves it there.
#[test]
fn an_old_answer_in_the_file_is_refused_after_a_kill() {
    for (number, (statements, rows)) in WRITES.iter().enumerate() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = tables(&directory.path().join("data.rdb"));
        for (earlier, _) in &WRITES[..number] {
            for sql in *earlier {
                ok(&runtime, 1, sql);
            }
        }
        let before = save_the_answer(&runtime);
        for (at, sql) in statements.iter().enumerate() {
            let ended = at + 1 == statements.len();
            ok(&runtime, 1, sql);
            // While the transaction is open, nobody else sees its changes.
            let expected = if ended { *rows } else { before };
            assert_eq!(ok(&runtime, 2, READ), expected, "{sql}");
            let (_files, restarted) = killed(directory.path());
            for _ in 0..2 {
                assert_eq!(ok(&restarted, 2, READ), expected, "restart after {sql}");
            }
        }
        // The next answer goes to the file again, and is used after a restart.
        assert_eq!(save_the_answer(&runtime), *rows);
        let (_files, restarted) = killed(directory.path());
        let hits = restarted.result_cache_metrics().0;
        assert_eq!(ok(&restarted, 2, READ), *rows, "{statements:?}");
        assert_eq!(restarted.result_cache_metrics().0, hits + 1);
    }
}

/// The epoch of a `COMMIT` is in the log before its rows are visible. A read
/// that begins in between must not keep what it has seen.
#[test]
fn a_read_that_began_before_a_commit_does_not_keep_its_answer() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = tables(&directory.path().join("data.rdb"));
    save_the_answer(&runtime);
    ok(&runtime, 1, "BEGIN");
    ok(&runtime, 1, "UPDATE t SET n = 7 WHERE id = 4");
    let inner = Arc::clone(&runtime.inner);
    let seen = Arc::new(Mutex::new(None));
    let noted = Arc::clone(&seen);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == TransactionWalCommitted {
                let now = inner.result_cache_revision.load(Ordering::SeqCst);
                noted.lock().expect("noted").get_or_insert(now);
            }
        })));
    ok(&runtime, 1, "COMMIT");
    runtime.index_store_ref().set_mutation_test_hook(None);
    let before = seen
        .lock()
        .expect("seen")
        .expect("COMMIT reached the phase");
    let after = runtime.inner.result_cache_revision.load(Ordering::SeqCst);
    assert_ne!(before, after);
    assert_eq!(ok(&runtime, 2, READ), 4);
}
