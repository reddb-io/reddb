//! A `QUEUE PUSH` that waits for the `COMMIT` of another one. What that one has
//! stored counts, although the push looked for it before the wait.

use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use super::MutationTestPhase;
use crate::{RedDBOptions, RedDBRuntime};
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Duration;

const LONG: Duration = Duration::from_secs(30);

/// The number of rows in the answer.
fn run(rt: &RedDBRuntime, connection: u64, sql: &str) -> Result<usize, String> {
    set_current_connection_id(connection);
    let result = rt.execute_query(sql);
    clear_current_connection_id();
    result
        .map(|answer| answer.result.records.len())
        .map_err(|error| error.to_string())
}

/// Does `first` in a transaction and `second` during its COMMIT. Returns the
/// answers of the COMMIT and of `second`, and the messages in the queue then.
fn beside_the_commit(
    setup: &[&str],
    first: &str,
    second: &str,
) -> (Result<usize, String>, Result<usize, String>, usize) {
    let directory = tempfile::tempdir().expect("directory");
    let rt =
        RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("data.rdb")))
            .expect("runtime");
    for sql in setup {
        run(&rt, 1, sql).expect(sql);
    }
    for sql in ["BEGIN", first] {
        run(&rt, 2, sql).expect(sql);
    }
    let (reached, in_commit) = channel();
    let (go_on, wait) = channel::<()>();
    let hook = parking_lot::Mutex::new(Some((reached, wait)));
    rt.index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == MutationTestPhase::TransactionWalCommitted {
                if let Some((reached, wait)) = hook.lock().take() {
                    let _ = reached.send(());
                    let _ = wait.recv_timeout(LONG);
                }
            }
        })));
    let (commit, push) = std::thread::scope(|scope| {
        let commit = scope.spawn(|| run(&rt, 2, "COMMIT"));
        in_commit.recv_timeout(LONG).expect("inside the COMMIT");
        let push = scope.spawn(|| run(&rt, 3, second));
        // Enough for the push to get as far as it can.
        std::thread::sleep(Duration::from_millis(500));
        assert!(!push.is_finished(), "the push waits for the COMMIT");
        go_on.send(()).expect("go on");
        (
            commit.join().expect("COMMIT"),
            push.join().expect("QUEUE PUSH"),
        )
    });
    let messages = run(&rt, 1, "QUEUE PEEK jobs 10").expect("messages");
    (commit, push, messages)
}

#[test]
fn the_message_of_a_transaction_counts_for_a_push_with_its_key() {
    for setup in [
        &["CREATE QUEUE jobs"] as &[&str],
        &["CREATE QUEUE jobs", "ALTER TABLE jobs SET VERSIONED = true"],
    ] {
        let first = "QUEUE PUSH jobs 'first' DEDUP 'k'";
        let same = "QUEUE PUSH jobs 'second' DEDUP 'k'";
        let stored = beside_the_commit(setup, first, same);
        assert_eq!(stored, (Ok(1), Ok(1), 1), "{setup:?}");
        let other = "QUEUE PUSH jobs 'second' DEDUP 'other'";
        let stored = beside_the_commit(setup, first, other);
        assert_eq!(stored, (Ok(1), Ok(1), 2), "{setup:?}");
    }
}

#[test]
fn the_messages_of_a_transaction_count_for_the_size_of_a_queue() {
    for (size, fits) in [(1, false), (2, true)] {
        let (commit, push, messages) = beside_the_commit(
            &[&format!("CREATE QUEUE jobs MAX_SIZE {size}")],
            "QUEUE PUSH jobs 'first'",
            "QUEUE PUSH jobs 'second'",
        );
        assert!(commit.is_ok(), "{commit:?}");
        assert_eq!(push.is_ok(), fits, "{push:?}");
        assert!(fits || push.unwrap_err().contains("is full"));
        assert_eq!(messages, size);
    }
}
