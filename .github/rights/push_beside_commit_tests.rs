//! A single `QUEUE PUSH … DEDUP` beside the COMMIT of a transaction that pushed
//! a message with the same key: one message stays, whoever looks first.

use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use super::MutationTestPhase;
use crate::{RedDBOptions, RedDBRuntime};
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Duration;

const LONG: Duration = Duration::from_secs(30);

fn run(rt: &RedDBRuntime, connection: u64, sql: &str) -> Result<usize, String> {
    set_current_connection_id(connection);
    let result = rt.execute_query(sql);
    clear_current_connection_id();
    result
        .map(|answer| answer.result.records.len())
        .map_err(|error| error.to_string())
}

fn push_beside_commit(versioned: bool, phase_wanted: MutationTestPhase) {
    let directory = tempfile::tempdir().expect("directory");
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(
        directory.path().join("data.rdb"),
    ))
    .expect("runtime");
    run(&rt, 1, "CREATE QUEUE jobs DEDUP_WINDOW 3600 s").expect("queue");
    if versioned {
        run(&rt, 1, "ALTER TABLE jobs SET VERSIONED = true").expect("versioned");
    }
    run(&rt, 1, "QUEUE PUSH jobs 'zero' DEDUP 'other'").expect("another key");
    for sql in ["BEGIN", "QUEUE PUSH jobs 'first' DEDUP 'k'"] {
        run(&rt, 2, sql).expect(sql);
    }
    let (reached, in_commit) = channel();
    let (go_on, wait) = channel::<()>();
    let hook = parking_lot::Mutex::new(Some((reached, wait)));
    rt.index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == phase_wanted {
                if let Some((reached, wait)) = hook.lock().take() {
                    let _ = reached.send(());
                    let _ = wait.recv_timeout(LONG);
                }
            }
        })));
    let (commit, push) = std::thread::scope(|scope| {
        let commit = scope.spawn(|| run(&rt, 2, "COMMIT"));
        in_commit.recv_timeout(LONG).expect("inside the COMMIT");
        let push = scope.spawn(|| run(&rt, 3, "QUEUE PUSH jobs 'second' DEDUP 'k'"));
        // Enough for the push to get as far as it can.
        std::thread::sleep(Duration::from_millis(500));
        println!("RESULT the push waits: {}", !push.is_finished());
        go_on.send(()).expect("go on");
        (
            commit.join().expect("COMMIT"),
            push.join().expect("QUEUE PUSH"),
        )
    });
    let messages = run(&rt, 1, "QUEUE PEEK jobs 10").expect("messages");
    println!("RESULT versioned {versioned}: {messages} messages, {commit:?} {push:?}");
    assert_eq!(messages, 2, "{commit:?} {push:?}");
}

#[test]
fn a_push_beside_the_commit_of_the_same_key() {
    push_beside_commit(false, MutationTestPhase::TransactionWalCommitted);
}

#[test]
fn a_push_beside_the_commit_of_the_same_key_in_a_versioned_queue() {
    push_beside_commit(true, MutationTestPhase::TransactionWalCommitted);
}
