//! The state of all queues is in one collection. A command for one message must
//! not go through what the other queues changed since the last checkpoint.

use super::impl_queue::{new_meta_row, QUEUE_META_COLLECTION};
use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::collections::HashMap;

const READ: &str = "QUEUE READ q GROUP workers CONSUMER one COUNT 1";

/// The message ids of the answer.
fn run(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
    set_current_connection_id(1);
    let answer = runtime.execute_query(sql);
    clear_current_connection_id();
    let answer = answer.unwrap_or_else(|error| panic!("{sql}: {error}"));
    let records = answer.result.records.iter();
    records
        .filter_map(|record| match record.get("message_id") {
            Some(Value::Text(id)) => Some(id.to_string()),
            _ => None,
        })
        .collect()
}

/// Deliveries and attempts of another queue, only in memory.
fn change_others(runtime: &RedDBRuntime, rows: u64) {
    let store = runtime.db().store();
    for n in 0..rows {
        let mut fields: HashMap<String, Value> = [
            ("queue", Value::text("busy")),
            ("group", Value::text("workers")),
            ("message_id", Value::UnsignedInteger(10_000_000 + n / 2)),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_string(), value))
        .collect();
        if n % 2 == 0 {
            fields.insert("kind".into(), Value::text("queue_pending_lc"));
            fields.insert("delivery_id".into(), Value::text(format!("busy-{n}")));
            fields.insert(
                "lock_deadline_ns".into(),
                Value::UnsignedInteger(u64::MAX / 2),
            );
        } else {
            fields.insert("kind".into(), Value::text("queue_attempts_lc"));
            fields.insert("attempts".into(), Value::UnsignedInteger(1));
        }
        let row = new_meta_row(store.as_ref(), fields).expect("row");
        let state = store.get_collection(QUEUE_META_COLLECTION).expect("state");
        state.insert(row).expect("stored row");
    }
}

/// Every statement with the number of rows in memory that it went through.
fn walks(others: u64) -> Vec<(String, u64)> {
    let directory = tempfile::tempdir().expect("directory");
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"))
        .with_memory_budget(1024 * 1024 * 1024)
        .with_bounded_disk_residency(true);
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    run(&runtime, "CREATE QUEUE q DEDUP_WINDOW 3600 s");
    run(&runtime, "QUEUE GROUP CREATE q workers");
    for n in 0..6 {
        run(&runtime, &format!("QUEUE PUSH q 'message {n}'"));
    }
    let saved = run(&runtime, READ).remove(0);
    runtime.checkpoint().expect("checkpoint");
    change_others(&runtime, others);

    let state = runtime
        .db()
        .store()
        .get_collection(QUEUE_META_COLLECTION)
        .expect("state");
    let mut walked = Vec::new();
    let mut step = |name: &str, sql: &str| {
        let before = state.rows_walked_in_memory();
        let ids = run(&runtime, sql);
        walked.push((name.to_string(), state.rows_walked_in_memory() - before));
        ids
    };
    step("BEGIN", "BEGIN");
    let first = step("READ", READ).remove(0);
    let ack = |id: &str| format!("QUEUE ACK q GROUP workers '{id}'");
    step("ACK of a new delivery", &ack(&first));
    step("ACK of a saved delivery", &ack(&saved));
    let second = step("second READ", READ).remove(0);
    step("NACK", &format!("QUEUE NACK q GROUP workers '{second}'"));
    step("push with a key", "QUEUE PUSH q 'once' DEDUP 'k'");
    step("POP", "QUEUE POP q");
    step("COMMIT", "COMMIT");
    // Outside of a transaction too.
    let third = step("READ alone", READ).remove(0);
    step("ACK alone", &ack(&third));
    step("POP alone", "QUEUE POP q");
    walked
}

#[test]
fn a_command_for_one_message_does_not_read_the_state_of_other_queues() {
    let expected = walks(0);
    println!("RESULT rows walked without other changes: {expected:?}");
    // More than a segment holds: its first 100,000 rows are walked once, when
    // the next insert closes it, and that is not the work of a command.
    for others in [1_000, 110_000] {
        let found = walks(others);
        println!("RESULT rows walked with {others} other changes: {found:?}");
        assert_eq!(found, expected, "{others} other changes");
    }
}
