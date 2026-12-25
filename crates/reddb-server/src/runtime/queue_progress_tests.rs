//! A consumer group of a FANOUT queue stores the last position that it has
//! finished, and never gets a message at or before it. So new messages must come
//! after it (B-848), and it must stop in front of a message that others cannot
//! see yet.

use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use super::request_connection::RequestConnection;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::time::Duration;

const LEASES: [&str; 2] = ["DURABLE", "VOLATILE"];

/// The rows of the answer, each as `id|payload`.
fn run(rt: &RedDBRuntime, connection: u64, sql: &str) -> Vec<String> {
    set_current_connection_id(connection);
    let result = rt.execute_query(sql);
    clear_current_connection_id();
    let result = result.unwrap_or_else(|error| panic!("{sql}: {error}"));
    let text = |value: Option<&Value>| match value {
        Some(Value::Text(text)) => text.to_string(),
        Some(other) => format!("{other:?}"),
        None => String::new(),
    };
    result
        .result
        .records
        .iter()
        .map(|record| {
            format!(
                "{}|{}",
                text(record.get("delivery_id")),
                text(record.get("payload"))
            )
        })
        .collect()
}

/// Everything that `group` can read now, acknowledged one by one.
fn take(rt: &RedDBRuntime, queue: &str, group: &str) -> Vec<String> {
    let read = format!("QUEUE READ {queue} GROUP {group} CONSUMER c COUNT 100");
    let mut payloads = Vec::new();
    for delivery in run(rt, 2, &read) {
        let (id, payload) = delivery.split_once('|').expect("delivery");
        run(
            rt,
            2,
            &format!("QUEUE ACK {queue} WITH delivery_id = '{id}'"),
        );
        payloads.push(payload.to_string());
    }
    payloads
}

fn push(rt: &RedDBRuntime, connection: u64, queue: &str, texts: &[&str]) {
    for text in texts {
        run(rt, connection, &format!("QUEUE PUSH {queue} '{text}'"));
    }
}

/// ACKs that are stored one by one, because the progress is behind them.
fn single_acks(rt: &RedDBRuntime, queue: &str) -> usize {
    let Some(rows) = rt.db().store().get_collection("red.queue.meta") else {
        return 0;
    };
    let mut count = 0;
    rows.for_each_entity(|entity| {
        let is = |name: &str, wanted: &str| {
            entity
                .data
                .as_row()
                .and_then(|row| row.get_field(name))
                .is_some_and(|value| matches!(value, Value::Text(text) if text.as_ref() == wanted))
        };
        if entity.xmax == 0 && is("kind", "queue_acked_lc") && is("queue", queue) {
            count += 1;
        }
        true
    });
    count
}

fn fanout(lease: &str) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for queue in ["q", "other"] {
        run(
            &rt,
            2,
            &format!("CREATE QUEUE {queue} FANOUT LEASE_DURABILITY {lease}"),
        );
        run(&rt, 2, &format!("QUEUE GROUP CREATE {queue} g"));
    }
    rt
}

#[test]
fn a_group_gets_new_messages_when_the_finished_ones_are_gone() {
    let directory = tempfile::tempdir().expect("directory");
    let mut wrong = Vec::new();
    for (at, (create, remove, restart)) in [
        ("CREATE QUEUE q FANOUT", "", false),
        ("CREATE QUEUE q FANOUT", "", true),
        ("CREATE QUEUE q FANOUT", "QUEUE POP q COUNT 3", false),
        ("CREATE QUEUE q FANOUT", "QUEUE POP q COUNT 3", true),
        ("CREATE QUEUE q FANOUT", "QUEUE PURGE q", true),
        ("CREATE QUEUE q FANOUT WITH TTL 1 s", "", false),
        ("CREATE QUEUE q FANOUT WITH TTL 1 s", "", true),
        ("CREATE QUEUE q FANOUT", "again", false),
        ("CREATE QUEUE q FANOUT", "again", true),
    ]
    .into_iter()
    .enumerate()
    {
        let path = directory.path().join(format!("{at}.rdb"));
        let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        let mut rt = open();
        run(&rt, 2, create);
        run(&rt, 2, "QUEUE GROUP CREATE q g");
        push(&rt, 2, "q", &["1", "2", "3"]);
        assert_eq!(take(&rt, "q", "g"), ["1", "2", "3"]);
        if create.contains("TTL") {
            std::thread::sleep(Duration::from_millis(1500));
            rt.checkpoint().expect("checkpoint");
        } else if remove == "again" {
            run(&rt, 2, "DROP QUEUE q");
            run(&rt, 2, create);
            run(&rt, 2, "QUEUE GROUP CREATE q g");
        } else if !remove.is_empty() {
            run(&rt, 2, remove);
        }
        if restart {
            drop(std::mem::replace(
                &mut rt,
                RedDBRuntime::in_memory().expect("runtime"),
            ));
            rt = open();
        } else {
            // What another command does at any time.
            rt.queue_hot_index().invalidate_messages("q");
        }
        push(&rt, 2, "q", &["new"]);
        let got = take(&rt, "q", "g");
        if got != ["new"] {
            wrong.push(format!(
                "{create}, then '{remove}', restart: {restart}: {got:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Every end of a transaction frees the progress, and the next ACK takes the
/// single ACKs into it. Another queue isn't held.
#[test]
fn a_group_waits_for_the_messages_of_an_open_transaction() {
    let mut wrong = Vec::new();
    for lease in LEASES {
        for end in ["COMMIT", "ROLLBACK", "closed"] {
            let rt = fanout(lease);
            let request = RequestConnection::enter(&rt);
            let connection = super::execution_context::current_connection_id();
            run(&rt, connection, "BEGIN");
            push(&rt, connection, "q", &["transaction"]);
            push(&rt, 2, "q", &["1", "2", "3"]);
            push(&rt, 2, "other", &["1", "2", "3"]);
            let while_open = (take(&rt, "q", "g"), take(&rt, "other", "g"));
            let held = (single_acks(&rt, "q"), single_acks(&rt, "other"));
            if end != "closed" {
                run(&rt, connection, end);
            }
            drop(request);
            push(&rt, 2, "q", &["last"]);
            let after = take(&rt, "q", "g");
            let left = single_acks(&rt, "q");
            let expected: &[&str] = if end == "COMMIT" {
                &["transaction", "last"]
            } else {
                &["last"]
            };
            if while_open.0 != ["1", "2", "3"]
                || while_open.1 != ["1", "2", "3"]
                || held != (3, 0)
                || after != expected
                || left != 0
            {
                wrong.push(format!(
                    "{lease} {end}: open {while_open:?}, single ACKs {held:?}, \
                     then {after:?}, single ACKs {left}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_group_gets_what_a_transaction_pushed_before_a_savepoint() {
    for lease in LEASES {
        let rt = fanout(lease);
        run(&rt, 1, "BEGIN");
        push(&rt, 1, "q", &["kept"]);
        run(&rt, 1, "SAVEPOINT s");
        push(&rt, 1, "q", &["undone"]);
        run(&rt, 1, "ROLLBACK TO SAVEPOINT s");
        push(&rt, 2, "q", &["1", "2"]);
        assert_eq!(take(&rt, "q", "g"), ["1", "2"], "{lease}");
        run(&rt, 1, "COMMIT");
        assert_eq!(take(&rt, "q", "g"), ["kept"], "{lease}");
        assert_eq!(single_acks(&rt, "q"), 0, "{lease}");
    }
}

#[test]
fn a_group_gets_a_message_that_a_transaction_did_not_remove() {
    for lease in LEASES {
        let rt = fanout(lease);
        push(&rt, 2, "q", &["1", "2", "3"]);
        run(&rt, 1, "BEGIN");
        run(&rt, 1, "QUEUE POP q");
        assert_eq!(take(&rt, "q", "g"), ["2", "3"], "{lease}");
        run(&rt, 1, "ROLLBACK");
        assert_eq!(take(&rt, "q", "g"), ["1"], "{lease}");
        assert_eq!(single_acks(&rt, "q"), 0, "{lease}");
    }
}

#[test]
fn a_group_gets_the_events_and_moved_messages_of_a_transaction() {
    let mut wrong = Vec::new();
    for lease in LEASES {
        let rt = fanout(lease);
        run(&rt, 2, "CREATE QUEUE source");
        push(&rt, 2, "source", &["moved"]);
        run(&rt, 2, "CREATE TABLE t (id INT) WITH EVENTS TO q");
        for statement in [
            "INSERT INTO t (id) VALUES (1)",
            "UPDATE t SET id = 5 WHERE id = 1",
            "QUEUE MOVE FROM source TO q LIMIT 1",
        ] {
            run(&rt, 1, "BEGIN");
            run(&rt, 1, statement);
            push(&rt, 2, "q", &["1"]);
            let while_open = take(&rt, "q", "g");
            run(&rt, 1, "COMMIT");
            let after = take(&rt, "q", "g");
            let left = single_acks(&rt, "q");
            if while_open != ["1"] || after.len() != 1 || left != 0 {
                wrong.push(format!(
                    "{lease} {statement}: open {while_open:?}, then {after:?}, single ACKs {left}"
                ));
            }
        }
        // Without a transaction, nothing stays held.
        for statement in [
            "INSERT INTO t (id) VALUES (2)",
            "UPDATE t SET id = 3 WHERE id = 2",
            "DELETE FROM t WHERE id = 3",
        ] {
            run(&rt, 2, statement);
            let got = take(&rt, "q", "g");
            let left = single_acks(&rt, "q");
            if got.len() != 1 || left != 0 {
                wrong.push(format!("{lease} {statement}: {got:?}, single ACKs {left}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// With LPUSH every group gets the message, as with RPUSH. Only the order can
/// differ: behind the others as soon as one group has finished a message.
#[test]
fn every_group_gets_a_message_that_was_pushed_to_the_front() {
    for lease in LEASES {
        let rt = fanout(lease);
        run(&rt, 2, "QUEUE GROUP CREATE q h");
        push(&rt, 2, "q", &["1"]);
        run(&rt, 2, "QUEUE LPUSH q 'front'");
        assert_eq!(take(&rt, "q", "g"), ["front", "1"], "{lease}");
        run(&rt, 2, "QUEUE LPUSH q 'later'");
        assert_eq!(take(&rt, "q", "g"), ["later"], "{lease}");
        assert_eq!(take(&rt, "q", "h"), ["front", "1", "later"], "{lease}");
        run(&rt, 2, "QUEUE POP q COUNT 3");
        run(&rt, 2, "QUEUE LPUSH q 'alone'");
        assert_eq!(take(&rt, "q", "g"), ["alone"], "{lease}");
        assert_eq!(take(&rt, "q", "h"), ["alone"], "{lease}");

        run(&rt, 2, &format!("CREATE QUEUE w LEASE_DURABILITY {lease}"));
        run(&rt, 2, "QUEUE GROUP CREATE w g");
        push(&rt, 2, "w", &["1"]);
        assert_eq!(take(&rt, "w", "g"), ["1"], "{lease}");
        push(&rt, 2, "w", &["2"]);
        run(&rt, 2, "QUEUE LPUSH w 'front'");
        assert_eq!(take(&rt, "w", "g"), ["front", "2"], "{lease}");
    }
}
