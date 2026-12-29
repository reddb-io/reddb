//! A queue command waits for the disk without the lock of the store, so other
//! writes go on (B-855). Nobody may hear of a change that is not on disk.

use super::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::api::DurabilityMode;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::path::Path;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

const LONG: Duration = Duration::from_secs(30);

type Answer = Result<Vec<String>, String>;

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

fn run(rt: &RedDBRuntime, connection: u64, sql: &str) -> Answer {
    set_current_connection_id(connection);
    let result = rt.execute_query(sql);
    clear_current_connection_id();
    let result = result.map_err(|error| error.to_string())?;
    let column = if result.statement == "queue_pop" {
        "message_id"
    } else {
        "delivery_id"
    };
    let ids = result.result.records.iter().filter_map(|record| {
        let Some(Value::Text(id)) = record.get(column) else {
            return None;
        };
        Some(id.to_string())
    });
    Ok(ids.collect())
}

fn ask(rt: &RedDBRuntime, connection: u64, sql: &str) -> Receiver<Answer> {
    let (send, receive) = channel();
    let (rt, sql) = (rt.clone(), sql.to_string());
    std::thread::spawn(move || {
        let answer = run(&rt, connection, &sql);
        // Whoever has the answer may open the file again.
        drop(rt);
        let _ = send.send(answer);
    });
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

fn rows(rt: &RedDBRuntime, collection: &str) -> usize {
    let collection = rt.db().store().get_collection(collection);
    collection.map_or(0, |rows| rows.count())
}

#[track_caller]
fn wait_for_rows(rt: &RedDBRuntime, collection: &str, wanted: usize) {
    let end = Instant::now() + LONG;
    while rows(rt, collection) != wanted {
        assert!(
            Instant::now() < end,
            "{collection} has {} rows, not {wanted}",
            rows(rt, collection)
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn other_writes_go_on_while_a_queue_command_waits_for_the_disk() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE QUEUE q").expect("queue");
    run(&rt, 1, "CREATE TABLE other (id INTEGER)").expect("table");
    // The first row of a table also creates an index and waits for that.
    run(&rt, 1, "INSERT INTO other (id) VALUES (1)").expect("first row");
    let store = rt.db().store();
    let disk = store.test_hold_wal();
    let push = ask(&rt, 2, "QUEUE PUSH q 'a'");
    wait_for_rows(&rt, "q", 1);
    let insert = ask(&rt, 3, "INSERT INTO other (id) VALUES (2)");
    wait_for_rows(&rt, "other", 2);
    let second = ask(&rt, 4, "QUEUE PUSH q 'b'");
    wait_for_rows(&rt, "q", 2);
    for answer in [&push, &insert, &second] {
        silent(answer);
    }
    drop(disk);
    for answer in [push, insert, second] {
        answer.recv_timeout(LONG).expect("answer").expect("stored");
    }
    drop((store, rt));
    let rt = open(directory.path());
    assert_eq!((rows(&rt, "q"), rows(&rt, "other")), (2, 2));
}

/// "This message is stored already" must not be said of one that a crash
/// could still take back.
#[test]
fn a_repeated_push_waits_for_the_first_one() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE QUEUE q").expect("queue");
    let store = rt.db().store();
    let disk = store.test_hold_wal();
    let push = "QUEUE PUSH q 'a' DEDUP 'key'";
    let first = ask(&rt, 2, push);
    wait_for_rows(&rt, "q", 1);
    let second = ask(&rt, 3, push);
    silent(&second);
    silent(&first);
    drop(disk);
    for answer in [first, second] {
        answer.recv_timeout(LONG).expect("answer").expect("stored");
    }
    assert_eq!(rows(&rt, "q"), 1);
}

/// The same for "this delivery is gone" and "the queue is empty".
#[test]
fn an_answer_about_a_removed_message_waits_for_the_removal() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE QUEUE q").expect("queue");
    run(&rt, 1, "QUEUE GROUP CREATE q g").expect("group");
    run(&rt, 1, "QUEUE PUSH q 'a'").expect("push");
    let read = run(&rt, 1, "QUEUE READ q GROUP g CONSUMER c COUNT 1").expect("read");
    let ack = format!("QUEUE ACK q WITH delivery_id = '{}'", read[0]);
    let store = rt.db().store();
    let disk = store.test_hold_wal();
    let first = ask(&rt, 2, &ack);
    wait_for_rows(&rt, "q", 0);
    let second = ask(&rt, 3, &ack);
    let pop = ask(&rt, 4, "QUEUE POP q");
    let read = ask(&rt, 5, "QUEUE READ q GROUP g CONSUMER d COUNT 1");
    silent(&second);
    silent(&first);
    silent(&pop);
    silent(&read);
    drop(disk);
    first.recv_timeout(LONG).expect("answer").expect("removed");
    for empty in [pop, read] {
        let answer = empty.recv_timeout(LONG).expect("answer");
        assert_eq!(answer.expect("empty"), Vec::<String>::new());
    }
    let second = second.recv_timeout(LONG).expect("answer");
    assert!(second.is_err(), "{second:?}");
}

#[test]
fn an_empty_pop_waits_for_a_removal_not_yet_in_the_log() {
    use crate::storage::unified::store::RowPublication;

    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE QUEUE q").expect("queue");
    run(&rt, 1, "QUEUE POP q").expect("seed queue indexes");
    run(&rt, 1, "QUEUE PUSH q 'a'").expect("push");
    let store = rt.db().store();
    let queue = store.get_collection("q").expect("queue");
    let id = queue.scan(None, |_| true)[0].id;
    let removal = RowPublication {
        deletes: vec![("q".to_owned(), id)],
        ..Default::default()
    };
    let mut pending = None;
    store
        .publish_rows_with_outbox(removal, |actions| {
            assert_eq!(queue.count(), 0);
            rt.queue_hot_index().record_popped("q", &[id.raw()]);
            let pop = ask(&rt, 2, "QUEUE POP q");
            silent(&pop);
            pending = Some(pop);
            store.append_deferred_store_wal_actions(actions)
        })
        .expect("removal");
    let pop = pending.expect("pop").recv_timeout(LONG).expect("answer");
    assert!(pop.expect("empty").is_empty());
}

/// "The queue is empty" and "this group exists already" as well.
#[test]
fn empty_answers_and_known_groups_wait_for_the_disk() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE QUEUE q").expect("queue");
    run(&rt, 1, "CREATE QUEUE target").expect("queue");
    run(&rt, 1, "QUEUE GROUP CREATE q g").expect("group");
    run(&rt, 1, "CREATE QUEUE fast WORK LEASE_DURABILITY VOLATILE").expect("queue");
    run(&rt, 1, "QUEUE GROUP CREATE fast g").expect("group");
    run(&rt, 1, "QUEUE PUSH q 'a'").expect("push");
    let store = rt.db().store();
    let disk = store.test_hold_wal();
    let pop = ask(&rt, 2, "QUEUE POP q");
    wait_for_rows(&rt, "q", 0);
    let others: Vec<_> = [
        "QUEUE POP q",
        "QUEUE READ q GROUP g CONSUMER c COUNT 1",
        "QUEUE READ fast GROUP g CONSUMER c COUNT 1",
        "QUEUE MOVE FROM q TO target LIMIT 5",
        "QUEUE GROUP CREATE q g",
        "UPDATE q SET status = 'taken' CLAIM LIMIT 1 ORDER BY enqueued_at ASC",
    ]
    .into_iter()
    .zip(3..)
    .map(|(sql, connection)| (sql, ask(&rt, connection, sql)))
    .collect();
    silent(&pop);
    for (sql, answer) in &others {
        let heard = answer.try_recv();
        assert!(heard.is_err(), "{sql} answered before the flush: {heard:?}");
    }
    drop(disk);
    pop.recv_timeout(LONG).expect("answer").expect("popped");
    for (sql, answer) in others {
        let answer = answer.recv_timeout(LONG).expect(sql);
        assert_eq!(answer.expect(sql), Vec::<String>::new(), "{sql}");
    }
}

/// "0 messages purged" as well.
#[test]
fn a_purge_that_finds_nothing_waits_for_the_removal() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE QUEUE q").expect("queue");
    run(&rt, 1, "QUEUE PUSH q 'a'").expect("push");
    let store = rt.db().store();
    let disk = store.test_hold_wal();
    let pop = ask(&rt, 2, "QUEUE POP q");
    wait_for_rows(&rt, "q", 0);
    let purge = ask(&rt, 3, "QUEUE PURGE q");
    silent(&purge);
    silent(&pop);
    drop(disk);
    for answer in [pop, purge] {
        answer.recv_timeout(LONG).expect("answer").expect("done");
    }
}

/// Clients whose rows wait for the disk have nothing more to store. They must
/// not start groups of their own until the flush ends.
#[test]
fn clients_that_wait_for_the_disk_do_not_start_new_groups() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE QUEUE q").expect("queue");
    let store = rt.db().store();
    let disk = store.test_hold_wal();
    let pushes: Vec<_> = (0..16)
        .map(|client| ask(&rt, client + 2, &format!("QUEUE PUSH q '{client}'")))
        .collect();
    wait_for_rows(&rt, "q", 16);
    std::thread::sleep(Duration::from_millis(100));
    let groups = store.test_row_groups();
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(store.test_row_groups(), groups);
    drop(disk);
    for push in pushes {
        push.recv_timeout(LONG).expect("answer").expect("stored");
    }
}

/// The list in memory can be loaded while a PUSH waits, and a POP can take the
/// message before the PUSH adds it to that list.
#[test]
fn a_message_taken_while_its_push_waits_does_not_come_back() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE QUEUE q").expect("queue");
    run(&rt, 1, "QUEUE GROUP CREATE q g").expect("group");
    let store = rt.db().store();
    let disk = store.test_hold_wal();
    let push = ask(&rt, 2, "QUEUE PUSH q 'a'");
    wait_for_rows(&rt, "q", 1);
    let pop = ask(&rt, 3, "QUEUE POP q");
    wait_for_rows(&rt, "q", 0);
    drop(disk);
    for answer in [push, pop] {
        answer.recv_timeout(LONG).expect("answer").expect("done");
    }
    let count = |sql: &str| {
        let answer = rt.execute_query(sql);
        answer.expect(sql).result.records.len()
    };
    run(&rt, 1, "QUEUE PUSH q 'b'").expect("push");
    assert_eq!(count("QUEUE POP q"), 1);
    assert_eq!(count("QUEUE POP q"), 0);
    run(&rt, 1, "QUEUE PUSH q 'c'").expect("push");
    assert_eq!(count("QUEUE READ q GROUP g CONSUMER c COUNT 5"), 1);
    assert_eq!(count("QUEUE READ q GROUP g CONSUMER c COUNT 5"), 0);
}

/// The message stays in memory after a failed flush, so nothing that could
/// rest on it may be stored before a restart.
#[test]
fn a_failed_flush_stops_all_writes_and_a_restart_removes_the_message() {
    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE QUEUE q").expect("queue");
    run(&rt, 1, "CREATE TABLE other (id INTEGER)").expect("table");
    run(&rt, 1, "QUEUE PUSH q 'kept'").expect("push");
    rt.db().store().test_fail_wal_flush_after(1);
    run(&rt, 1, "QUEUE PUSH q 'lost'").expect_err("no flush");
    run(&rt, 1, "QUEUE PUSH q 'later'").expect_err("no log");
    run(&rt, 1, "INSERT INTO other (id) VALUES (1)").expect_err("no log");
    rt.checkpoint().expect_err("no checkpoint");
    drop(rt);
    let rt = open(directory.path());
    assert_eq!((rows(&rt, "q"), rows(&rt, "other")), (1, 0));
    run(&rt, 1, "QUEUE PUSH q 'new'").expect("push");
}

/// Many clients at once: every confirmed change is there after a restart, and
/// every message is delivered once.
#[test]
fn many_clients_keep_what_they_were_told() {
    const CLIENTS: u64 = 8;
    const EACH: u64 = 40;
    let directory = tempfile::tempdir().expect("directory");
    let rt = open(directory.path());
    run(&rt, 1, "CREATE QUEUE q").expect("queue");
    run(&rt, 1, "QUEUE GROUP CREATE q g").expect("group");
    let acked: usize = std::thread::scope(|scope| {
        let clients: Vec<_> = (0..CLIENTS)
            .map(|client| {
                let rt = &rt;
                scope.spawn(move || {
                    let mut acked = 0;
                    for n in 0..EACH {
                        // Two clients use the same key.
                        let key = client / 2 * EACH + n;
                        let push = format!("QUEUE PUSH q '{key}' DEDUP '{key}'");
                        run(rt, client + 2, &push).expect("push");
                        if n % 8 == client {
                            rt.checkpoint().expect("checkpoint");
                        }
                        let read = format!("QUEUE READ q GROUP g CONSUMER c{client} COUNT 1");
                        for delivery in run(rt, client + 2, &read).expect("read") {
                            let ack = format!("QUEUE ACK q WITH delivery_id = '{delivery}'");
                            run(rt, client + 2, &ack).expect("ack");
                            acked += 1;
                        }
                    }
                    acked
                })
            })
            .collect();
        clients
            .into_iter()
            .map(|client| client.join().expect("client"))
            .sum()
    });
    let left = (CLIENTS / 2 * EACH) as usize - acked;
    assert_eq!(rows(&rt, "q"), left);
    drop(rt);
    assert_eq!(rows(&open(directory.path()), "q"), left);
}
