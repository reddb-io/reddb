//! What an UPDATE inside of a transaction reads and what it waits for while
//! other clients change other rows of the same collection.

use super::index_store::MutationTestPhase;
use super::transaction_index_tests::{Server as Items, SETUPS};
use super::transaction_writers_tests::rows;
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBRuntime};
use std::cell::RefCell;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

const ROWS: usize = 2_000;

/// What the statements of one thread did.
#[derive(Clone, Copy, Default)]
struct Work {
    read: usize,
    waited: Duration,
    searched: Duration,
}

thread_local! {
    static WORK: RefCell<(Work, Option<Instant>)> = const { RefCell::new((Work {
        read: 0,
        waited: Duration::ZERO,
        searched: Duration::ZERO,
    }, None)) };
}

struct Server {
    runtime: RedDBRuntime,
    _directory: tempfile::TempDir,
}

impl Server {
    /// `items` has the rows or documents 0 to 1,999, each with `n` = 0.
    fn start(documents: bool) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let server = Self {
            runtime,
            _directory: directory,
        };
        let (create, index, insert) = if documents {
            (
                "CREATE DOCUMENT items",
                "CREATE INDEX items_id ON items (id)",
                "INSERT INTO items DOCUMENT VALUES",
            )
        } else {
            (
                "CREATE TABLE items (id INTEGER, n INTEGER)",
                "CREATE UNIQUE INDEX items_id ON items (id)",
                "INSERT INTO items (id, n) VALUES",
            )
        };
        server.run(1, create);
        server.run(1, index);
        let rows: Vec<String> = (0..ROWS)
            .map(|id| match documents {
                true => format!("({{\"id\": {id}, \"n\": 0}})"),
                false => format!("({id}, 0)"),
            })
            .collect();
        server.run(1, &format!("{insert} {}", rows.join(", ")));
        server.runtime.flush().expect("checkpoint");
        server
            .runtime
            .index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(|table: &str, phase| {
                if table != "items" {
                    return;
                }
                WORK.with_borrow_mut(|(work, since)| match phase {
                    MutationTestPhase::DmlTargetScanCandidate => work.read += 1,
                    MutationTestPhase::BeforeUpdateTableLock => *since = Some(Instant::now()),
                    MutationTestPhase::DmlTargetSelectionStarted => {
                        if let Some(since) = since.replace(Instant::now()) {
                            work.waited += since.elapsed();
                        }
                    }
                    MutationTestPhase::DmlTargetsSelected => {
                        if let Some(since) = since.take() {
                            work.searched += since.elapsed();
                        }
                    }
                    _ => {}
                });
            })));
        server
    }

    fn run(&self, connection: u64, sql: &str) -> u64 {
        set_current_connection_id(118_000 + connection);
        let result = self.runtime.execute_query(sql);
        clear_current_connection_id();
        result
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .affected_rows
    }

    /// The rows that one UPDATE of `connection` reads without an index.
    fn update(&self, connection: u64, id: usize) -> usize {
        WORK.set(Default::default());
        let sql = format!("UPDATE items SET n = n + 1 WHERE id = {id}");
        assert_eq!(self.run(connection, &sql), 1, "{sql}");
        WORK.take().0.read
    }
}

#[test]
fn an_update_in_a_transaction_reads_one_row_beside_other_clients() {
    let mut found = Vec::new();
    for documents in [false, true] {
        let kind = if documents { "documents" } else { "rows" };
        let server = Server::start(documents);
        server.run(1, "BEGIN");
        let alone = server.update(1, 1);
        server.run(1, "COMMIT");

        server.run(2, "BEGIN");
        server.update(2, 2);
        server.run(1, "BEGIN");
        let beside_open = server.update(1, 3);
        server.run(2, "COMMIT");
        let after_its_end = server.update(1, 4);
        server.run(1, "COMMIT");

        server.run(1, "BEGIN");
        server.run(2, "UPDATE items SET n = n + 1 WHERE id = 5");
        let changed_since = server.update(1, 6);
        server.run(1, "COMMIT");
        println!(
            "READ {kind} of {ROWS}: alone {alone}, beside an open transaction {beside_open}, \
             after its end {after_its_end}, changed since BEGIN {changed_since}"
        );
        found.push((kind, [alone, beside_open, after_its_end, changed_since]));
    }
    for (kind, read) in found {
        assert_eq!(read, [0; 4], "{kind} read without the index");
    }
}

/// Prints where the time of the statements goes. It asserts only the result.
#[test]
fn clients_that_update_different_rows() {
    const EACH: usize = 40;
    for documents in [false, true] {
        for clients in [1usize, 2, 6] {
            let server = Server::start(documents);
            let start = Barrier::new(clients);
            let begin = Instant::now();
            let all: Vec<(Work, Duration)> = std::thread::scope(|scope| {
                let running: Vec<_> = (0..clients)
                    .map(|client| {
                        let (server, start) = (&server, &start);
                        scope.spawn(move || {
                            let connection = 10 + client as u64;
                            start.wait();
                            WORK.set(Default::default());
                            let begin = Instant::now();
                            for step in 0..EACH {
                                let id = client * 300 + step;
                                server.run(connection, "BEGIN");
                                let sql = format!("UPDATE items SET n = n + 1 WHERE id = {id}");
                                assert_eq!(server.run(connection, &sql), 1, "{sql}");
                                server.run(connection, "COMMIT");
                            }
                            (WORK.take().0, begin.elapsed())
                        })
                    })
                    .collect();
                running
                    .into_iter()
                    .map(|client| client.join().expect("client"))
                    .collect()
            });
            let statements = (clients * EACH) as u32;
            let sum = |part: fn(&(Work, Duration)) -> Duration| {
                all.iter().map(part).sum::<Duration>() / statements
            };
            println!(
                "TIME {} clients {clients}: read {} of {ROWS}, waited for the lock {:?}, searched {:?}, whole transaction {:?}, {:.0} each second",
                if documents { "documents" } else { "rows" },
                all.iter().map(|(work, _)| work.read).sum::<usize>() / statements as usize,
                sum(|(work, _)| work.waited),
                sum(|(work, _)| work.searched),
                sum(|(_, whole)| *whole),
                f64::from(statements) / begin.elapsed().as_secs_f64(),
            );
            let changed = "UPDATE items SET n = n + 0 WHERE n = 1";
            assert_eq!(server.run(1, changed), u64::from(statements));
        }
    }
}

/// The version that an UPDATE chose can be the open change of another client,
/// and a ROLLBACK removes it before the UPDATE reads it again. The row is still
/// there, so "0 rows" is not an answer.
#[test]
fn an_update_finds_a_row_whose_other_change_is_taken_back() {
    let mut wrong = Vec::new();
    for documents in [false, true] {
        for id in ["id", "id + 0"] {
            let items = if documents {
                Items::start_documents("HASH", false)
            } else {
                Items::start("HASH", false)
            };
            items.run(2, "BEGIN");
            items.run(2, "UPDATE items SET owner = 9 WHERE id = 5");
            let (chosen, is_chosen) = std::sync::mpsc::channel();
            let (go_on, may_go_on) = std::sync::mpsc::channel::<()>();
            let may_go_on = parking_lot::Mutex::new(may_go_on);
            items.at_phase(move |phase| {
                if phase == MutationTestPhase::DmlTargetsSelected {
                    let _ = chosen.send(());
                    let _ = may_go_on.lock().recv_timeout(Duration::from_secs(20));
                }
            });
            let changed = std::thread::scope(|scope| {
                let update = scope.spawn(|| {
                    items.run(1, "BEGIN");
                    let sql = format!("UPDATE items SET owner = owner + 1 WHERE {id} = 5");
                    items.run(1, &sql)
                });
                is_chosen
                    .recv_timeout(Duration::from_secs(20))
                    .expect("the UPDATE chose its row");
                items.run(2, "ROLLBACK");
                go_on.send(()).expect("the UPDATE waits");
                update.join().expect("the UPDATE ended")
            });
            items.run(1, "COMMIT");
            let found = rows(&items, 1, "id = 5");
            println!("TAKEN BACK documents: {documents}, WHERE {id}: {changed} changed, {found:?}");
            if (changed, &found[..]) != (1, &[(5, 5, 2)]) {
                wrong.push(format!(
                    "documents: {documents}, WHERE {id}: {changed} changed, {found:?}"
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{}",
        wrong.join(
            "
"
        )
    );
}

/// An UPDATE that computes works on the last committed version, also on one that
/// is newer than the snapshot of its transaction. The transaction then sees its
/// own version and not the older one too.
#[test]
fn a_transaction_sees_a_row_once_that_another_client_changed_first() {
    let mut wrong = Vec::new();
    for (method, on_disk) in SETUPS {
        for documents in [false, true] {
            for checkpoint in [false, true] {
                let items = if documents {
                    Items::start_documents(method, on_disk)
                } else {
                    Items::start(method, on_disk)
                };
                let mut check = |when: &str, owner: i64| {
                    for condition in [
                        "id = 5",
                        "id + 0 = 5",
                        "v = 5 AND id < 30",
                        "id < 6 AND id > 4",
                    ] {
                        let found = rows(&items, 1, condition);
                        if found != [(5, 5, owner)] {
                            wrong.push(format!(
                                "{method}, on disk: {on_disk}, documents: {documents}, checkpoint: {checkpoint}, {when}, {condition}: {found:?}, not owner {owner}"
                            ));
                        }
                    }
                    let count = items
                        .try_run(1, "SELECT COUNT(*) AS n FROM items WHERE id + 0 = 5")
                        .expect("count");
                    let count = format!("{:?}", count.result.records[0].get("n"));
                    if !count.contains("(1)") {
                        wrong.push(format!(
                            "{method}, on disk: {on_disk}, documents: {documents}, checkpoint: {checkpoint}, {when}, COUNT: {count}"
                        ));
                    }
                };
                items.run(1, "BEGIN");
                check("at the start", 1);
                items.run(2, "UPDATE items SET owner = owner + 1 WHERE id = 5");
                if checkpoint {
                    items.checkpoint();
                }
                check("after the other client", 1);
                items.run(1, "SAVEPOINT s");
                let change = "UPDATE items SET owner = owner + 1 WHERE id = 5";
                assert_eq!(items.run(1, change), 1);
                check("after its own change", 3);
                assert_eq!(items.run(1, change), 1);
                check("after two changes", 4);
                items.run(1, "ROLLBACK TO SAVEPOINT s");
                check("after ROLLBACK TO SAVEPOINT", 1);
                assert_eq!(items.run(1, change), 1);
                if checkpoint {
                    items.checkpoint();
                }
                check("after another change", 3);
                refused(&items);
                check("after the end", 3);
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The first client changed a row after another one. Its COMMIT is refused, and
/// the row has only what the other one stored, for every client.
fn refused(items: &Items) {
    let ended = items.try_run(1, "COMMIT").map(|_| "COMMIT");
    let error = ended.expect_err("the other client was first").to_string();
    assert!(error.contains("conflict"), "{error}");
    let _ = items.try_run(1, "ROLLBACK");
    for connection in [1, 2, 3] {
        for condition in ["id = 5", "id + 0 = 5"] {
            assert_eq!(
                rows(items, connection, condition),
                [(5, 5, 2)],
                "client {connection}, {condition}"
            );
        }
    }
    let change = "UPDATE items SET owner = owner + 1 WHERE id = 5";
    assert_eq!(items.run(3, change), 1);
    assert_eq!(rows(items, 1, "id + 0 = 5"), [(5, 5, 3)]);
}

/// Every kind of statement of the transaction counts such a row once, or not at
/// all when the transaction deleted it.
#[test]
fn every_statement_counts_a_row_once_that_another_client_changed_first() {
    /// All owners together, before anybody changes one.
    const OWNERS: i64 = 450;
    let mut wrong = Vec::new();
    for (method, on_disk) in SETUPS {
        for documents in [false, true] {
            let mut changes = vec![
                // The change of the first client, and the owner that it stores.
                (
                    "UPDATE items SET owner = owner + 1 WHERE id = 5 RETURNING id, owner",
                    Some(3),
                ),
                (
                    "UPDATE items SET owner = owner + 1 WHERE id + 0 = 5 RETURNING id, owner",
                    Some(3),
                ),
                (
                    "UPDATE items SET owner = 7 WHERE id = 5 RETURNING id, owner",
                    Some(7),
                ),
                ("DELETE FROM items WHERE id = 5", None),
                ("DELETE FROM items WHERE id + 0 = 5", None),
            ];
            if !documents {
                changes.push((
                    "INSERT INTO items (id, v, owner) VALUES (5, 5, 1) \
                     ON CONFLICT (id) DO UPDATE SET owner = items.owner + 1",
                    Some(3),
                ));
            }
            for (change, owner) in changes {
                let items = if documents {
                    Items::start_documents(method, on_disk)
                } else {
                    Items::start(method, on_disk)
                };
                let setup =
                    format!("{method}, on disk: {on_disk}, documents: {documents}, {change}");
                let mut number = |when: &str, sql: &str, expected: i64| {
                    let answer = items
                        .try_run(1, sql)
                        .unwrap_or_else(|error| panic!("{setup}, {when}, {sql}: {error}"));
                    let found = answer
                        .result
                        .records
                        .first()
                        .and_then(|row| row.get("n").map(|value| value.to_string()));
                    let found = found.and_then(|text| text.parse::<f64>().ok());
                    if answer.result.records.len() != 1 || found != Some(expected as f64) {
                        wrong.push(format!("{setup}, {when}, {sql}: {found:?}, not {expected}"));
                    }
                };
                let mut counts = |when: &str, owner: Option<i64>| {
                    let here = i64::from(owner.is_some());
                    let owners = OWNERS - 1 + owner.unwrap_or(0);
                    for (sql, expected) in [
                        ("SELECT COUNT(*) AS n FROM items", 299 + here),
                        ("SELECT COUNT(*) AS n FROM items WHERE id = 5", here),
                        ("SELECT COUNT(*) AS n FROM items WHERE id + 0 = 5", here),
                        ("SELECT COUNT(*) AS n FROM items WHERE v = 5", 9 + here),
                        ("SELECT SUM(owner) AS n FROM items", owners),
                        ("SELECT SUM(owner) AS n FROM items WHERE id >= 0", owners),
                    ] {
                        number(when, sql, expected);
                    }
                    if let Some(owner) = owner {
                        let sql = "SELECT v, SUM(owner) AS n FROM items WHERE id = 5 GROUP BY v";
                        number(when, sql, owner);
                    }
                };
                items.run(1, "BEGIN");
                counts("at the start", Some(1));
                items.run(2, "UPDATE items SET owner = owner + 1 WHERE id = 5");
                counts("after the other client", Some(1));

                let answer = items
                    .try_run(1, change)
                    .unwrap_or_else(|error| panic!("{setup}: {error}"));
                assert_eq!(answer.affected_rows, 1, "the first change: {setup}");
                if change.contains("RETURNING") {
                    let returned: Vec<_> = answer
                        .result
                        .records
                        .iter()
                        .map(|row| {
                            ["id", "owner"].map(|name| row.get(name).map(|value| value.to_string()))
                        })
                        .collect();
                    let expected = ["5".to_string(), owner.expect("an owner").to_string()];
                    assert_eq!(returned, [expected.map(Some)], "{setup}");
                }
                counts("after its own change", owner);
                if let Some(owner) = owner {
                    let again = "UPDATE items SET owner = owner + 1 WHERE id = 5";
                    assert_eq!(items.run(1, again), 1, "a second change: {setup}");
                    counts("after a second change", Some(owner + 1));
                    let again = "UPDATE items SET owner = owner + 1 WHERE id + 0 = 5 AND v = 5";
                    assert_eq!(items.run(1, again), 1, "a third change: {setup}");
                    counts("after a third change", Some(owner + 2));
                    // What only the version of the other client satisfies.
                    let other = "UPDATE items SET owner = owner + 1 WHERE id = 5 AND owner = 2";
                    assert_eq!(items.run(1, other), 0, "the other version: {setup}");
                    counts("after no change", Some(owner + 2));
                    if !documents {
                        let upsert = "INSERT INTO items (id, v, owner) VALUES (5, 5, 1) \
                                      ON CONFLICT (id) DO UPDATE SET owner = items.owner + 1";
                        assert_eq!(items.run(1, upsert), 1, "ON CONFLICT: {setup}");
                        counts("after ON CONFLICT", Some(owner + 3));
                    }
                } else {
                    for condition in ["id = 5", "id + 0 = 5"] {
                        let gone = format!("UPDATE items SET owner = owner + 1 WHERE {condition}");
                        assert_eq!(
                            items.run(1, &gone),
                            0,
                            "a deleted row, {condition}: {setup}"
                        );
                    }
                    counts("after an UPDATE of the deleted row", None);
                }
                let deleted = items.run(1, "DELETE FROM items WHERE id = 5");
                assert_eq!(deleted, u64::from(owner.is_some()), "a DELETE: {setup}");
                counts("after a DELETE", None);
                refused(&items);
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Six clients count in the same twelve rows or documents. Every transaction
/// that committed is counted once, also when two of them wanted the same one.
/// None is told that there is no such row, also not while another client takes
/// its change back.
#[test]
fn no_committed_change_is_lost_and_no_row_is_missed() {
    const CLIENTS: u64 = 6;
    const EACH: u64 = 25;
    let mut wrong = Vec::new();
    for (method, on_disk) in SETUPS {
        for (documents, id) in [
            (false, "id"),
            (false, "id + 0"),
            (true, "id"),
            (true, "id + 0"),
        ] {
            let items = if documents {
                Items::start_documents(method, on_disk)
            } else {
                Items::start(method, on_disk)
            };
            // The commits for each `id`, and the UPDATEs that found nothing.
            let done: Vec<([i64; 12], usize)> = std::thread::scope(|scope| {
                let clients: Vec<_> = (0..CLIENTS)
                    .map(|client| {
                        let items = &items;
                        scope.spawn(move || {
                            let connection = 20 + client;
                            let (mut done, mut missed) = ([0; 12], 0);
                            let conflict = |sql: &str, error: crate::RedDBError| {
                                let conflict = error.to_string().contains("conflict");
                                assert!(conflict, "{sql}: {error}");
                            };
                            for step in 0..EACH {
                                let two = [(client + step * 5) % 12, (client * 7 + step) % 12];
                                items.run(connection, "BEGIN");
                                let mut changed = Vec::new();
                                let mut ended = "COMMIT";
                                for row in two {
                                    let sql = format!(
                                        "UPDATE items SET owner = owner + 1 WHERE {id} = {row}"
                                    );
                                    match items.try_run(connection, &sql) {
                                        Ok(answer) if answer.affected_rows == 1 => {
                                            changed.push(row)
                                        }
                                        Ok(answer) => {
                                            assert_eq!(answer.affected_rows, 0, "{sql}");
                                            missed += 1;
                                        }
                                        Err(error) => {
                                            conflict(&sql, error);
                                            ended = "ROLLBACK";
                                            break;
                                        }
                                    }
                                }
                                match items.try_run(connection, ended) {
                                    Ok(_) if ended == "COMMIT" => {
                                        for row in changed {
                                            done[row as usize] += 1;
                                        }
                                    }
                                    Ok(_) => {}
                                    Err(error) => {
                                        conflict(ended, error);
                                        let _ = items.try_run(connection, "ROLLBACK");
                                    }
                                }
                            }
                            (done, missed)
                        })
                    })
                    .collect();
                clients
                    .into_iter()
                    .map(|client| client.join().expect("client"))
                    .collect()
            });
            let expected: Vec<(i64, i64, i64)> = (0..12)
                .map(|id| {
                    let commits: i64 = done.iter().map(|(done, _)| done[id as usize]).sum();
                    (id, id, id % 4 + commits)
                })
                .collect();
            let commits: i64 = done.iter().flat_map(|(done, _)| done).sum();
            let missed: usize = done.iter().map(|(_, missed)| missed).sum();
            let found = rows(&items, 1, "id < 12");
            let setup = format!("{method}, on disk: {on_disk}, documents: {documents}, WHERE {id}");
            println!("COUNTED {setup}: {commits} changes committed, {missed} found no row");
            assert!(commits > 0, "{setup}: nothing committed");
            if missed > 0 || found != expected {
                wrong.push(format!(
                    "{setup}: {missed} found no row; {found:?}, committed {expected:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A document can hold any kind of value under a name. Beside another client a
/// statement finds the same ones by an index as without it.
#[test]
fn an_index_finds_the_same_documents_as_a_full_read_beside_another_client() {
    let odd = "INSERT INTO items DOCUMENT VALUES ({\"id\": 1000, \"v\": 5.0, \"org\": \"x\"}), \
               ({\"id\": 1001, \"v\": \"5\", \"org\": \"x\"}), ({\"id\": 1002, \"v\": null}), ({\"id\": 1003}), \
               ({\"id\": 1004, \"v\": 5.5}), ({\"id\": 1005, \"v\": true}), \
               ({\"id\": 1006, \"v\": [5]}), ({\"id\": 1007, \"v\": \"x\"})";
    let conditions = [
        "v = 5",
        "v = 5.0",
        "v = 5.5",
        "v = '5'",
        "v = 'x'",
        "v = true",
        "v >= 5 AND v < 6",
        "v IN (5, 6)",
        "v IN ('x', '5')",
        "v = 5 AND owner > 1",
        "v = 5 AND org = 'x'",
        "v = 777",
    ];
    let mut wrong = Vec::new();
    for (method, on_disk) in SETUPS {
        let start = |index: bool| {
            let items = Items::start_documents(method, on_disk);
            if !index {
                items.run(1, "DROP INDEX items_v ON items");
            }
            items.run(1, odd);
            if on_disk {
                items.checkpoint();
            }
            items
        };
        let (indexed, plain) = (start(true), start(false));
        for condition in conditions {
            for statement in [
                format!("SELECT id FROM items WHERE {condition}"),
                format!("UPDATE items SET w = 1 WHERE {condition}"),
                format!("UPDATE items SET owner = owner + 1 WHERE {condition}"),
                format!("DELETE FROM items WHERE {condition}"),
            ] {
                let found = |items: &Items, beside: bool| {
                    if beside {
                        items.run(2, "BEGIN");
                        items.run(2, "UPDATE items SET w = 2 WHERE id = 299");
                    }
                    items.run(1, "BEGIN");
                    let answer = items
                        .try_run(1, &statement)
                        .unwrap_or_else(|error| panic!("{statement}: {error}"));
                    items.run(1, "ROLLBACK");
                    if beside {
                        items.run(2, "ROLLBACK");
                    }
                    if statement.starts_with("SELECT") {
                        answer.result.records.len() as u64
                    } else {
                        answer.affected_rows
                    }
                };
                let every = found(&plain, false);
                if condition == "v = 5" {
                    // Ten times 5 and one 5.0. Whether the text counts too is
                    // the same with and without an index.
                    assert!((11..=12).contains(&every), "{statement}: {every}");
                }
                let (alone, beside) = (found(&indexed, false), found(&indexed, true));
                if alone != every {
                    println!("ALONE {method}, on disk: {on_disk}: {statement}: {alone} by index, {every} without it");
                }
                if beside != every {
                    wrong.push(format!("{method}, on disk: {on_disk}: {statement}: {beside} by index, {every} without it"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
