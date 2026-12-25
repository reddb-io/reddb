//! Reads by index in a transaction while others change the same table (B-715).
//! Every answer is compared with a full read of the same snapshot.

use super::closed_rows::LISTED_READS;
use super::index_store::MutationTestPhase;
use super::transaction_index_tests::{first_rows, Server, READS_BY_INDEX, SETUPS};
use reddb_types::Value;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::time::Duration;

/// `id`, `v` and `owner` of the rows of `items`.
pub(super) type Rows = Vec<(i64, i64, i64)>;

pub(super) fn rows(server: &Server, connection: u64, condition: &str) -> Rows {
    let sql = format!("SELECT id, v, owner FROM items WHERE {condition}");
    let answer = server
        .try_run(connection, &sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let number =
        |row: &crate::storage::query::unified::UnifiedRecord, name: &str| match row.get(name) {
            Some(Value::Integer(number) | Value::BigInt(number)) => *number,
            other => panic!("{sql}: {name} is {other:?}"),
        };
    let records = answer.result.records.iter();
    let mut rows: Rows = records
        .map(|row| (number(row, "id"), number(row, "v"), number(row, "owner")))
        .collect();
    rows.sort_unstable();
    rows
}

/// The condition as an index can answer it, and the same one for a full read.
fn conditions(kind: u64, id: u64, v: u64, owner: u64) -> (String, String) {
    match kind {
        0 => (format!("id = {id}"), format!("id + 0 = {id}")),
        1 => (format!("v = {v}"), format!("v + 0 = {v}")),
        2 => (
            format!("v = {v} AND owner > {owner}"),
            format!("v + 0 = {v} AND owner > {owner}"),
        ),
        3 => (
            format!("v = {v} AND org = 'org{owner}'"),
            format!("v + 0 = {v} AND org = 'org{owner}'"),
        ),
        _ => (
            format!("v >= {v} AND v < {}", v + 3),
            format!("v + 0 >= {v} AND v + 0 < {}", v + 3),
        ),
    }
}

struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

/// One short transaction with random changes. Another writer can win a row, and
/// then this one starts again. Any other error is a fault.
fn one_transaction(server: &Server, connection: u64, random: &mut Random, new_id: &mut u64) {
    let conflict = |sql: &str| match server.try_run(connection, sql) {
        Ok(_) => false,
        Err(error) if error.to_string().contains("conflict") => true,
        Err(error) => panic!("connection {connection}: {sql}: {error}"),
    };
    server.run(connection, "BEGIN");
    let mut saved = false;
    for step in 0..2 + random.below(5) {
        // Mostly rows that only this writer changes.
        let id = match random.below(5) {
            0 => random.below(300),
            _ => random.below(37) * 8 + connection % 8,
        };
        let (from, to) = (random.below(12), random.below(12));
        let sql = match random.below(12) {
            0..=4 => format!("UPDATE items SET owner = owner + 1 WHERE id = {id}"),
            5 => format!("UPDATE items SET owner = owner + 1 WHERE v = {from} AND id < 60"),
            6 | 7 => format!("UPDATE items SET v = {to} WHERE id = {id}"),
            8 => format!("DELETE FROM items WHERE id = {id}"),
            9 => {
                *new_id += 1;
                format!("INSERT INTO items (id, v, owner) VALUES ({new_id}, {to}, 1)")
            }
            _ if saved => "ROLLBACK TO SAVEPOINT s".to_string(),
            _ => {
                saved = true;
                "SAVEPOINT s".to_string()
            }
        };
        if conflict(&sql) {
            break;
        }
        for _ in 0..2 {
            let (by_index, by_scan) = conditions(random.below(5), id, to, random.below(4));
            let before = rows(server, connection, &by_scan);
            let found = rows(server, connection, &by_index);
            let after = rows(server, connection, &by_scan);
            let place = format!("connection {connection}, step {step}, after {sql}");
            assert_eq!(before, after, "{place}: the snapshot moved: {by_scan}");
            assert_eq!(found, before, "{place}: {by_index}");
        }
    }
    let ended = random.below(4) > 0 && !conflict("COMMIT");
    if !ended {
        let _ = server.try_run(connection, "ROLLBACK");
    }
}

#[test]
fn eight_writers_read_what_their_snapshot_holds() {
    const WRITERS: u64 = 8;
    let transactions: usize = std::env::var("TX").map_or(25, |n| n.parse().unwrap());
    for (setup, (method, on_disk)) in SETUPS.into_iter().enumerate() {
        let started = std::time::Instant::now();
        let server = Server::start(method, on_disk);
        let (by_index, by_list) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let running = AtomicUsize::new(WRITERS as usize);
        std::thread::scope(|scope| {
            let (server, by_index, by_list) = (&server, &by_index, &by_list);
            let running = &running;
            /// Also when a writer panics, so that the test ends.
            struct Done<'a>(&'a AtomicUsize);
            impl Drop for Done<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::SeqCst);
                }
            }
            for writer in 0..WRITERS {
                scope.spawn(move || {
                    let _done = Done(running);
                    let mut random = Random((setup as u64 + 1) << 32 | (writer + 1) * 7_919);
                    let mut new_id = 10_000 * (writer + 1);
                    for _ in 0..transactions {
                        one_transaction(server, 10 + writer, &mut random, &mut new_id);
                    }
                    by_index.fetch_add(READS_BY_INDEX.get(), Ordering::SeqCst);
                    by_list.fetch_add(LISTED_READS.get(), Ordering::SeqCst);
                });
            }
            // Statements without a transaction, checkpoints and the removal of
            // old versions.
            scope.spawn(move || {
                let mut random = Random(setup as u64 + 99);
                while running.load(Ordering::SeqCst) > 0 {
                    let id = random.below(300);
                    let sql = match random.below(8) {
                        0 => format!("DELETE FROM items WHERE id = {id}"),
                        1 => format!("UPDATE items SET v = {} WHERE id = {id}", id % 12),
                        2 => {
                            server.checkpoint();
                            continue;
                        }
                        3 => {
                            server.runtime.try_reclaim_history_tick();
                            continue;
                        }
                        _ => format!("UPDATE items SET owner = owner + 1 WHERE id = {id}"),
                    };
                    if let Err(error) = server.try_run(9, &sql) {
                        assert!(error.to_string().contains("conflict"), "{sql}: {error}");
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
            });
        });
        let (by_index, by_list) = (by_index.into_inner(), by_list.into_inner());
        println!("WRITERS {method}, on disk: {on_disk}: {by_index} reads by index, {by_list} with the list");
        println!("PART {} {method} disk={on_disk}: {:.2} s, {by_list} reads with the list", setup + 1, started.elapsed().as_secs_f64());
        assert!(
            by_list > 0,
            "{method}, on disk: {on_disk}: no read used the list"
        );
        for v in 0..12 {
            let (one, every) = conditions(1, 0, v, 0);
            assert_eq!(rows(&server, 1, &one), rows(&server, 1, &every), "{one}");
        }
    }
}

/// Undo takes the entry of the new version away before the old one is back.
/// Another transaction that reads in between still finds the row.
#[test]
fn a_row_is_found_while_its_update_is_undone() {
    let pauses = [
        MutationTestPhase::BeforeUndoTopology,
        MutationTestPhase::UndoIndexRemoved,
        MutationTestPhase::UndoVersionRemoved,
    ];
    for (method, on_disk) in SETUPS {
        for undo in ["ROLLBACK", "ROLLBACK TO SAVEPOINT s"] {
            for pause in pauses {
                let setup = format!("{method}, on disk: {on_disk}, {undo} at {pause:?}");
                let server = Server::start(method, on_disk);
                let row = vec![(5, 5, 1)];
                server.run(1, "BEGIN");
                assert_eq!(rows(&server, 1, "id = 5"), row, "{setup}");
                for sql in [
                    "BEGIN",
                    "SAVEPOINT s",
                    "UPDATE items SET owner = 9 WHERE id = 5",
                ] {
                    server.run(2, sql);
                }
                let (paused, is_paused) = channel();
                let (go_on, may_go_on) = channel::<()>();
                let may_go_on = parking_lot::Mutex::new(may_go_on);
                let first = AtomicBool::new(true);
                server.at_phase(move |phase| {
                    if phase == pause && first.swap(false, Ordering::SeqCst) {
                        paused.send(()).expect("test waits");
                        let _ = may_go_on.lock().recv_timeout(Duration::from_secs(10));
                    }
                });
                std::thread::scope(|scope| {
                    let server = &server;
                    scope.spawn(move || server.run(2, undo));
                    is_paused
                        .recv_timeout(Duration::from_secs(20))
                        .expect("the undo reached the pause");
                    let reads = [1, 3].map(|connection| {
                        let (read, is_read) = channel();
                        scope.spawn(move || {
                            let found = ["id = 5", "v = 5 AND owner < 9"]
                                .map(|condition| rows(server, connection, condition));
                            read.send(found).expect("test waits");
                        });
                        is_read
                    });
                    // Of a row whose writer is gone, the unique check removes
                    // the entry.
                    let (insert, is_inserted) = channel();
                    scope.spawn(move || {
                        let sql = "INSERT INTO items (id, v, owner) VALUES (5, 77, 1) ON CONFLICT (id) DO NOTHING";
                        let _ = insert.send(server.try_run(4, sql).map(|answer| answer.affected_rows));
                    });
                    // Some of them wait for the undo.
                    let early = reads
                        .each_ref()
                        .map(|read| read.recv_timeout(Duration::from_millis(300)).ok());
                    let _ = go_on.send(());
                    for (early, read) in early.into_iter().zip(reads) {
                        let [by_id, by_value] = early.unwrap_or_else(|| {
                            read.recv_timeout(Duration::from_secs(60))
                                .expect("the read ended")
                        });
                        assert_eq!(by_id, row, "{setup}");
                        let ids: Vec<i64> = by_value.iter().map(|row| row.0).collect();
                        assert_eq!(ids, first_rows(5), "{setup}");
                    }
                    let inserted = is_inserted.recv_timeout(Duration::from_secs(60));
                    match inserted.expect("the insert ended") {
                        Ok(count) => assert_eq!(count, 0, "{setup}: the key is taken"),
                        Err(error) => {
                            assert!(error.to_string().contains("conflict"), "{setup}: {error}");
                        }
                    }
                });
                let _ = server.try_run(2, "ROLLBACK");
                for connection in [1, 3] {
                    let found = rows(&server, connection, "id = 5");
                    assert_eq!(found, row, "{setup}: after the undo");
                }
                server.run(1, "COMMIT");
            }
        }
    }
}
