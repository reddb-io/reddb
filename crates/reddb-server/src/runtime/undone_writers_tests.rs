//! What two writers of one row leave behind when one or both are undone, and an
//! INSERT during an undo. The indexes must hold what a full read shows, and a
//! unique key must be there once.

use super::index_store::MutationTestPhase;
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Duration;

type Answer = RedDBResult<crate::runtime::RuntimeQueryResult>;

struct Server {
    runtime: RedDBRuntime,
    options: RedDBOptions,
    _directory: tempfile::TempDir,
}

impl Server {
    /// `key`: how `id` is unique. `method`: of the index of `v`.
    fn start(key: &str, method: &str, on_disk: bool, rows: usize) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("data.rdb"))
            .with_bounded_disk_residency(on_disk);
        let server = Self {
            runtime: RedDBRuntime::with_options(options.clone()).expect("runtime"),
            options,
            _directory: directory,
        };
        let primary = if key == "PRIMARY KEY" { key } else { "" };
        server.must(&format!(
            "CREATE TABLE items (id INTEGER {primary}, v INTEGER, owner INTEGER)"
        ));
        if primary.is_empty() {
            server.must(&format!(
                "CREATE UNIQUE INDEX items_id ON items (id) USING {key}"
            ));
        }
        server.must(&format!("CREATE INDEX items_v ON items (v) USING {method}"));
        let rows: Vec<String> = (0..rows)
            .map(|id| format!("({id}, {}, 1)", id % 30))
            .collect();
        for rows in rows.chunks(300) {
            server.must(&format!(
                "INSERT INTO items (id, v, owner) VALUES {}",
                rows.join(", ")
            ));
        }
        if on_disk {
            server.runtime.flush().expect("checkpoint");
        }
        server.no_result_cache();
        server
    }

    fn no_result_cache(&self) {
        self.must("SET CONFIG runtime.result_cache.enabled = false");
    }

    fn must(&self, sql: &str) {
        self.run(1, sql).expect(sql);
    }

    fn run(&self, connection: u64, sql: &str) -> Answer {
        set_current_connection_id(71_500 + connection);
        let result = self.runtime.execute_query(sql);
        clear_current_connection_id();
        result
    }

    fn restart(self) -> Self {
        let Self {
            runtime,
            options,
            _directory,
        } = self;
        drop(runtime);
        let server = Self {
            runtime: RedDBRuntime::with_options(options.clone()).expect("restart"),
            options,
            _directory,
        };
        server.no_result_cache();
        server
    }

    fn ids(&self, connection: u64, condition: &str) -> Vec<i64> {
        let sql = format!("SELECT id FROM items WHERE {condition}");
        let answer = self
            .run(connection, &sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let mut ids: Vec<i64> = answer
            .result
            .records
            .iter()
            .map(|row| match row.get("id") {
                Some(Value::Integer(id) | Value::BigInt(id)) => *id,
                other => panic!("{sql}: {other:?}"),
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Every row as (id, v), read without an index.
    fn all(&self) -> Vec<(i64, i64)> {
        let answer = self.run(1, "SELECT id, v FROM items").expect("all rows");
        let number =
            |row: &crate::storage::query::unified::UnifiedRecord, name: &str| match row.get(name) {
                Some(Value::Integer(number) | Value::BigInt(number)) => *number,
                other => panic!("{name}: {other:?}"),
            };
        let rows = answer.result.records.iter();
        rows.map(|row| (number(row, "id"), number(row, "v")))
            .collect()
    }

    /// What is wrong with row `id` and the row that an UPDATE of its id makes.
    fn faults(&self, id: usize) -> Vec<String> {
        self.faults_beside(id, &self.all())
    }

    /// [`faults`](Self::faults), where `all` are the rows of the table.
    fn faults_beside(&self, id: usize, all: &[(i64, i64)]) -> Vec<String> {
        let mut faults = Vec::new();
        for id in [id, id + MOVED] {
            let rows = all.iter().filter(|(row, _)| *row == id as i64).count();
            let found = self.ids(1, &format!("id = {id}")).len();
            if rows > 1 || found != rows {
                faults.push(format!("id {id}: {rows} rows, {found} by the index"));
            }
        }
        for v in [1, id as i64 % 30, 200] {
            let of_row = |row: &i64| *row as usize % MOVED == id;
            let mut rows: Vec<i64> = all
                .iter()
                .filter(|(row, value)| *value == v && of_row(row))
                .map(|(row, _)| *row)
                .collect();
            rows.sort_unstable();
            let mut found = self.ids(1, &format!("v = {v}"));
            found.retain(of_row);
            if rows != found {
                faults.push(format!("v {v}: rows {rows:?}, {found:?} by the index"));
            }
        }
        faults
    }
}

const MOVED: usize = 10_000;

fn change(what: &str, id: usize) -> String {
    match what {
        "delete" => format!("DELETE FROM items WHERE id = {id}"),
        "insert" => format!("INSERT INTO items (id, v, owner) VALUES ({id}, 1, 1)"),
        "id" => format!("UPDATE items SET id = {} WHERE id = {id}", id + MOVED),
        "v" => format!("UPDATE items SET v = 200 WHERE id = {id}"),
        _ => format!("UPDATE items SET owner = owner + 1 WHERE id = {id}"),
    }
}

fn said(answer: Answer) -> String {
    match answer {
        Ok(done) => done.affected_rows.to_string(),
        Err(error) => error.to_string(),
    }
}

/// How a transaction ends: COMMIT, ROLLBACK, ROLLBACK TO its savepoint and
/// COMMIT, or its connection breaks.
const ENDS: [&str; 4] = ["C", "R", "T", "X"];

fn end(server: &Server, connection: u64, how: &str) -> String {
    match how {
        "C" => said(server.run(connection, "COMMIT")),
        "R" => said(server.run(connection, "ROLLBACK")),
        "T" => {
            let undone = said(server.run(connection, "ROLLBACK TO SAVEPOINT s"));
            format!("{undone}, {}", said(server.run(connection, "COMMIT")))
        }
        _ => {
            // What every session does when its connection is gone.
            let id = 71_500 + connection;
            let undone = server.runtime.rollback_connection(id);
            server.runtime.end_connection(id);
            undone.map_or_else(|error| error.to_string(), |_| "broken".to_string())
        }
    }
}

/// Two writers change one row, in every order of their statements and ends.
fn two_writers(key: &str, method: &str, on_disk: bool) {
    let mut cases = Vec::new();
    for first in ["owner", "v", "id", "delete"] {
        for second in ["owner", "v", "id", "delete", "insert"] {
            for one in ENDS {
                // The second writer has no transaction.
                cases.push((first, second, vec![(2, one)]));
                for two in ENDS {
                    cases.push((first, second, vec![(2, one), (3, two)]));
                    cases.push((first, second, vec![(3, two), (2, one)]));
                }
            }
        }
    }
    let server = Server::start(key, method, on_disk, cases.len());
    let mut stories = Vec::new();
    let mut wrong = 0;
    for (id, (first, second, ends)) in cases.iter().enumerate() {
        let mut story = Vec::new();
        for (connection, what) in [(2, first), (3, second)] {
            if ends.iter().any(|(ending, _)| *ending == connection) {
                for sql in ["BEGIN", "SAVEPOINT s"] {
                    server.run(connection, sql).expect(sql);
                }
            }
            story.push(said(server.run(connection, &change(what, id))));
        }
        for (connection, how) in ends {
            story.push(end(&server, *connection, how));
        }
        for connection in [2, 3] {
            let _ = server.run(connection, "ROLLBACK");
        }
        let story = format!(
            "{key}, {method}, disk {on_disk}: {first}, {second}, {ends:?}, answers {story:?}"
        );
        let faults = server.faults(id);
        if !faults.is_empty() {
            wrong += 1;
            println!("PAIR {story}: {faults:?}");
        }
        stories.push(story);
    }
    println!(
        "PAIRS {key}, {method}, disk {on_disk}: {} cases, {wrong} wrong",
        cases.len()
    );
    let mut check = |server: &Server, when: &str| {
        let mut now = 0;
        let all = server.all();
        for (id, story) in stories.iter().enumerate() {
            let faults = server.faults_beside(id, &all);
            if !faults.is_empty() {
                now += 1;
                println!("PAIR {when} {story}: {faults:?}");
            }
        }
        println!("PAIRS {key}, {method}, disk {on_disk} {when}: {now} wrong");
        wrong += now;
    };
    server.runtime.flush().expect("checkpoint");
    check(&server, "after a checkpoint");
    check(&server.restart(), "after a restart");
    assert_eq!(wrong, 0, "{key}, {method}, disk {on_disk}");
}

/// A writer takes a key away from its row and is still open: nobody else gets
/// the key, readers still find the row by it, and after the end the indexes
/// hold what a full read shows.
fn key_of_an_open_writer(key: &str, method: &str, on_disk: bool) {
    let writers: [&[&str]; 6] = [
        &["delete"],
        &["id"],
        &["delete", "insert"],
        &["id", "insert"],
        &["delete", "SAVEPOINT s", "insert", "ROLLBACK TO SAVEPOINT s"],
        &["id", "SAVEPOINT s", "insert", "ROLLBACK TO SAVEPOINT s"],
    ];
    let others = [
        "INSERT INTO items (id, v, owner) VALUES ({id}, 1, 1)",
        "INSERT INTO items (id, v, owner) VALUES ({id}, 1, 1) ON CONFLICT (id) DO NOTHING",
        "INSERT INTO items (id, v, owner) VALUES ({new}, 1, 1), ({id}, 1, 1)",
        "UPDATE items SET id = {id} WHERE id = {spare}",
    ];
    let mut cases = Vec::new();
    for writer in writers {
        for other in others {
            for end in ENDS {
                for checkpoint in [false, true] {
                    cases.push((writer, other, end, checkpoint));
                }
            }
        }
    }
    let server = Server::start(key, method, on_disk, 2 * cases.len());
    let mut wrong = 0;
    let mut stories = Vec::new();
    for (id, (writer, other, how, checkpoint)) in cases.iter().enumerate() {
        for sql in ["BEGIN", "SAVEPOINT s"] {
            server.run(2, sql).expect(sql);
        }
        for what in *writer {
            let sql = match *what {
                "delete" | "id" | "insert" => change(what, id),
                sql => sql.to_string(),
            };
            server.run(2, &sql).expect(&sql);
        }
        if *checkpoint {
            server.runtime.flush().expect("checkpoint");
        }
        let mut faults = server.faults(id);
        let other = other
            .replace("{id}", &id.to_string())
            .replace("{new}", &(id + 3 * MOVED).to_string())
            .replace("{spare}", &(id + cases.len()).to_string());
        let answer = server.run(3, &other).map(|done| done.affected_rows);
        let refused =
            |error: &crate::RedDBError| error.to_string().contains("serialization conflict");
        if !answer.as_ref().is_err_and(refused) {
            faults.push("the other one is not told to try again".to_string());
        }
        let ended = end(&server, 2, how);
        let _ = server.run(2, "ROLLBACK");
        faults.extend(server.faults(id));
        faults.extend(server.faults(id + cases.len()));
        let story = format!(
            "{key}, {method}, disk {on_disk}, checkpoint {checkpoint}: {writer:?}, {other}, {how}: {answer:?}, {ended}"
        );
        if !faults.is_empty() {
            wrong += 1;
            println!("OPEN {story}: {faults:?}");
        }
        stories.push(story);
    }
    println!(
        "OPENS {key}, {method}, disk {on_disk}: {} cases, {wrong} wrong",
        cases.len()
    );
    server.runtime.flush().expect("checkpoint");
    let server = server.restart();
    let all = server.all();
    for (id, story) in stories.iter().enumerate() {
        let faults = server.faults_beside(id, &all);
        if !faults.is_empty() {
            wrong += 1;
            println!("OPEN after a restart {story}: {faults:?}");
        }
    }
    assert_eq!(wrong, 0, "{key}, {method}, disk {on_disk}");
}

#[test]
fn two_writers_of_one_row_hash_in_memory() {
    two_writers("HASH", "HASH", false);
}

#[test]
fn the_key_of_an_open_writer_stays_taken_hash_in_memory() {
    key_of_an_open_writer("HASH", "HASH", false);
}

#[test]
fn two_writers_of_one_row_hash_on_disk() {
    two_writers("HASH", "HASH", true);
}

#[test]
fn the_key_of_an_open_writer_stays_taken_hash_on_disk() {
    key_of_an_open_writer("HASH", "HASH", true);
}

#[test]
fn two_writers_of_one_row_btree_in_memory() {
    two_writers("BTREE", "BTREE", false);
}

#[test]
fn the_key_of_an_open_writer_stays_taken_btree_in_memory() {
    key_of_an_open_writer("BTREE", "BTREE", false);
}

#[test]
fn two_writers_of_one_row_btree_on_disk() {
    two_writers("BTREE", "BTREE", true);
}

#[test]
fn the_key_of_an_open_writer_stays_taken_btree_on_disk() {
    key_of_an_open_writer("BTREE", "BTREE", true);
}

#[test]
fn two_writers_of_one_row_primary_key_in_memory() {
    two_writers("PRIMARY KEY", "BTREE", false);
}

#[test]
fn the_key_of_an_open_writer_stays_taken_primary_key_in_memory() {
    key_of_an_open_writer("PRIMARY KEY", "BTREE", false);
}

#[test]
fn two_writers_of_one_row_primary_key_on_disk() {
    two_writers("PRIMARY KEY", "BTREE", true);
}

#[test]
fn the_key_of_an_open_writer_stays_taken_primary_key_on_disk() {
    key_of_an_open_writer("PRIMARY KEY", "BTREE", true);
}

#[test]
fn an_insert_during_an_undo_finds_the_key() {
    let mut wrong = 0;
    for (method, on_disk) in [
        ("HASH", false),
        ("BTREE", false),
        ("HASH", true),
        ("BTREE", true),
    ] {
        for undo in ["ROLLBACK", "ROLLBACK TO SAVEPOINT s"] {
            for pause in [
                MutationTestPhase::BeforeUndoTopology,
                MutationTestPhase::UndoIndexRemoved,
                MutationTestPhase::UndoVersionRemoved,
            ] {
                for insert in [
                    "INSERT INTO items (id, v, owner) VALUES (5, 77, 1) ON CONFLICT (id) DO NOTHING",
                    "INSERT INTO items (id, v, owner) VALUES (5, 77, 1)",
                ] {
                    let server = Server::start(method, method, on_disk, 30);
                    for sql in ["BEGIN", "SAVEPOINT s", "UPDATE items SET owner = 9 WHERE id = 5"] {
                        server.run(2, sql).expect(sql);
                    }
                    let (paused, is_paused) = channel();
                    let (go_on, may_go_on) = channel::<()>();
                    let may_go_on = parking_lot::Mutex::new(may_go_on);
                    let first = AtomicBool::new(true);
                    let hook: Arc<dyn Fn(&str, MutationTestPhase) + Send + Sync> =
                        Arc::new(move |table: &str, phase| {
                            if table == "items" && phase == pause && first.swap(false, Ordering::SeqCst) {
                                paused.send(()).expect("test waits");
                                let _ = may_go_on.lock().recv_timeout(Duration::from_secs(10));
                            }
                        });
                    server.runtime.index_store_ref().set_mutation_test_hook(Some(hook));
                    let mut early = true;
                    let answer = std::thread::scope(|scope| {
                        let server = &server;
                        let undone = scope.spawn(move || server.run(2, undo).map(|_| ()));
                        is_paused.recv_timeout(Duration::from_secs(20)).expect("paused");
                        let (done, is_done) = channel();
                        scope.spawn(move || {
                            let answer = server.run(4, insert);
                            let _ = done.send(match answer {
                                Ok(done) => format!("{} rows", done.affected_rows),
                                Err(error) => error.to_string(),
                            });
                        });
                        let answer = is_done.recv_timeout(Duration::from_millis(300)).unwrap_or_else(|_| {
                            early = false;
                            let _ = go_on.send(());
                            is_done.recv_timeout(Duration::from_secs(60)).expect("inserted")
                        });
                        let _ = go_on.send(());
                        undone.join().expect("undo thread").expect("undo");
                        answer
                    });
                    let _ = server.run(2, "ROLLBACK");
                    let rows = server.ids(1, "id + 0 = 5").len();
                    let by_index = server.ids(1, "id = 5").len();
                    println!(
                        "UNDO {method} disk {on_disk} {undo} {pause:?} {}: early {early}, {answer}; {rows} rows, {by_index} by index",
                        if insert.contains("CONFLICT") { "on conflict" } else { "plain" },
                    );
                    wrong += usize::from(rows != 1 || by_index != 1);
                }
            }
        }
    }
    assert_eq!(wrong, 0);
}
