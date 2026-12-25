//! Index entries that are missing after short transactions with undo,
//! checkpoints and the removal of old versions; and an insert during an undo.

use super::index_store::MutationTestPhase;
use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Duration;

struct Server {
    runtime: RedDBRuntime,
    log: parking_lot::Mutex<Vec<(u64, String)>>,
    _directory: tempfile::TempDir,
}

impl Server {
    fn start(method: &str, on_disk: bool) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("data.rdb"))
            .with_bounded_disk_residency(on_disk);
        let server = Self {
            runtime: RedDBRuntime::with_options(options).expect("runtime"),
            log: Default::default(),
            _directory: directory,
        };
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false".to_string(),
            "CREATE TABLE items (id INTEGER, v INTEGER, owner INTEGER, org TEXT)".to_string(),
            "CREATE UNIQUE INDEX items_id ON items (id)".to_string(),
            format!("CREATE INDEX items_v ON items (v) USING {method}"),
        ] {
            server.run(1, &sql).expect("setup");
        }
        let rows: Vec<String> = (0..300)
            .map(|id| format!("({id}, {}, {owner}, 'org{owner}')", id % 30, owner = id % 4))
            .collect();
        server
            .run(
                1,
                &format!(
                    "INSERT INTO items (id, v, owner, org) VALUES {}",
                    rows.join(", ")
                ),
            )
            .expect("rows");
        if on_disk {
            server.runtime.flush().expect("checkpoint");
        }
        server
    }

    fn run(&self, connection: u64, sql: &str) -> RedDBResult<crate::runtime::RuntimeQueryResult> {
        set_current_connection_id(71_500 + connection);
        let result = self.runtime.execute_query(sql);
        clear_current_connection_id();
        result
    }

    /// Runs and logs. Returns whether another writer won.
    fn write(&self, connection: u64, sql: &str) -> bool {
        let result = self.run(connection, sql);
        let end = match &result {
            Ok(done) => format!("{sql} -> {}", done.affected_rows),
            Err(error) => format!("{sql} -> {error}"),
        };
        self.log.lock().push((connection, end));
        match result {
            Ok(_) => false,
            Err(error) if error.to_string().contains("conflict") => true,
            Err(error) => panic!("connection {connection}: {sql}: {error}"),
        }
    }

    fn note(&self, what: &str) {
        self.log.lock().push((0, what.to_string()));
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

    fn explain(&self, id: i64) {
        println!("---- history of row {id}");
        let log = self.log.lock();
        let touched = format!("id = {id} ");
        let named =
            |text: &str| format!("{text} ").contains(&touched) || text.contains("AND id < 60");
        let who: std::collections::HashSet<u64> = log
            .iter()
            .filter(|(_, text)| named(text))
            .map(|(who, _)| *who)
            .collect();
        for (position, (connection, text)) in log.iter().enumerate() {
            let ends = who.contains(connection)
                && ["BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT"]
                    .iter()
                    .any(|word| text.starts_with(word));
            if named(text) || ends || *connection == 0 {
                println!("{position} c{connection} {text}");
            }
        }
        let store = self.runtime.db().store();
        let manager = store.get_collection("items").expect("items");
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                let row = entity.data.as_row().expect("row");
                if matches!(row.get_field("id"), Some(Value::Integer(n) | Value::BigInt(n)) if *n == id) {
                    println!(
                        "version {} logical {} xmin {} xmax {}: {}",
                        entity.id.raw(),
                        entity.logical_id().raw(),
                        entity.xmin,
                        entity.xmax,
                        self.runtime.index_store_ref().describe_btree_row("items", entity.id),
                    );
                }
                true
            })
            .expect("walk");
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

fn one_transaction(
    server: &Server,
    connection: u64,
    random: &mut Random,
    new_id: &mut u64,
    undo: bool,
) {
    server.write(connection, "BEGIN");
    let mut saved = false;
    for _ in 0..2 + random.below(5) {
        let id = match random.below(5) {
            0 => random.below(300),
            _ => random.below(37) * 8 + connection % 8,
        };
        let (from, to) = (random.below(12), random.below(12));
        let sql = match random.below(if undo { 12 } else { 10 }) {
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
        if server.write(connection, &sql) {
            break;
        }
    }
    let commit = !undo || random.below(4) > 0;
    if !commit || server.write(connection, "COMMIT") {
        let result = self::ended(server, connection);
        server.note(&format!("c{connection} ended: {result}"));
    }
}

fn ended(server: &Server, connection: u64) -> String {
    match server.run(connection, "ROLLBACK") {
        Ok(_) => "ROLLBACK".to_string(),
        Err(error) => error.to_string(),
    }
}

/// `other`: statements without a transaction beside them. `reclaim`: old
/// versions are removed. `undo`: with savepoints and rollbacks.
fn lost(method: &str, seed: u64, other: bool, reclaim: bool, undo: bool) -> usize {
    let server = Server::start(method, true);
    if seed % 2 == 1 {
        // Some short ways are closed while a test listens.
        let hook: Arc<dyn Fn(&str, MutationTestPhase) + Send + Sync> = Arc::new(|_, _| {});
        server
            .runtime
            .index_store_ref()
            .set_mutation_test_hook(Some(hook));
    }
    let running = AtomicUsize::new(8);
    std::thread::scope(|scope| {
        let (server, running) = (&server, &running);
        struct Done<'a>(&'a AtomicUsize);
        impl Drop for Done<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        for writer in 0..8 {
            scope.spawn(move || {
                let _done = Done(running);
                let mut random = Random((seed + 1) << 32 | (writer + 1) * 7_919);
                let mut new_id = 10_000 * (writer + 1);
                for _ in 0..40 {
                    one_transaction(server, 10 + writer, &mut random, &mut new_id, undo);
                }
            });
        }
        scope.spawn(move || {
            let mut random = Random(seed + 99);
            while running.load(Ordering::SeqCst) > 0 {
                let id = random.below(300);
                match random.below(6) {
                    0 | 1 => {
                        server.note("checkpoint begins");
                        server.runtime.flush().expect("checkpoint");
                        server.note("checkpoint ends");
                    }
                    2 if reclaim => {
                        server.note("reclaim begins");
                        server.runtime.try_reclaim_history_tick();
                        server.note("reclaim ends");
                    }
                    3 if other => {
                        server.write(9, &format!("DELETE FROM items WHERE id = {id}"));
                    }
                    4 if other => {
                        server.write(
                            9,
                            &format!("UPDATE items SET v = {} WHERE id = {id}", id % 12),
                        );
                    }
                    5 if other => {
                        server.write(
                            9,
                            &format!("UPDATE items SET owner = owner + 1 WHERE id = {id}"),
                        );
                    }
                    _ => {}
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        });
    });
    let mut missing = Vec::new();
    for v in 0..30 {
        let every = server.ids(1, &format!("v + 0 = {v}"));
        let found = server.ids(1, &format!("v = {v}"));
        missing.extend(every.iter().filter(|id| !found.contains(id)).copied());
        assert!(
            found.iter().all(|id| every.contains(id)),
            "too many for v = {v}"
        );
    }
    let setup = format!("{method} seed {seed} other {other} reclaim {reclaim} undo {undo}");
    println!("LOST {setup}: {missing:?}");
    for id in missing.iter().take(2) {
        server.explain(*id);
    }
    missing.len()
}

#[test]
fn lost_entries() {
    let mut total = 0;
    for seed in 0..6 {
        for (other, reclaim, undo) in [
            (true, true, true),
            (false, true, true),
            (true, false, true),
            (true, true, false),
            (false, false, true),
        ] {
            total += lost("BTREE", seed, other, reclaim, undo);
        }
        total += lost("HASH", seed, true, true, true);
    }
    assert_eq!(total, 0);
}

#[test]
fn insert_during_undo() {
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
                    let server = Server::start(method, on_disk);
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

/// Two writers change one row, in every order of their statements and ends.
#[test]
fn two_writers_of_one_row() {
    let mut wrong = 0;
    for (method, on_disk) in [
        ("HASH", false),
        ("BTREE", false),
        ("HASH", true),
        ("BTREE", true),
    ] {
        let server = Server::start(method, on_disk);
        let change = |what: &str, id: usize| match what {
            "delete" => format!("DELETE FROM items WHERE id = {id}"),
            "key" => format!("UPDATE items SET v = 200 WHERE id = {id}"),
            _ => format!("UPDATE items SET owner = owner + 1 WHERE id = {id}"),
        };
        let mut cases = Vec::new();
        for first in ["owner", "key", "delete"] {
            for second in ["owner", "key", "delete"] {
                for ends in [
                    "", "2C", "2R", "2C 3C", "2C 3R", "2R 3C", "2R 3R", "3C 2C", "3C 2R", "3R 2C",
                    "3R 2R",
                ] {
                    cases.push((first, second, ends));
                }
            }
        }
        for (id, (first, second, ends)) in cases.iter().enumerate() {
            let said = |answer: RedDBResult<crate::runtime::RuntimeQueryResult>| match answer {
                Ok(done) => done.affected_rows.to_string(),
                Err(error) => error.to_string(),
            };
            let mut story = Vec::new();
            server.run(2, "BEGIN").expect("BEGIN");
            story.push(said(server.run(2, &change(first, id))));
            // The second writer has no transaction of its own when only the
            // first one ends.
            let own = ends.len() != 2 && !ends.is_empty();
            if own {
                server.run(3, "BEGIN").expect("BEGIN");
            }
            if !ends.is_empty() {
                story.push(said(server.run(3, &change(second, id))));
            }
            for end in ends.split_whitespace() {
                let (connection, end) = end.split_at(1);
                let sql = if end == "C" { "COMMIT" } else { "ROLLBACK" };
                story.push(said(
                    server.run(connection.parse().expect("connection"), sql),
                ));
            }
            let _ = server.run(2, "ROLLBACK");
            let _ = server.run(3, "ROLLBACK");
            let rows = server.ids(1, &format!("id + 0 = {id}")).len();
            let by_id = server.ids(1, &format!("id = {id}")).len();
            let by_v = [id % 30, 200]
                .iter()
                .map(|v| {
                    let found = server.ids(1, &format!("v = {v}"));
                    found.iter().filter(|found| **found == id as i64).count()
                })
                .sum::<usize>();
            if rows > 1 || by_id != rows || by_v != rows {
                wrong += 1;
                println!("PAIR {method} disk {on_disk} {first}, {second}, ends {ends:?}: {rows} rows, {by_id} by id, {by_v} by v; {story:?}");
                let again = said(server.run(
                    1,
                    &format!("INSERT INTO items (id, v, owner) VALUES ({id}, 1, 1)"),
                ));
                let rows = server.ids(1, &format!("id + 0 = {id}")).len();
                println!("     INSERT of the same id: {again}; {rows} rows with this id");
            }
        }
        println!(
            "PAIRS {method} disk {on_disk}: {} cases, {wrong} wrong so far",
            cases.len()
        );
    }
    assert_eq!(wrong, 0);
}
