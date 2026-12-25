//! Throwaway: the work of `eight_writers_read_what_their_snapshot_holds` with
//! the time of each part and of each kind of statement. The same file runs in
//! both versions, so it uses nothing that only one of them has.

use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use crate::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

const KINDS: [&str; 9] = [
    "begin",
    "change",
    "read-scan",
    "read-index",
    "commit",
    "rollback",
    "beside-change",
    "beside-save",
    "beside-reclaim",
];

#[derive(Default)]
struct Times([(AtomicU64, AtomicU64, AtomicU64); 9]);

impl Times {
    fn add(&self, kind: usize, started: Instant) {
        let micros = started.elapsed().as_micros() as u64;
        self.0[kind].0.fetch_add(1, SeqCst);
        self.0[kind].1.fetch_add(micros, SeqCst);
        self.0[kind].2.fetch_max(micros, SeqCst);
    }
}

struct Server {
    runtime: RedDBRuntime,
    times: Times,
    moved: AtomicUsize,
    wrong: AtomicUsize,
    errors: AtomicUsize,
    _directory: tempfile::TempDir,
}

type Rows = Vec<(i64, i64, i64)>;

impl Server {
    fn start(method: &str, on_disk: bool) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let options = RedDBOptions::persistent(directory.path().join("data.rdb"))
            .with_bounded_disk_residency(on_disk);
        let server = Self {
            runtime: RedDBRuntime::with_options(options).expect("runtime"),
            times: Times::default(),
            moved: AtomicUsize::new(0),
            wrong: AtomicUsize::new(0),
            errors: AtomicUsize::new(0),
            _directory: directory,
        };
        let rows: Vec<String> = (0..300)
            .map(|id| format!("({id}, {}, {owner}, 'org{owner}')", id % 30, owner = id % 4))
            .collect();
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false".to_string(),
            "CREATE TABLE items (id INTEGER, v INTEGER, owner INTEGER, org TEXT)".to_string(),
            "CREATE TABLE others (id INTEGER)".to_string(),
            "CREATE UNIQUE INDEX items_id ON items (id)".to_string(),
            format!("CREATE INDEX items_v ON items (v) USING {method}"),
            format!(
                "INSERT INTO items (id, v, owner, org) VALUES {}",
                rows.join(", ")
            ),
        ] {
            server.sql(1, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        if on_disk {
            server.runtime.flush().expect("checkpoint");
        }
        server
    }

    fn sql(&self, connection: u64, sql: &str) -> Result<Rows, String> {
        set_current_connection_id(71_500 + connection);
        let answer = self.runtime.execute_query(sql);
        clear_current_connection_id();
        let answer = answer.map_err(|error| error.to_string())?;
        if !sql.starts_with("SELECT") {
            return Ok(Vec::new());
        }
        let mut rows: Rows = Vec::new();
        for row in &answer.result.records {
            let number = |name: &str| match row.get(name) {
                Some(Value::Integer(number) | Value::BigInt(number)) => *number,
                other => panic!("{sql}: {name} is {other:?}"),
            };
            rows.push((number("id"), number("v"), number("owner")));
        }
        rows.sort_unstable();
        Ok(rows)
    }

    fn timed(&self, kind: usize, connection: u64, sql: &str) -> Result<Rows, String> {
        let started = Instant::now();
        let answer = self.sql(connection, sql);
        self.times.add(kind, started);
        if let Err(error) = &answer {
            if !error.contains("conflict") && self.errors.fetch_add(1, SeqCst) < 3 {
                println!("ERROR connection {connection}: {sql}: {error}");
            }
        }
        answer
    }
}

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

fn one_transaction(server: &Server, connection: u64, random: &mut Random, new_id: &mut u64) {
    let _ = server.timed(0, connection, "BEGIN");
    let mut saved = false;
    for _ in 0..2 + random.below(5) {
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
        if server.timed(1, connection, &sql).is_err() {
            break;
        }
        for _ in 0..2 {
            let (by_index, by_scan) = conditions(random.below(5), id, to, random.below(4));
            let read = |kind: usize, condition: &str| {
                let sql = format!("SELECT id, v, owner FROM items WHERE {condition}");
                server.timed(kind, connection, &sql)
            };
            let before = read(2, &by_scan);
            let found = read(3, &by_index);
            let after = read(2, &by_scan);
            if before != after {
                server.moved.fetch_add(1, SeqCst);
            } else if found != before {
                server.wrong.fetch_add(1, SeqCst);
            }
        }
    }
    let ended = random.below(4) > 0 && server.timed(4, connection, "COMMIT").is_ok();
    if !ended {
        let started = Instant::now();
        let _ = server.sql(connection, "ROLLBACK");
        server.times.add(5, started);
    }
}

#[test]
fn time_of_eight_writers() {
    const WRITERS: u64 = 8;
    let setups = [
        ("HASH", false),
        ("BTREE", false),
        ("HASH", true),
        ("BTREE", true),
    ];
    for (setup, (method, on_disk)) in setups.into_iter().enumerate() {
        let started = Instant::now();
        let server = Server::start(method, on_disk);
        let ready = started.elapsed();
        let running = AtomicUsize::new(WRITERS as usize);
        std::thread::scope(|scope| {
            let (server, running) = (&server, &running);
            struct Done<'a>(&'a AtomicUsize);
            impl Drop for Done<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, SeqCst);
                }
            }
            for writer in 0..WRITERS {
                scope.spawn(move || {
                    let _done = Done(running);
                    let mut random = Random((setup as u64 + 1) << 32 | (writer + 1) * 7_919);
                    let mut new_id = 10_000 * (writer + 1);
                    for _ in 0..25 {
                        one_transaction(server, 10 + writer, &mut random, &mut new_id);
                    }
                });
            }
            scope.spawn(move || {
                let mut random = Random(setup as u64 + 99);
                while running.load(SeqCst) > 0 {
                    let id = random.below(300);
                    let sql = match random.below(8) {
                        0 => format!("DELETE FROM items WHERE id = {id}"),
                        1 => format!("UPDATE items SET v = {} WHERE id = {id}", id % 12),
                        2 => {
                            let started = Instant::now();
                            server.runtime.flush().expect("checkpoint");
                            server.times.add(7, started);
                            continue;
                        }
                        3 => {
                            let started = Instant::now();
                            server.runtime.try_reclaim_history_tick();
                            server.times.add(8, started);
                            continue;
                        }
                        _ => format!("UPDATE items SET owner = owner + 1 WHERE id = {id}"),
                    };
                    let _ = server.timed(6, 9, &sql);
                    std::thread::sleep(Duration::from_millis(2));
                }
            });
        });
        println!(
            "PART {} {method} disk={on_disk}: {:.2} s, start {:.2} s, snapshot moved {}, index wrong {}, errors {}",
            setup + 1,
            started.elapsed().as_secs_f64(),
            ready.as_secs_f64(),
            server.moved.load(SeqCst),
            server.wrong.load(SeqCst),
            server.errors.load(SeqCst),
        );
        for (kind, (count, sum, longest)) in KINDS.iter().zip(&server.times.0) {
            let (count, sum) = (count.load(SeqCst), sum.load(SeqCst));
            println!(
                "  KIND {} {kind}: {count} calls, mean {:.2} ms, longest {:.1} ms",
                setup + 1,
                sum as f64 / 1000.0 / count.max(1) as f64,
                longest.load(SeqCst) as f64 / 1000.0
            );
        }
    }
}
