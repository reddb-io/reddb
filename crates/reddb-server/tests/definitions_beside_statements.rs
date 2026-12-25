//! Definitions, reads and writes of many tables at the same time.
//!
//! The nightly length of the first test is a minute:
//! `REDDB_DEFINITIONS_SECONDS=60`.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::storage::{DeployProfile, StoragePackaging, StorageProfileSelection};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn open(path: &Path) -> RedDBRuntime {
    let profile = StorageProfileSelection {
        deploy_profile: DeployProfile::Embedded,
        packaging: StoragePackaging::OperationalDirectory,
        replica_count: 0,
        managed_backup: false,
        wal_retention: false,
    };
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(profile)
        .expect("profile")
        .with_durability_mode(reddb_server::api::DurabilityMode::Async);
    RedDBRuntime::with_options(options).expect("open")
}

fn number(runtime: &RedDBRuntime, sql: &str, column: &str) -> Result<i64, String> {
    let answer = runtime
        .execute_query(sql)
        .map_err(|error| format!("{sql}: {error}"))?;
    let record = answer.result.records.first();
    match record.and_then(|record| record.get(column)) {
        Some(Value::Integer(n) | Value::BigInt(n)) => Ok(*n),
        Some(Value::UnsignedInteger(n)) => Ok(*n as i64),
        other => Err(format!("{sql}: {other:?}")),
    }
}

const CLIENTS: usize = 16;
const TABLES: usize = 100;
/// How many of the clients also change definitions. All definitions stand in one
/// line and give up after 5 s, so with every client in it a slow disk is enough
/// for an error.
const DEFINING: usize = 4;

/// A number from the environment, for a longer or a heavier run.
fn setting(name: &str, usual: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(usual)
}

/// What the definitions of one table have reached. It is written down after the
/// statement has answered, so every later statement must see at least this.
#[derive(Default)]
struct Reached {
    view: AtomicUsize,
    column: AtomicUsize,
}

struct Client<'a> {
    runtime: &'a RedDBRuntime,
    reached: &'a [Reached],
    client: usize,
    /// How far this client is with the definitions of its own tables.
    own: Vec<usize>,
    defining: usize,
}

impl Client<'_> {
    fn run(&self, sql: &str) -> Result<(), String> {
        self.runtime
            .execute_query(sql)
            .map(|_| ())
            .map_err(|error| format!("{sql}: {error}"))
    }

    /// Only one client changes a table, so no two definitions contradict each
    /// other. Reads and writes go to all tables.
    fn define(&mut self, turn: usize) -> Result<(), String> {
        let place = turn % self.own.len();
        let table = place * self.defining + self.client;
        if table >= TABLES {
            return Ok(());
        }
        self.own[place] += 1;
        let n = self.own[place];
        let reached = &self.reached[table];
        match n % 4 {
            0 => {
                self.run(&format!(
                    "CREATE OR REPLACE VIEW w{table} AS SELECT id, {n} AS version FROM t{table}"
                ))?;
                reached.view.store(n, Ordering::SeqCst);
            }
            1 if n < 60 => {
                self.run(&format!("ALTER TABLE t{table} ADD COLUMN c{n} INT"))?;
                reached.column.store(n, Ordering::SeqCst);
            }
            2 => {
                self.run(&format!("CREATE INDEX i{table} ON t{table} (v)"))?;
                self.run(&format!("DROP INDEX i{table} ON t{table}"))?;
            }
            _ => {
                let name = format!("s{table}_{n}");
                self.run(&format!("CREATE TABLE {name} (id INT, v INT)"))?;
                self.run(&format!("INSERT INTO {name} (id, v) VALUES (1, {n})"))?;
                let found = number(
                    self.runtime,
                    &format!("SELECT v FROM {name} WHERE v > 0"),
                    "v",
                )?;
                if found != n as i64 {
                    return Err(format!("{name}: {found} instead of {n}"));
                }
                self.run(&format!("DROP TABLE {name}"))?;
            }
        }
        Ok(())
    }

    fn step(&mut self, turn: usize) -> Result<(), String> {
        let table = (turn * 7 + self.client * 13) % TABLES;
        let reached = &self.reached[table];
        match turn % 8 {
            0 if self.client < self.defining => self.define(turn / 8),
            1 => {
                let id = 100 + self.client * 1_000_000 + turn;
                self.run(&format!(
                    "INSERT INTO t{table} (id, v) VALUES ({id}, {turn})"
                ))?;
                self.run(&format!("DELETE FROM t{table} WHERE id = {id}"))
            }
            2 => self.run(&format!(
                "UPDATE t{table} SET v = {turn} WHERE id = {}",
                self.client
            )),
            3 => {
                let column = reached.column.load(Ordering::SeqCst);
                if column == 0 {
                    return Ok(());
                }
                self.run(&format!("SELECT id, c{column} FROM t{table} WHERE v >= 0"))
            }
            4 => {
                let at_least = reached.view.load(Ordering::SeqCst);
                let sql = format!("SELECT version FROM w{table} WHERE id = 1");
                let version = number(self.runtime, &sql, "version")?;
                if version < at_least as i64 {
                    return Err(format!("{sql}: {version}, after version {at_least}"));
                }
                Ok(())
            }
            5 => {
                let next = (table + 1) % TABLES;
                self.run(&format!(
                    "SELECT t{table}.id FROM t{table} JOIN t{next} ON t{table}.id = t{next}.id \
                     WHERE t{table}.v >= 0"
                ))
            }
            _ => {
                let sql = format!("SELECT COUNT(*) AS n FROM t{table} WHERE id < 100 AND v >= 0");
                let rows = number(self.runtime, &sql, "n")?;
                if rows != CLIENTS as i64 {
                    return Err(format!("{sql}: {rows} rows"));
                }
                Ok(())
            }
        }
    }
}

#[test]
fn definitions_reads_and_writes_of_a_hundred_tables() {
    let seconds = setting("REDDB_DEFINITIONS_SECONDS", 5) as u64;
    let defining = setting("REDDB_DEFINITIONS_CLIENTS", DEFINING).clamp(1, CLIENTS);
    let folder = tempfile::tempdir().expect("folder");
    let runtime = Arc::new(open(&folder.path().join("data")));
    for table in 0..TABLES {
        let rows: Vec<String> = (0..CLIENTS).map(|id| format!("({id}, 0)")).collect();
        for sql in [
            format!("CREATE TABLE t{table} (id INT, v INT)"),
            format!("INSERT INTO t{table} (id, v) VALUES {}", rows.join(", ")),
            format!("CREATE VIEW w{table} AS SELECT id, 0 AS version FROM t{table}"),
        ] {
            runtime.execute_query(&sql).expect(&sql);
        }
    }
    let reached: Arc<Vec<Reached>> = Arc::new((0..TABLES).map(|_| Reached::default()).collect());
    let stop = Arc::new(AtomicBool::new(false));
    let (finished, results) = mpsc::channel();
    for client in 0..CLIENTS {
        let (runtime, reached, stop) = (runtime.clone(), reached.clone(), stop.clone());
        let finished = finished.clone();
        std::thread::spawn(move || {
            set_current_connection_id(77_000 + client as u64);
            let mut one = Client {
                runtime: &runtime,
                reached: &reached,
                client,
                own: vec![0; TABLES.div_ceil(defining)],
                defining,
            };
            // Definitions, writes and reads: how many, how long, the longest.
            let mut times = [(0, Duration::ZERO, Duration::ZERO); 3];
            let mut turn = 0;
            let mut result = Ok(());
            while result.is_ok() && !stop.load(Ordering::Relaxed) {
                let began = Instant::now();
                result = one.step(turn);
                let kind = match turn % 8 {
                    0 if client < defining => 0,
                    1 | 2 => 1,
                    _ => 2,
                };
                let (count, sum, longest) = &mut times[kind];
                *count += 1;
                *sum += began.elapsed();
                *longest = began.elapsed().max(*longest);
                turn += 1;
            }
            let _ = finished.send((client, times, result));
        });
    }
    let end = Instant::now() + Duration::from_secs(seconds);
    let mut faults = Vec::new();
    for _ in 0..CLIENTS {
        let left = end.saturating_duration_since(Instant::now());
        let one = match results.recv_timeout(left) {
            Ok(one) => one,
            Err(_) => {
                stop.store(true, Ordering::Relaxed);
                results
                    .recv_timeout(Duration::from_secs(60))
                    .expect("a client hangs")
            }
        };
        let (client, times, result) = one;
        for (kind, (count, sum, longest)) in ["definitions", "writes", "reads"].iter().zip(times) {
            let mean = sum / count.max(1);
            println!("client {client}: {count} {kind}, mean {mean:?}, longest {longest:?}");
        }
        if let Err(fault) = result {
            stop.store(true, Ordering::Relaxed);
            println!("client {client}: refused: {fault}");
            faults.push(fault);
        } else {
            assert!(times[0].0 > 0 || client >= defining, "client {client}");
        }
    }
    assert!(faults.is_empty(), "{faults:#?}");
}

/// `TRUNCATE` waits for a read that runs, however the read is written: it sees
/// all rows or none.
#[test]
fn a_read_beside_truncate_sees_all_rows_or_none() {
    const ROWS: usize = 4_000;
    let folder = tempfile::tempdir().expect("folder");
    let runtime = open(&folder.path().join("data"));
    let run = |sql: &str| runtime.execute_query(sql).map(|_| ()).expect("statement");
    let rows: Vec<String> = (0..ROWS).map(|id| format!("({id}, {id})")).collect();
    let fill = format!("INSERT INTO t (id, v) VALUES {}", rows.join(", "));
    run("CREATE TABLE t (id INT, v INT)");
    run(&fill);
    for (from, column) in [
        ("SELECT COUNT(*) AS n FROM t", "n"),
        ("EXPLAIN ANALYZE SELECT id FROM t", "actual_rows"),
    ] {
        let stop = AtomicBool::new(false);
        let (all, none) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let faults = std::sync::Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for client in 0..4_usize {
                let (runtime, stop, faults) = (&runtime, &stop, &faults);
                let (all, none) = (&all, &none);
                scope.spawn(move || {
                    set_current_connection_id(79_000 + client as u64);
                    let mut turn = client;
                    while !stop.load(Ordering::Relaxed) {
                        turn += 4;
                        // Another text each time, so that no kept answer is used.
                        let sql = format!("{from} WHERE v > -{turn}");
                        match number(runtime, &sql, column) {
                            Ok(0) => none.fetch_add(1, Ordering::Relaxed),
                            Ok(n) if n == ROWS as i64 => all.fetch_add(1, Ordering::Relaxed),
                            other => {
                                let fault = format!("{sql}: {other:?}");
                                faults.lock().expect("faults").push(fault);
                                return;
                            }
                        };
                    }
                });
            }
            let turns = || {
                for _ in 0..60 {
                    run("TRUNCATE TABLE t");
                    run(&fill);
                }
            };
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(turns));
            stop.store(true, Ordering::Relaxed);
            result.expect("turns");
        });
        let faults = faults.into_inner().expect("faults");
        println!("{from}: {all:?} times all, {none:?} times none, {faults:?}");
        assert!(faults.is_empty(), "{faults:#?}");
        assert!(all.into_inner() > 0, "{from}");
    }
}

/// What the lock of a statement costs. Compare two builds on one machine:
/// `cargo test --release --test definitions_beside_statements -- --ignored --nocapture`.
#[test]
#[ignore = "a measurement"]
fn cost_of_short_statements() {
    let folder = tempfile::tempdir().expect("folder");
    let runtime = Arc::new(open(&folder.path().join("data")));
    for table in 0..6 {
        let rows: Vec<String> = (0..100).map(|id| format!("({id}, {id})")).collect();
        for sql in [
            format!("CREATE TABLE t{table} (id INT PRIMARY KEY, v INT)"),
            format!("CREATE TABLE a{table} (id INT, v INT)"),
            format!("INSERT INTO t{table} (id, v) VALUES {}", rows.join(", ")),
        ] {
            runtime.execute_query(&sql).expect(&sql);
        }
    }
    type Make = fn(usize, usize) -> String;
    let kinds: [(&str, Make); 5] = [
        ("read by key", |table, n| {
            format!("SELECT v FROM t{table} WHERE id = {}", n % 100)
        }),
        // Another text each time, so that no kept answer is used.
        ("read by filter", |table, n| {
            format!("SELECT id FROM t{table} WHERE v = {n}")
        }),
        ("join", |table, n| {
            let other = (table + 1) % 6;
            format!(
                "SELECT t{table}.id FROM t{table} JOIN t{other} ON t{table}.id = t{other}.id \
                 WHERE t{table}.v = {n}"
            )
        }),
        ("insert", |table, n| {
            format!("INSERT INTO a{table} (id, v) VALUES ({n}, {n})")
        }),
        ("update", |table, n| {
            // Two clients never change the same row.
            let id = (n - 1_000) % 6 * 16 + n / 6 % 16;
            format!("UPDATE t{table} SET v = {n} WHERE id = {id}")
        }),
    ];
    for (name, make) in kinds {
        for (clients, own_tables) in [(1, false), (6, false), (6, true)] {
            let began = Instant::now();
            let time = Duration::from_millis(1_500);
            let done: usize = std::thread::scope(|scope| {
                let clients: Vec<_> = (0..clients)
                    .map(|client| {
                        let runtime = runtime.clone();
                        scope.spawn(move || {
                            set_current_connection_id(78_000 + client as u64);
                            let table = if own_tables { client } else { 0 };
                            let mut done = 0;
                            while began.elapsed() < time {
                                let sql = make(table, 1_000 + done * 6 + client);
                                runtime.execute_query(&sql).expect(&sql);
                                done += 1;
                            }
                            done
                        })
                    })
                    .collect();
                clients
                    .into_iter()
                    .map(|client| client.join().expect("client"))
                    .sum()
            });
            let rate = done as f64 / began.elapsed().as_secs_f64();
            println!("COST {name} | {clients} clients | own tables {own_tables} | {rate:.0}");
        }
    }
}
