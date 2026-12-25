//! What do transactions cost by the size of the table, and what does an idle
//! one cost the others? Not for main.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

fn on(connection: u64) {
    crate::runtime::mvcc::set_current_connection_id(connection);
}

fn micros(runtime: &RedDBRuntime, sql: &str) -> f64 {
    let start = Instant::now();
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    start.elapsed().as_secs_f64() * 1e6
}

/// The median of at least 5 and at most 200 rounds, or of 4 seconds.
fn median(mut round: impl FnMut() -> f64) -> f64 {
    let start = Instant::now();
    let mut all = Vec::new();
    while all.len() < 5 || (all.len() < 200 && start.elapsed() < Duration::from_secs(4)) {
        all.push(round());
    }
    all.sort_by(f64::total_cmp);
    all[all.len() / 2]
}

struct Keys(u64, u64);

impl Keys {
    fn next(&mut self) -> u64 {
        self.0 = (self.0 + 7919) % self.1;
        self.0
    }
}

/// Statements or transactions per second, their p99 in ms, and refused ones.
fn load(runtime: &RedDBRuntime, clients: u64, rows: u64, inside: bool) -> String {
    let (stop, done, refused) = (AtomicBool::new(false), AtomicU64::new(0), AtomicU64::new(0));
    let start = Instant::now();
    let mut times: Vec<f64> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..clients)
            .map(|client| {
                let (stop, done, refused) = (&stop, &done, &refused);
                scope.spawn(move || {
                    on(100 + client);
                    let mut keys = Keys(client * 977 % rows, rows);
                    let mut times = Vec::new();
                    while !stop.load(Ordering::Relaxed) {
                        let begin = Instant::now();
                        let mut good = true;
                        let change = |id: u64| {
                            let sql = format!("UPDATE t SET amount = amount + 1 WHERE id = {id}");
                            runtime.execute_query(&sql).is_ok()
                        };
                        if inside {
                            micros(runtime, "BEGIN");
                            // Two rows each, in the order of the key.
                            let mut ids = [keys.next(), keys.next()];
                            ids.sort_unstable();
                            good = ids.into_iter().all(change);
                            let end = if good { "COMMIT" } else { "ROLLBACK" };
                            if runtime.execute_query(end).is_err() {
                                good = false;
                                let _ = runtime.execute_query("ROLLBACK");
                            }
                        } else {
                            good &= change(keys.next());
                        }
                        if good {
                            done.fetch_add(1, Ordering::Relaxed);
                            times.push(begin.elapsed().as_secs_f64() * 1e3);
                        } else {
                            refused.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    times
                })
            })
            .collect();
        std::thread::sleep(Duration::from_secs(6));
        stop.store(true, Ordering::Relaxed);
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect()
    });
    let seconds = start.elapsed().as_secs_f64();
    times.sort_by(f64::total_cmp);
    let p99 = times
        .get(times.len() * 99 / 100)
        .copied()
        .unwrap_or(f64::NAN);
    format!(
        "per second {:.0}, p99 {p99:.2} ms, refused {}",
        done.load(Ordering::Relaxed) as f64 / seconds,
        refused.load(Ordering::Relaxed)
    )
}

#[test]
#[ignore = "run by hand"]
fn tx_times() {
    let arm = std::env::var("ARM").unwrap_or_default();
    let rows: u64 = std::env::var("ROWS").unwrap().parse().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let options = RedDBOptions::persistent(directory.path().join("d.rdb"))
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
        .with_memory_budget(4 << 30);
    let runtime = RedDBRuntime::with_options(options).unwrap();
    on(1);
    for sql in [
        "SET CONFIG runtime.result_cache.enabled = false",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, code INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)",
        "CREATE INDEX t_code ON t (code) USING BTREE",
        "CREATE TABLE other (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)",
        "INSERT INTO other (id, amount) VALUES (1, 1)",
    ] {
        micros(&runtime, sql);
    }
    for start in (0..rows).step_by(1000) {
        let values: Vec<String> = (start..(start + 1000).min(rows))
            .map(|id| format!("({id}, {id}, 1, 'note {id}')"))
            .collect();
        micros(
            &runtime,
            &format!(
                "INSERT INTO t (id, code, amount, note) VALUES {}",
                values.join(",")
            ),
        );
    }
    runtime.checkpoint().unwrap();
    let keys = &mut Keys(7, rows);
    let show = |name: &str, value: String| println!("TX {arm} rows={rows} {name}: {value}");

    // One client, inside and outside of a transaction.
    for (name, sql) in [
        ("SELECT by key", "SELECT * FROM t WHERE id = ?"),
        ("SELECT by code", "SELECT * FROM t WHERE code = ?"),
        ("UPDATE", "UPDATE t SET amount = 2 WHERE id = ?"),
        ("DELETE", "DELETE FROM t WHERE id = ?"),
    ] {
        let outside = median(|| micros(&runtime, &sql.replace('?', &keys.next().to_string())));
        let inside = median(|| {
            micros(&runtime, "BEGIN");
            let time = micros(&runtime, &sql.replace('?', &keys.next().to_string()));
            micros(&runtime, "COMMIT");
            time
        });
        show(
            name,
            format!("outside {outside:.0} us, inside {inside:.0} us"),
        );
    }

    // The same outside, beside an idle transaction of another connection.
    for (idle, sqls) in [
        ("nobody", &[][..]),
        ("idle BEGIN", &["BEGIN READ ONLY"][..]),
        (
            "idle BEGIN that changed another table",
            &["BEGIN", "UPDATE other SET amount = 2 WHERE id = 1"][..],
        ),
        (
            "idle BEGIN that changed this table",
            &["BEGIN", "UPDATE t SET amount = 3 WHERE id = 3"][..],
        ),
    ] {
        on(2);
        for sql in sqls {
            micros(&runtime, sql);
        }
        on(1);
        for (name, sql) in [
            ("SELECT by code", "SELECT * FROM t WHERE code = ?"),
            ("LIMIT 1", "SELECT * FROM t WHERE code >= ? LIMIT 1"),
            ("UPDATE by code", "UPDATE t SET amount = 5 WHERE code = ?"),
        ] {
            // Not a row that the idle transaction holds.
            let time = median(|| {
                let id = keys.next().max(10);
                micros(&runtime, &sql.replace('?', &id.to_string()))
            });
            show(&format!("{idle}, {name}"), format!("{time:.0} us"));
        }
        for clients in [8, 48] {
            let value = load(&runtime, clients, rows, false);
            show(&format!("{idle}, {clients} writers"), value);
        }
        if !sqls.is_empty() {
            on(2);
            micros(&runtime, "ROLLBACK");
            on(1);
        }
    }
    for clients in [1, 8] {
        let value = load(&runtime, clients, rows, true);
        show(&format!("{clients} clients, BEGIN 2 UPDATEs COMMIT"), value);
    }
}

/// Are older rows found after the id index was dropped and made again by an
/// `INSERT`?
#[test]
#[ignore = "run by hand"]
fn tx_id_index() {
    for on_disk in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(directory.path().join("d.rdb"));
        let runtime = RedDBRuntime::with_options(options).unwrap();
        on(1);
        micros(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        micros(&runtime, "CREATE TABLE t (id INTEGER, note TEXT)");
        micros(
            &runtime,
            "INSERT INTO t (id, note) VALUES (1, 'a'), (2, 'b')",
        );
        if on_disk {
            runtime.checkpoint().unwrap();
        }
        let look = |when: &str| {
            let count = |sql: &str| runtime.execute_query(sql).unwrap().result.records.len();
            println!(
                "IDINDEX on_disk={on_disk} {when}: id = 1 finds {}, id + 0 = 1 finds {}, indexes {:?}",
                count("SELECT * FROM t WHERE id = 1"),
                count("SELECT * FROM t WHERE id + 0 = 1"),
                runtime.index_store_ref().list_indices("t").iter().map(|index| index.name.clone()).collect::<Vec<_>>()
            );
        };
        look("before");
        println!(
            "IDINDEX drop: {:?}",
            runtime.execute_query("DROP INDEX idx_id ON t").map(|_| ())
        );
        look("dropped");
        micros(&runtime, "INSERT INTO t (id, note) VALUES (3, 'c')");
        look("after an INSERT");
    }
}
