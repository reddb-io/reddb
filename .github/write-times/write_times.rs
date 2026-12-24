//! INSERTs of 8 clients, and what a cached read costs them. Not for main.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use super::*;
use crate::runtime::execution_context::{clear_current_auth_identity, set_current_auth_identity};

const CLIENTS: u64 = 8;

fn open(tables: u64) -> (tempfile::TempDir, Arc<RedDBRuntime>) {
    let directory = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(directory.path().join("times.rdb"))
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
    let runtime = RedDBRuntime::with_options(options).expect("open");
    for table in 0..tables {
        for sql in [
            format!("CREATE TABLE t{table} (id BIGINT PRIMARY KEY, val TEXT, n BIGINT)"),
            format!("INSERT INTO t{table} (id, val, n) VALUES (-1, 'first', 0)"),
        ] {
            runtime.execute_query(&sql).expect("prepare");
        }
    }
    // Saved tables, as after some time of use.
    runtime.checkpoint().expect("checkpoint");
    runtime.checkpoint().expect("checkpoint");
    (directory, Arc::new(runtime))
}

/// Statements per second, and statements per flush of the log.
fn measure(name: &str, tables: u64, rows: u64, cached_read: bool) {
    let (_directory, runtime) = open(tables);
    if cached_read {
        for _ in 0..4 {
            runtime
                .execute_query("SELECT n FROM t0 WHERE id = -1")
                .expect("read");
        }
        let store = runtime.db().store();
        let on = store.result_cache_epoch().is_some();
        store.ensure_result_cache_epoch().expect("epoch");
        println!("WRITE cached reads alone turn the epoch on: {on}");
    }
    let store = runtime.db().store();
    let before = store.wal_fsync_count();
    let (stop, done) = (AtomicBool::new(false), AtomicU64::new(0));
    let start = Instant::now();
    std::thread::scope(|scope| {
        for client in 0..CLIENTS {
            let (runtime, stop, done) = (&runtime, &stop, &done);
            scope.spawn(move || {
                set_current_auth_identity("writer".to_string(), crate::auth::Role::Write);
                let mut next = client * 10_000_000;
                while !stop.load(Relaxed) {
                    let values: Vec<String> = (next..next + rows)
                        .map(|id| format!("({id}, 'some text of a row', 7)"))
                        .collect();
                    next += rows;
                    let (table, values) = (client % tables, values.join(", "));
                    runtime
                        .execute_query(&format!(
                            "INSERT INTO t{table} (id, val, n) VALUES {values}"
                        ))
                        .expect("insert");
                    done.fetch_add(1, Relaxed);
                }
                clear_current_auth_identity();
            });
        }
        std::thread::sleep(Duration::from_secs(4));
        stop.store(true, Relaxed);
    });
    let done = done.load(Relaxed) as f64;
    let flushes = (store.wal_fsync_count() - before).max(1) as f64;
    println!(
        "WRITE {name:<44} {:>8.0} statements/s {:>6.2} per flush",
        done / start.elapsed().as_secs_f64(),
        done / flushes
    );
}

#[test]
#[ignore = "a measurement"]
fn write_times() {
    if std::env::var_os("IGNORE_CACHE_EPOCH").is_none() {
        measure("1 table, 1 row", 1, 1, false);
        measure("1 table, 10 rows", 1, 10, false);
        measure("8 tables, 1 row", 8, 1, false);
    }
    measure("8 tables, 1 row, after a cached read", 8, 1, true);
    measure("8 tables, 10 rows, after a cached read", 8, 10, true);
}
