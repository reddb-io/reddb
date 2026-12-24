//! INSERTs of 8 clients with different keys. Not for main.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use super::*;

const CLIENTS: u64 = 8;

fn measure(name: &str, disk: bool, setup: &[&str], insert: fn(u64) -> String) {
    let directory = tempfile::tempdir().expect("tempdir");
    let options = if disk {
        RedDBOptions::persistent(directory.path().join("times.rdb"))
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
    } else {
        RedDBOptions::in_memory()
    };
    let runtime = Arc::new(RedDBRuntime::with_options(options).expect("open"));
    for sql in setup {
        runtime.execute_query(sql).expect("prepare");
    }
    let (stop, done) = (AtomicBool::new(false), AtomicU64::new(0));
    let start = Instant::now();
    std::thread::scope(|scope| {
        for client in 0..CLIENTS {
            let (runtime, stop, done) = (&runtime, &stop, &done);
            scope.spawn(move || {
                crate::runtime::mvcc::set_current_connection_id(1000 + client);
                let mut key = client * 100_000_000;
                while !stop.load(Relaxed) {
                    key += 1;
                    runtime.execute_query(&insert(key)).expect("insert");
                    done.fetch_add(1, Relaxed);
                }
            });
        }
        std::thread::sleep(Duration::from_secs(3));
        stop.store(true, Relaxed);
    });
    println!(
        "WRITE {name} | {:.0}",
        done.load(Relaxed) as f64 / start.elapsed().as_secs_f64()
    );
}

#[test]
#[ignore = "a measurement"]
fn doc_times() {
    let document: &[&str] = &[
        "CREATE DOCUMENT d",
        "CREATE UNIQUE INDEX d_k ON d (k) USING HASH",
    ];
    let table: &[&str] = &["CREATE TABLE t (id BIGINT PRIMARY KEY, val TEXT)"];
    for (place, disk) in [("memory", false), ("disk", true)] {
        measure(&format!("documents, {place}"), disk, document, |key| {
            format!(r#"INSERT INTO d DOCUMENT VALUES ({{"k":{key},"v":"some text"}})"#)
        });
        measure(
            &format!("documents, ON CONFLICT, {place}"),
            disk,
            document,
            |key| {
                format!(
                    r#"INSERT INTO d DOCUMENT VALUES ({{"k":{key},"v":"some text"}}) ON CONFLICT (k) DO NOTHING"#
                )
            },
        );
        measure(&format!("table, {place}"), disk, table, |key| {
            format!("INSERT INTO t (id, val) VALUES ({key}, 'some text')")
        });
    }
}
