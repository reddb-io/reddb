//! The longest statement of eight clients that change one table, with a fixed
//! amount of work, so that it can be compared between two programs.
use crate::runtime::execution_context::set_current_connection_id;
use crate::storage::unified::store::set_reader_deferral_wal_bytes_max_for_test;
use crate::{RedDBOptions, RedDBRuntime};
use std::time::{Duration, Instant};

const LOG: u64 = 8 * 1024 * 1024;

fn run(runtime: &RedDBRuntime, sql: &str, waits: &mut Vec<(Duration, Duration, String)>, start: Instant) {
    let began = Instant::now();
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{}: {error}", &sql[..sql.len().min(120)]);
    }
    waits.push((began.elapsed(), began - start, sql[..sql.len().min(40)].to_owned()));
}

#[test]
fn longest_statement_of_eight_clients() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("longest.rdb"))
            .with_memory_budget(1024 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .unwrap();
    let start = Instant::now();
    let mut first = Vec::new();
    for sql in [
        "CREATE TABLE loaded (id INTEGER PRIMARY KEY, grp INTEGER, name TEXT, note TEXT)",
        "CREATE INDEX by_grp ON loaded (grp) USING BTREE",
        "CREATE INDEX by_name ON loaded (name) USING HASH",
        "CREATE INDEX by_both ON loaded (grp, name) USING HASH",
    ] {
        run(&runtime, sql, &mut first, start);
    }
    let note = "note".repeat(30);
    let insert = |from: usize, waits: &mut Vec<_>| {
        let rows: Vec<_> = (from..from + 200)
            .map(|id| format!("({id}, {}, 'n-{id}', '{note}')", id % 16))
            .collect();
        run(&runtime, &format!("INSERT INTO loaded (id, grp, name, note) VALUES {}", rows.join(",")), waits, start);
    };
    for from in (0..34_000).step_by(200) {
        insert(from, &mut first);
    }
    runtime.checkpoint().unwrap();
    let store = runtime.db().store();
    let start = Instant::now();
    let mut all: Vec<(Duration, Duration, String)> = std::thread::scope(|scope| {
        let clients: Vec<_> = (0..8usize)
            .map(|client| {
                let (insert, runtime, store) = (&insert, &runtime, &store);
                scope.spawn(move || {
                    set_current_connection_id(client as u64 + 1);
                    set_reader_deferral_wal_bytes_max_for_test(LOG);
                    let mut waits = Vec::new();
                    for turn in 0..50 {
                        store.reset_delta_sample_clock_for_test();
                        let from = 100_000 * (client + 1) + 200 * turn;
                        // `insert` measures from the same `start`.
                        insert(from, &mut waits);
                        run(runtime, &format!("DELETE FROM loaded WHERE id = {from}"), &mut waits, start);
                        for own in 5 * turn..5 * turn + 5 {
                            run(runtime, &format!("UPDATE loaded SET grp = {} WHERE id = {}", 100 + client, client * 4_000 + own), &mut waits, start);
                        }
                    }
                    waits
                })
            })
            .collect();
        clients.into_iter().flat_map(|client| client.join().unwrap()).collect()
    });
    let whole = start.elapsed();
    all.sort_by(|a, b| b.0.cmp(&a.0));
    let over = |ms: u64| all.iter().filter(|(wait, _, _)| wait.as_millis() as u64 >= ms).count();
    println!(
        "LONGEST whole {:.1} s, {} statements, {} over 100 ms, {} over 1 s, {} over 5 s, log {} bytes",
        whole.as_secs_f64(), all.len(), over(100), over(1_000), over(5_000), store.wal_bytes()
    );
    for (wait, at, sql) in all.iter().take(16) {
        println!("LONGEST {:.2} s, began at {:.1} s: {sql}", wait.as_secs_f64(), at.as_secs_f64());
    }
    println!("LONGEST {:?}", store.paced_primary_telemetry());
    println!("LONGEST {:?}", store.volume_delta_telemetry());
}
