//! Throwaway measurement: a load with several clients, then reads by key.
use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn variable(name: &str) -> String {
    std::env::var(name).unwrap()
}

/// CPU seconds and bytes given to `write` by this process.
fn used() -> (f64, u64) {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    let ticks = fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap();
    let io = std::fs::read_to_string("/proc/self/io").unwrap();
    let written = io
        .lines()
        .find_map(|line| line.strip_prefix("wchar: "))
        .unwrap();
    (ticks / 100.0, written.parse().unwrap())
}

#[test]
#[ignore]
fn load_profile() {
    let rows: u64 = variable("LOAD_ROWS").parse().unwrap();
    let clients: u64 = variable("LOAD_CLIENTS").parse().unwrap();
    let batch: u64 = variable("LOAD_BATCH").parse().unwrap();
    let random = variable("LOAD_KEYS") == "random";
    let key = |n: u64| if random { mix(n + 1) >> 1 } else { n };
    let opening = Instant::now();
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(std::path::Path::new(&variable("LOAD_DIR")).join("load.rdb"))
            .with_memory_budget(4_096 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0),
    )
    .unwrap();
    let opened = opening.elapsed().as_secs_f64();
    let store = runtime.db().store();
    let restart = variable("LOAD_PHASE") == "restart";
    if !restart {
        runtime
            .execute_query("CREATE TABLE loaded (id BIGINT PRIMARY KEY, n INTEGER, note TEXT)")
            .unwrap();
        let before = store.volume_delta_telemetry();
        let (cpu, written) = used();
        let next = AtomicU64::new(0);
        let done = AtomicU64::new(0);
        let waits = parking_lot::Mutex::new(Vec::new());
        let started = Instant::now();
        std::thread::scope(|scope| {
            for _ in 0..clients {
                scope.spawn(|| {
                    let mut mine = Vec::new();
                    loop {
                        let start = next.fetch_add(batch, Ordering::Relaxed);
                        if start >= rows {
                            break;
                        }
                        let values: Vec<_> = (start..(start + batch).min(rows))
                            .map(|n| format!("({}, {}, 'note {:020}')", key(n), n % 1_000, n))
                            .collect();
                        let sql = format!(
                            "INSERT INTO loaded (id, n, note) VALUES {}",
                            values.join(",")
                        );
                        let began = Instant::now();
                        runtime.execute_query(&sql).unwrap();
                        mine.push(began.elapsed().as_secs_f64() * 1e3);
                        done.fetch_add(values.len() as u64, Ordering::Relaxed);
                    }
                    waits.lock().extend(mine);
                });
            }
            let mut seen = before.checkpoints_total;
            while done.load(Ordering::Relaxed) < rows {
                std::thread::sleep(Duration::from_millis(1));
                let now = store.volume_delta_telemetry();
                if now.checkpoints_total != seen {
                    seen = now.checkpoints_total;
                    println!(
                        "CHECKPOINT rows={} hold_ms={} collections_ms={} indexes_ms={} publication_ms={} proofs_ms={} switch_ms={} cut_ms={}",
                        done.load(Ordering::Relaxed),
                        now.lock_hold_ms_last,
                        now.collections_ms_last,
                        now.indexes_ms_last,
                        now.publication_ms_last,
                        now.pub_proofs_ms_last,
                        now.pub_catalog_switch_ms_last,
                        now.wal_truncation_ms_last,
                    );
                }
            }
        });
        let took = started.elapsed().as_secs_f64();
        let after = store.volume_delta_telemetry();
        let (cpu_after, written_after) = used();
        let mut waits = waits.into_inner();
        waits.sort_by(f64::total_cmp);
        println!(
            "LOADED rows_per_s={:.0} seconds={took:.2} checkpoints={} held_ms={} longest_hold_ms={} median_ms={:.2} p99_ms={:.1} longest_ms={:.1} cpu_us_per_row={:.2} kb_per_row={:.2}",
            rows as f64 / took,
            after.checkpoints_total - before.checkpoints_total,
            after.lock_hold_ms_total - before.lock_hold_ms_total,
            after.lock_hold_ms_max,
            waits[waits.len() / 2],
            waits[waits.len() * 99 / 100],
            waits[waits.len() - 1],
            (cpu_after - cpu) * 1e6 / rows as f64,
            (written_after - written) as f64 / rows as f64 / 1024.0,
        );
        // Without closing the database: the restart has to read the log.
        std::process::exit(0);
    }
    let result = runtime
        .execute_query("SELECT COUNT(*) AS c, SUM(n) AS s FROM loaded")
        .unwrap()
        .result;
    let answer = |name: &str| result.records[0].get(name).unwrap().display_string();
    let sum: u64 = (0..rows).map(|n| n % 1_000).sum();
    assert_eq!(answer("c"), rows.to_string());
    assert_eq!(answer("s").parse::<f64>().unwrap() as u64, sum);
    println!("RESTART open_s={opened:.2} rows={rows}");
    runtime.checkpoint().unwrap();
    for turn in 0..3 {
        for threads in [1, 4] {
            let reads = AtomicU64::new(0);
            let (cpu, _) = used();
            let started = Instant::now();
            std::thread::scope(|scope| {
                for thread in 0..threads {
                    let (reads, runtime, key) = (&reads, &runtime, &key);
                    scope.spawn(move || {
                        let mut seed = mix(thread + 1 + turn * 10);
                        let mut mine = 0;
                        while started.elapsed() < Duration::from_secs(4) {
                            seed = mix(seed.wrapping_add(0x9e37_79b9_7f4a_7c15));
                            let n = seed % rows;
                            let sql = format!("SELECT n FROM loaded WHERE id = {}", key(n));
                            let found = runtime.execute_query(&sql).unwrap().result;
                            assert_eq!(found.records.len(), 1);
                            mine += 1;
                        }
                        reads.fetch_add(mine, Ordering::Relaxed);
                    });
                }
            });
            let reads = reads.into_inner() as f64;
            println!(
                "READ turn={turn} threads={threads} reads_per_s={:.0} cpu_us_per_read={:.2}",
                reads / started.elapsed().as_secs_f64(),
                (used().0 - cpu) * 1e6 / reads,
            );
        }
    }
}
