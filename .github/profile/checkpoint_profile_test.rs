//! Throwaway measurement: what one checkpoint of a table with steady small
//! writes costs. One table, or the same rows in 64 tables, which stay below
//! the volume trigger and so take no checkpoint.
use super::*;
use reddb_engine::storage::profile_counts as counts;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const ROWS: u64 = 200_000;
const WRITERS: u64 = 4;

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn row(id: u64) -> String {
    let text: String = (0..13)
        .map(|k| format!("{:016x}", mix(id * 1_000 + k)))
        .collect();
    format!("({id}, {}, {}, '{}')", id % 100, id % 1_000, &text[..200])
}

#[test]
#[ignore]
fn checkpoint_profile() {
    let tables: u64 = std::env::var("PROFILE_TABLES").unwrap().parse().unwrap();
    let seconds: u64 = std::env::var("PROFILE_SECONDS").unwrap().parse().unwrap();
    let directory = tempfile::tempdir_in("/dev/shm").unwrap();
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("profile.rdb"))
            .with_memory_budget(2_048 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0),
    )
    .unwrap();
    let table = |id: u64| format!("t{}", id % tables);
    let run = |sql: &str| runtime.execute_query(sql).expect("statement");
    for t in 0..tables {
        run(&format!(
            "CREATE TABLE t{t} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)"
        ));
        let ids: Vec<u64> = (0..ROWS).filter(|id| id % tables == t).collect();
        for ids in ids.chunks(500) {
            let rows: Vec<_> = ids.iter().map(|id| row(*id)).collect();
            run(&format!(
                "INSERT INTO t{t} (id, grp, amount, note) VALUES {}",
                rows.join(",")
            ));
        }
    }
    runtime.checkpoint().unwrap();
    // The first checkpoint of a new table suppresses the next ones for a while.
    std::thread::sleep(Duration::from_secs(31));

    let store = runtime.db().store();
    let before = store.volume_delta_telemetry();
    let (stop, changes) = (AtomicBool::new(false), AtomicU64::new(0));
    let (updates, inserts) = (AtomicU64::new(0), AtomicU64::new(0));
    let started = Instant::now();
    let _ = counts::take();
    println!("MIXED_START tables={tables}");
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let (runtime, stop, changes) = (&runtime, &stop, &changes);
            let (updates, inserts, table) = (&updates, &inserts, &table);
            scope.spawn(move || {
                let mut seed = mix(writer + 1);
                let mut next = ROWS + writer;
                while !stop.load(Ordering::Relaxed) {
                    for step in 0..5 {
                        if step < 3 {
                            seed = mix(seed.wrapping_add(0x9e37_79b9_7f4a_7c15));
                            let id = seed % (ROWS / WRITERS) * WRITERS + writer;
                            let sql = format!(
                                "UPDATE {} SET amount = amount + 1 WHERE id = {id}",
                                table(id)
                            );
                            assert_eq!(runtime.execute_query(&sql).unwrap().affected_rows, 1);
                            updates.fetch_add(1, Ordering::Relaxed);
                            changes.fetch_add(2, Ordering::Relaxed);
                        } else {
                            let sql = format!(
                                "INSERT INTO {} (id, grp, amount, note) VALUES {}",
                                table(next),
                                row(next)
                            );
                            runtime.execute_query(&sql).unwrap();
                            next += WRITERS;
                            inserts.fetch_add(1, Ordering::Relaxed);
                            changes.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            });
        }
        let mut seen = before.checkpoints_total;
        let mut held = before.lock_hold_ms_total;
        while started.elapsed() < Duration::from_secs(seconds) {
            std::thread::sleep(Duration::from_millis(1));
            let now = store.volume_delta_telemetry();
            if now.checkpoints_total != seen {
                println!(
                    "CHECKPOINT at_ms={} n={} held_ms={} validate_ms={} data_ms={} postings_ms={} publication_ms={} cut_ms={} tail_rows={} changes={} {}",
                    started.elapsed().as_millis(),
                    now.checkpoints_total - seen,
                    now.lock_hold_ms_total - held,
                    now.sparse_validate_ms_last,
                    now.sparse_data_ms_last,
                    now.sparse_postings_ms_last,
                    now.publication_ms_last,
                    now.wal_truncation_ms_last,
                    now.off_lock_tail_rows - before.off_lock_tail_rows,
                    changes.load(Ordering::Relaxed),
                    counts::take(),
                );
                seen = now.checkpoints_total;
                held = now.lock_hold_ms_total;
            }
        }
        stop.store(true, Ordering::Relaxed);
    });
    let took = started.elapsed().as_secs_f64();
    let after = store.volume_delta_telemetry();
    let (updates, inserts) = (updates.into_inner(), inserts.into_inner());
    println!(
        "RESULT tables={tables} seconds={took:.2} updates_per_s={:.0} statements_per_s={:.0} changes_per_s={:.0} checkpoints={} held_ms={} headroom_waits={}",
        updates as f64 / took,
        (updates + inserts) as f64 / took,
        changes.into_inner() as f64 / took,
        after.checkpoints_total - before.checkpoints_total,
        after.lock_hold_ms_total - before.lock_hold_ms_total,
        after.handoff_headroom_waits - before.handoff_headroom_waits,
    );
    let (mut rows, mut sum) = (0u64, 0u64);
    for t in 0..tables {
        let result = run(&format!("SELECT COUNT(*) AS c, SUM(amount) AS s FROM t{t}")).result;
        let number = |name: &str| {
            let text = result.records[0].get(name).unwrap().display_string();
            text.parse::<f64>().unwrap() as u64
        };
        rows += number("c");
        sum += number("s");
    }
    assert_eq!(rows, ROWS + inserts);
    // Each writer's new IDs are its own start and every fourth one after it.
    let loaded: u64 = (0..ROWS).map(|id| id % 1_000).sum();
    assert!(sum >= loaded + updates, "{sum} < {loaded} + {updates}");
    println!("VERIFIED rows={rows}");
}
