//! Throwaway measurement: what one checkpoint of a table with steady small
//! writes costs. One table, or the same rows in 64 tables, which stay below
//! the volume trigger and so take no checkpoint.
use super::*;
use reddb_engine::storage::profile_counts as counts;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const WRITERS: u64 = 4;

extern "C" {
    /// glibc: give freed memory back to the system.
    fn malloc_trim(pad: usize) -> i32;
}

/// What the server says holds memory, and what the allocator only keeps.
fn print_memory(runtime: &RedDBRuntime, when: &str) {
    use crate::storage::memory_pools::MEMORY_POOLS;
    runtime.refresh_memory_accounting();
    let accounting = runtime.memory_accounting();
    let pools: Vec<_> = MEMORY_POOLS
        .iter()
        .map(|pool| format!("{pool:?}={}", accounting.used_bytes(*pool) >> 20))
        .collect();
    let before = resident_kb() / 1024;
    unsafe { malloc_trim(0) };
    println!(
        "MEMORY {when} rss_mb={before} after_trim_mb={} {}",
        resident_kb() / 1024,
        pools.join(" ")
    );
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn row(id: u64) -> String {
    let text: String = (0..13)
        .map(|k| format!("{:016x}", mix(id * 1_000 + k)))
        .collect();
    format!(
        "({id}, {}, {}, '{}', {}, '{:012x}', {})",
        id % 100,
        id % 1_000,
        &text[..200],
        mix(id) % 1_000_000_000,
        mix(id + 7) >> 16,
        1_700_000_000 + id
    )
}

fn resident_kb() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status
        .lines()
        .find(|line| line.starts_with("VmRSS:"))
        .unwrap();
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// CPU seconds by thread name, and the bytes this process gave to `write`.
fn used() -> (std::collections::BTreeMap<String, f64>, u64) {
    let mut threads = std::collections::BTreeMap::new();
    for task in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
        let Ok(stat) = std::fs::read_to_string(task.path().join("stat")) else {
            continue;
        };
        let (name, rest) = stat.split_once('(').unwrap().1.rsplit_once(')').unwrap();
        let fields: Vec<&str> = rest.split_whitespace().collect();
        let ticks = fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap();
        *threads.entry(name.to_owned()).or_default() += ticks / 100.0;
    }
    let io = std::fs::read_to_string("/proc/self/io").unwrap();
    let written = io
        .lines()
        .find_map(|line| line.strip_prefix("wchar: "))
        .unwrap();
    (threads, written.parse().unwrap())
}

#[test]
#[ignore]
fn checkpoint_profile() {
    let tables: u64 = std::env::var("PROFILE_TABLES").unwrap().parse().unwrap();
    let seconds: u64 = std::env::var("PROFILE_SECONDS").unwrap().parse().unwrap();
    // `mixed`: 3 updates of `amount` to 2 inserts. `plain`: only updates of
    // `amount`, which has no index. `indexed`: only updates of `a`.
    let load = std::env::var("PROFILE_LOAD").unwrap();
    let load = load.as_str();
    let rows: u64 = std::env::var("PROFILE_ROWS").unwrap().parse().unwrap();
    let four_indexes = std::env::var("PROFILE_INDEXES").unwrap() == "4";
    println!(
        "CASE load={load} rows={rows} four_indexes={four_indexes} list={}",
        reddb_engine::storage::segment::CHECKPOINT_MUTATIONS_MAX
    );
    let directory = std::path::PathBuf::from(std::env::var("PROFILE_DIR").unwrap());
    // `run`: load, then write until `PROFILE_CHECKPOINTS` checkpoints.
    // `kill`: load, write `PROFILE_UPDATES` updates, stop without a checkpoint.
    // `restart`: open that folder again.
    let phase = std::env::var("PROFILE_PHASE").unwrap();
    let number = |name: &str| std::env::var(name).map_or(u64::MAX, |v| v.parse().unwrap());
    let (saves, enough) = (number("PROFILE_CHECKPOINTS"), number("PROFILE_UPDATES"));
    let kill_log = number("PROFILE_KILL_LOG");
    let opening = Instant::now();
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.join("profile.rdb"))
            .with_memory_budget(8_192 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0),
    )
    .unwrap();
    let table = |id: u64| format!("t{}", id % tables);
    let run = |sql: &str| runtime.execute_query(sql).expect("statement");
    if phase == "restart" {
        let opened = opening.elapsed().as_secs_f64();
        let log = runtime.db().store().wal_bytes();
        let result = run("SELECT COUNT(*) AS c, SUM(amount) AS s FROM t0").result;
        println!(
            "RESTART open_s={opened:.2} log_bytes={log} rss_mb={} segment_mb={} first_answer_s={:.2} count={} sum={}",
            resident_kb() / 1024,
            runtime.db().store().segment_memory_bytes() >> 20,
            opening.elapsed().as_secs_f64(),
            result.records[0].get("c").unwrap().display_string(),
            result.records[0].get("s").unwrap().display_string(),
        );
        return;
    }
    for t in 0..tables {
        run(&format!(
            "CREATE TABLE t{t} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL, a INTEGER NOT NULL, c TEXT NOT NULL, d INTEGER NOT NULL)"
        ));
        let ids: Vec<u64> = (0..rows).filter(|id| id % tables == t).collect();
        for ids in ids.chunks(500) {
            let rows: Vec<_> = ids.iter().map(|id| row(*id)).collect();
            run(&format!(
                "INSERT INTO t{t} (id, grp, amount, note, a, c, d) VALUES {}",
                rows.join(",")
            ));
        }
        if four_indexes {
            for column in ["grp", "a", "c", "d"] {
                run(&format!(
                    "CREATE INDEX t{t}_{column} ON t{t} ({column}) USING BTREE"
                ));
            }
        }
    }
    runtime.checkpoint().unwrap();
    // The first checkpoint of a new table suppresses the next ones for a while.
    std::thread::sleep(Duration::from_secs(31));

    print_memory(&runtime, "loaded");
    let store = runtime.db().store();
    let before = store.volume_delta_telemetry();
    let (stop, changes) = (AtomicBool::new(false), AtomicU64::new(0));
    let (updates, inserts) = (AtomicU64::new(0), AtomicU64::new(0));
    let started = Instant::now();
    let _ = counts::take();
    counts::reset_trees();
    let (cpu_before, written_before) = used();
    let mut use_after = None;
    println!("MIXED_START tables={tables}");
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let (runtime, stop, changes) = (&runtime, &stop, &changes);
            let (updates, inserts, table) = (&updates, &inserts, &table);
            let work = move || {
                let mut seed = mix(writer + 1);
                let mut next = rows + writer;
                while !stop.load(Ordering::Relaxed) {
                    for step in 0..5 {
                        if step < 3 || load != "mixed" {
                            seed = mix(seed.wrapping_add(0x9e37_79b9_7f4a_7c15));
                            let id = seed % (rows / WRITERS) * WRITERS + writer;
                            let set = match load {
                                "indexed" => format!("a = {}", seed % 1_000_000_007),
                                _ => "amount = amount + 1".to_owned(),
                            };
                            let sql = format!("UPDATE {} SET {set} WHERE id = {id}", table(id));
                            assert_eq!(runtime.execute_query(&sql).unwrap().affected_rows, 1);
                            updates.fetch_add(1, Ordering::Relaxed);
                            changes.fetch_add(2, Ordering::Relaxed);
                        } else {
                            let sql = format!(
                                "INSERT INTO {} (id, grp, amount, note, a, c, d) VALUES {}",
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
            };
            std::thread::Builder::new()
                .name("writer".into())
                .spawn_scoped(scope, work)
                .unwrap();
        }
        let mut seen = before.checkpoints_total;
        let mut held = before.lock_hold_ms_total;
        let (mut rss, mut segment, mut log) = (0u64, 0u64, 0u64);
        let (mut pages, mut rss_most, mut log_most, mut longest) = (0u64, 0u64, 0u64, 0u64);
        let mut sampled = Instant::now();
        println!(
            "BEFORE rss_mb={} segment_mb={}",
            resident_kb() / 1024,
            store.segment_memory_bytes() >> 20
        );
        while started.elapsed() < Duration::from_secs(seconds)
            && seen - before.checkpoints_total < saves
            && updates.load(Ordering::Relaxed) < enough
            && (kill_log == u64::MAX
                || seen == before.checkpoints_total
                || (store.wal_bytes() as u64) < kill_log)
        {
            std::thread::sleep(Duration::from_millis(1));
            if sampled.elapsed() > Duration::from_millis(50) {
                sampled = Instant::now();
                rss = rss.max(resident_kb());
                segment = segment.max(store.segment_memory_bytes() as u64);
                log = log.max(store.wal_bytes() as u64);
                pages = pages.max(store.page_cache_bytes_in_use());
                rss_most = rss_most.max(rss);
                log_most = log_most.max(log);
            }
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
                counts::end_checkpoint();
                println!(
                    "SAVED updates={} written={} peak_rss_mb={} peak_segment_mb={} peak_log_mb={}",
                    updates.load(Ordering::Relaxed),
                    used().1 - written_before,
                    rss / 1024,
                    segment >> 20,
                    log >> 20,
                );
                (rss, segment, log) = (0, 0, 0);
                longest = longest.max(now.lock_hold_ms_total - held);
                seen = now.checkpoints_total;
                held = now.lock_hold_ms_total;
            }
        }
        use_after = Some((
            used(),
            updates.load(Ordering::Relaxed),
            inserts.load(Ordering::Relaxed),
        ));
        stop.store(true, Ordering::Relaxed);
        println!(
            "MOST rss_mb={} page_cache_mb={} longest_ms={longest} log_bytes={log_most}",
            rss_most / 1024,
            pages >> 20,
        );
    });
    if phase == "kill" {
        println!(
            "KILLED updates={} log_bytes={} rss_mb={} segment_mb={}",
            updates.load(Ordering::Relaxed),
            store.wal_bytes(),
            resident_kb() / 1024,
            store.segment_memory_bytes() >> 20,
        );
        // Without closing the database: the restart has to read the log.
        std::process::exit(0);
    }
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
    counts::end_checkpoint();
    println!("{}", counts::report(updates).trim_end());
    let ((cpu, written), measured_updates, measured_inserts) = use_after.unwrap();
    let statements = (measured_updates + measured_inserts) as f64;
    println!(
        "WRITTEN bytes_per_statement={:.0} log_bytes_now={}",
        (written - written_before) as f64 / statements,
        store.wal_bytes(),
    );
    let mut all = 0.0;
    for (name, seconds) in &cpu {
        let spent = seconds - cpu_before.get(name).copied().unwrap_or(0.0);
        all += spent;
        if spent >= 0.05 {
            println!(
                "CPU thread={name:?} us_per_statement={:.1}",
                spent * 1e6 / statements
            );
        }
    }
    println!(
        "CPU thread=\"all\" us_per_statement={:.1}",
        all * 1e6 / statements
    );
    let (mut found, mut sum) = (0u64, 0u64);
    for t in 0..tables {
        let result = run(&format!("SELECT COUNT(*) AS c, SUM(amount) AS s FROM t{t}")).result;
        let number = |name: &str| {
            let text = result.records[0].get(name).unwrap().display_string();
            text.parse::<f64>().unwrap() as u64
        };
        found += number("c");
        sum += number("s");
    }
    assert_eq!(found, rows + inserts);
    // Each writer's new IDs are its own start and every fourth one after it.
    let loaded: u64 = (0..rows).map(|id| id % 1_000).sum();
    let added = if load == "indexed" { 0 } else { updates };
    assert!(sum >= loaded + added, "{sum} < {loaded} + {added}");
    println!("VERIFIED rows={found}");
    print_memory(&runtime, "end");
}
