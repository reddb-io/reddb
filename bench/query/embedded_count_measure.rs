//! Cross-revision qualification for plain embedded COUNT(*).
//!
//! Copy this file to crates/reddb-server/tests/pure_count_measure.rs in each
//! checkout. Build with the same release profile. Set PURE_ROOT to an existing
//! scratch directory and PURE_ROWS to the fixture size (2750000 for PR #3155).
//! Run the ignored pure_count_benchmark once with PURE_SEED=1 to create the
//! shared seed. Unset PURE_SEED, set PURE_APPEND=1 and run it in alternating
//! processes to measure reads, full-table appends and rollback. Each run uses
//! a disposable copy. pure_write_benchmark measures writes to an empty table,
//! and pure_count_full_crash terminates child processes during an explicit
//! commit. Remove the seed when all revisions have finished.
//!
//! cargo test --release -p reddb-io-server --test pure_count_measure pure_count_benchmark -- --exact --ignored --nocapture
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::{path::Path, time::Instant};
#[cfg(windows)]
fn process_read_bytes() -> Option<u64> {
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, GetProcessIoCounters, IO_COUNTERS,
    };
    let mut counters = IO_COUNTERS::default();
    // The pseudo-handle refers to this process and the output points to a live struct.
    assert_ne!(
        unsafe { GetProcessIoCounters(GetCurrentProcess(), &mut counters) },
        0
    );
    Some(counters.ReadTransferCount)
}

#[cfg(not(windows))]
fn process_read_bytes() -> Option<u64> {
    None
}

#[test]
#[ignore]
fn pure_count_benchmark() {
    let root = std::path::PathBuf::from(std::env::var_os("PURE_ROOT").unwrap());
    let n = std::env::var("PURE_ROWS")
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let seed = root.join(format!("seed-{n}.rdb"));
    if !seed.exists() {
        seed_benchmark_snapshot(&seed, n, false).unwrap();
    }
    if std::env::var_os("PURE_SEED").is_some() {
        return;
    }
    let dir = tempfile::tempdir_in(&root).unwrap();
    let path = dir.path().join("events.rdb");
    std::fs::copy(&seed, &path).unwrap();
    let t = Instant::now();
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    println!("OPEN {}", t.elapsed().as_secs_f64());
    let hits = rt.result_cache_metrics().0;
    for i in 0..9 {
        let q = format!("SELECT COUNT(*) AS n{i} FROM events");
        let t = Instant::now();
        let io = process_read_bytes();
        let (r, m) = reddb_engine::storage::scan_metrics::capture(|| rt.execute_query(&q).unwrap());
        assert_eq!(
            r.result.records[0].get(&format!("n{i}")),
            Some(&Value::Integer(n as i64))
        );
        let elapsed = t.elapsed().as_secs_f64() * 1000.;
        let io = process_read_bytes()
            .zip(io)
            .map(|(after, before)| after - before);
        println!("IO {i} {io:?}");
        println!(
            "COUNT {i} {} {} {} {:?} {:?}",
            elapsed,
            m.logical_page_reads,
            m.file_page_reads,
            m.count_scan.map(|x| x.resident),
            m.count_scan.map(|x| x.decoded)
        );
    }
    assert_eq!(rt.result_cache_metrics().0, hits);
    if std::env::var_os("PURE_APPEND").is_some() {
        let mut next = n;
        for size in [1, 8] {
            for i in 0..12 {
                let sql = events_insert(next, next + size, false).unwrap();
                let started = Instant::now();
                rt.execute_query(&sql).unwrap();
                println!(
                    "APPEND {size} {i} {:.6}",
                    started.elapsed().as_secs_f64() * 1000.
                );
                next += size;
            }
        }
        let r = rt
            .execute_query("SELECT COUNT(*) AS appended FROM events")
            .unwrap();
        assert_eq!(
            r.result.records[0].get("appended"),
            Some(&Value::Integer(next as i64))
        );
        println!("APPEND_BYTES {}", std::fs::metadata(&path).unwrap().len());
        rt.execute_query("BEGIN").unwrap();
        rt.execute_query(&events_insert(next, next + 1, false).unwrap())
            .unwrap();
        rt.execute_query("ROLLBACK").unwrap();
        let started = Instant::now();
        let (r, m) = reddb_engine::storage::scan_metrics::capture(|| {
            rt.execute_query("SELECT COUNT(*) AS after_abort FROM events")
                .unwrap()
        });
        assert_eq!(
            r.result.records[0].get("after_abort"),
            Some(&Value::Integer(next as i64))
        );
        println!(
            "AFTER_ABORT {} {:?} {} {}",
            started.elapsed().as_secs_f64() * 1000.,
            m.count_scan.map(|x| x.resident),
            m.logical_page_reads,
            m.file_page_reads
        );
    }
    drop(rt);
}
#[test]
#[ignore]
fn pure_write_benchmark() {
    let root = std::path::PathBuf::from(std::env::var_os("PURE_ROOT").unwrap());
    let dir = tempfile::tempdir_in(root).unwrap();
    let path = dir.path().join("write.rdb");
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    rt.execute_query("CREATE TABLE w (a INT)").unwrap();
    let mut id = 0;
    for size in [1, 256] {
        for i in 0..24 {
            let mut vals = Vec::new();
            for _ in 0..size {
                id += 1;
                vals.push(format!("({id})"));
            }
            let q = format!("INSERT INTO w(a) VALUES {}", vals.join(","));
            let t = Instant::now();
            rt.execute_query(&q).unwrap();
            println!("WRITE {size} {i} {:.6}", t.elapsed().as_secs_f64() * 1000.);
        }
    }
    let r = rt.execute_query("SELECT COUNT(*) AS n FROM w").unwrap();
    assert_eq!(r.result.records[0].get("n"), Some(&Value::Integer(id)));
    println!("WRITE_BYTES {}", std::fs::metadata(&path).unwrap().len());
}
fn seed_benchmark_snapshot(
    path: &Path,
    n: usize,
    uniform: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let bytes = benchmark_snapshot_bytes(path, n, uniform)?;
    reddb_server::storage::EmbeddedRdbArtifact::create_with_snapshot(path, &bytes)?;
    eprintln!("wrote {n} rows to {}", path.display());
    Ok(())
}

fn benchmark_snapshot_bytes(
    path: &Path,
    n: usize,
    uniform: bool,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let rt = RedDBRuntime::memory_only()?;
    rt.execute_query("CREATE TABLE events (id INTEGER,uid UUID,addr IPADDR,mac MACADDR,color COLOR,email EMAIL,bucket INTEGER,note TEXT)")?;
    for start in (0..n).step_by(384) {
        let sql = events_insert(start, n.min(start + 384), uniform)?;
        rt.execute_query(&sql)?;
    }
    let raw = path.with_extension("snapshot");
    rt.db().store().save_to_file(&raw)?;
    drop(rt);
    let bytes = std::fs::read(&raw)?;
    std::fs::remove_file(raw)?;
    Ok(bytes)
}

fn events_insert(start: usize, end: usize, uniform: bool) -> Result<String, std::fmt::Error> {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;
    let mut sql =
        String::from("INSERT INTO events (id,uid,addr,mac,color,email,bucket,note) VALUES ");
    for i in start..end {
        let b = Sha256::digest(i.to_string().as_bytes());
        let hex = b
            .iter()
            .take(16)
            .map(|n| format!("{n:02x}"))
            .collect::<String>();
        let uid = format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..32]
        );
        let ip = if i % 2 == 0 {
            format!("10.{}.{}.{}", b[0], b[1], b[2])
        } else if i < 65536 {
            format!("2001:db8:{i:x}::{:x}", i % 255 + 1)
        } else {
            format!("2001:db8:{:x}:{:x}::{:x}", i >> 16, i & 65535, i % 255 + 1)
        };
        let bucket = if uniform {
            i % 257
        } else if i % 10 == 0 {
            1 + (i / 10) % 26
        } else {
            0
        };
        if i != start {
            sql.push(',')
        }
        write!(sql,"({i},'{uid}','{ip}','{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}','#{:02x}{:02x}{:02x}','user{i}@example.org',{bucket},'event {}')",b[0],b[1],b[2],b[3],b[4],b[5],b[5],b[6],b[7],i%113)?;
    }
    Ok(sql)
}

#[test]
#[ignore]
fn pure_count_full_crash() {
    const CHILD: &str = "PURE_CRASH_CHILD_PATH";
    let n = std::env::var("PURE_ROWS")
        .unwrap()
        .parse::<usize>()
        .unwrap();
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path)).unwrap();
        let point = std::env::var("PURE_CRASH_POINT").unwrap();
        rt.execute_query("BEGIN").unwrap();
        rt.execute_query(&events_insert(n, n + 2, false).unwrap())
            .unwrap();
        std::env::set_var("REDDB_EMBEDDED_RDB_CRASH_AT", point);
        rt.execute_query("COMMIT").unwrap();
        panic!("missed the WAL publication fault");
    }
    let root = std::path::PathBuf::from(std::env::var_os("PURE_ROOT").unwrap());
    let seed = root.join(format!("seed-{n}.rdb"));
    for (point, added) in [
        ("wal_after_frame_sync", 0),
        ("wal_after_superblock_write", 2),
    ] {
        let dir = tempfile::tempdir_in(&root).unwrap();
        let path = dir.path().join("events.rdb");
        std::fs::copy(&seed, &path).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "pure_count_full_crash",
                "--nocapture",
            ])
            .env(CHILD, &path)
            .env("PURE_CRASH_POINT", point)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(173), "{point}");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        let (count, metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            rt.execute_query("SELECT COUNT(*) AS recovered FROM events")
                .unwrap()
        });
        assert_eq!(
            count.result.records[0].get("recovered"),
            Some(&Value::Integer((n + added) as i64)),
            "{point}"
        );
        let scan = rt
            .execute_query(&format!(
                "SELECT COUNT(*) AS base FROM events WHERE id < {n}"
            ))
            .unwrap();
        assert_eq!(
            scan.result.records[0].get("base"),
            Some(&Value::Integer(n as i64))
        );
        let delta = rt
            .execute_query(&format!(
                "SELECT id FROM events WHERE id >= {n} ORDER BY id"
            ))
            .unwrap();
        assert_eq!(delta.result.records.len(), added);
        for (i, r) in delta.result.records.iter().enumerate() {
            assert_eq!(r.get("id"), Some(&Value::Integer((n + i) as i64)));
        }
        println!("CRASH {point} exit=173 total={} confirmed_base={n} inserted={added} visits={:?} logical={} file={}", n+added, metrics.count_scan.map(|s|s.resident), metrics.logical_page_reads,metrics.file_page_reads);
    }
}

/// Measure one writer on a fresh copy of the 2.75M-row seed; the first four
/// commits warm the caches. INSERT lines report latency (ns) and process read
/// bytes, including OS-cached reads. SQL construction is outside the timer.
#[cfg(windows)]
#[test]
#[ignore]
fn win_insert_cost() {
    let root = std::path::PathBuf::from(std::env::var_os("PURE_ROOT").unwrap());
    let n = 2_750_000;
    let dir = tempfile::tempdir_in(&root).unwrap();
    let path = dir.path().join("events.rdb");
    std::fs::copy(root.join(format!("seed-{n}.rdb")), &path).unwrap();
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = true")
        .unwrap();
    let count = |rt: &RedDBRuntime, q: &str, expected| {
        assert_eq!(
            rt.execute_query(q).unwrap().result.records[0].get("n"),
            Some(&Value::Integer(expected))
        );
    };
    count(&rt, "SELECT COUNT(*) AS n FROM events", n as i64);
    let hits = rt.result_cache_metrics().0;
    for i in 0..28 {
        let sql = events_insert(n + i, n + i + 1, false).unwrap();
        let before = process_read_bytes().unwrap();
        let t = Instant::now();
        rt.execute_query(&sql).unwrap();
        let ns = t.elapsed().as_nanos();
        println!("INSERT {i} {ns} {}", process_read_bytes().unwrap() - before);
    }
    assert_eq!(rt.result_cache_metrics().0, hits);
    drop(rt);
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    count(&rt, "SELECT COUNT(*) AS n FROM events", n as i64 + 28);
    count(
        &rt,
        "SELECT COUNT(*) AS n FROM events WHERE id >= 2750000",
        28,
    );
}

/// Compare durable SQL inserts on a disposable seed copy at GROUP_INSERT_PATH.
/// Run again with GROUP_INSERT_VERIFY=1 to verify recovery in a fresh process.
#[cfg(windows)]
#[test]
#[ignore]
fn win_grouped_insert_cost() {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use reddb_server::storage::EmbeddedRdbArtifact;
    use std::sync::Barrier;

    const BASE: usize = 2_750_000;
    const ROWS: usize = 256;
    let path = std::path::PathBuf::from(std::env::var_os("GROUP_INSERT_PATH").expect("seed copy"));
    if std::env::var_os("GROUP_INSERT_SEED").is_some() {
        assert!(!path.exists(), "seed path must be fresh");
        let bytes = benchmark_snapshot_bytes(&path, BASE, false).expect("snapshot");
        EmbeddedRdbArtifact::create(&path).expect("new artifact");
        // Reserve space for all four workloads so none pays for a checkpoint.
        EmbeddedRdbArtifact::write_snapshot_with_wal_capacity(&path, &bytes, 512 * 1024)
            .expect("seed with WAL headroom");
        return;
    }
    let verify = std::env::var_os("GROUP_INSERT_VERIFY").is_some();
    let mut options = RedDBOptions::persistent(&path);
    options.read_only = verify;
    let rt = RedDBRuntime::with_options(options).expect("open seed");
    let writers = [1usize, 2, 4, 8];
    let added = 4 + writers.len() * ROWS;
    let count = |sql: &str, expected: usize| {
        let rows = rt.execute_query(sql).expect("count").result.records;
        assert_eq!(rows[0].get("n"), Some(&Value::Integer(expected as i64)));
    };
    if verify {
        count("SELECT COUNT(*) AS n FROM events", BASE + added);
        let records = rt
            .execute_query("SELECT id FROM events WHERE id >= 2750000 ORDER BY id")
            .expect("recovered ids")
            .result
            .records;
        assert_eq!(records.len(), added);
        for (offset, row) in records.iter().enumerate() {
            assert_eq!(row.get("id"), Some(&Value::Integer((BASE + offset) as i64)));
        }
        println!("VERIFIED {added}");
        return;
    }
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = true")
        .expect("cache setting");
    count("SELECT COUNT(*) AS n FROM events", BASE);
    let mut next = BASE;
    for _ in 0..4 {
        rt.execute_query(&events_insert(next, next + 1, false).expect("warmup SQL"))
            .expect("warmup");
        next += 1;
    }
    for connections in writers {
        let statements: Vec<_> = (next..next + ROWS)
            .map(|id| events_insert(id, id + 1, false).expect("INSERT SQL"))
            .collect();
        let before =
            EmbeddedRdbArtifact::open_strict_manifest(&path).expect("initial published root");
        let ready = Barrier::new(connections + 1);
        let start = Barrier::new(connections + 1);
        let (wall, samples) = std::thread::scope(|scope| {
            let workers: Vec<_> = statements
                .chunks_exact(ROWS / connections)
                .enumerate()
                .map(|(i, sql)| {
                    let (rt, ready, start) = (&rt, &ready, &start);
                    scope.spawn(move || {
                        set_current_connection_id(41000 + i as u64);
                        let mut samples = Vec::with_capacity(sql.len());
                        ready.wait();
                        start.wait();
                        for stmt in sql {
                            let t = Instant::now();
                            rt.execute_query(stmt).expect("durable INSERT");
                            samples.push(t.elapsed().as_nanos());
                        }
                        clear_current_connection_id();
                        samples
                    })
                })
                .collect();
            ready.wait();
            let t = Instant::now();
            start.wait();
            let samples: Vec<_> = workers
                .into_iter()
                .flat_map(|w| w.join().expect("writer"))
                .collect();
            (t.elapsed(), samples)
        });
        let after = EmbeddedRdbArtifact::open_strict_manifest(&path).expect("final published root");
        assert!(after.manifest.wal_live_bytes > before.manifest.wal_live_bytes);
        assert_eq!(
            after.manifest.snapshot_checksum,
            before.manifest.snapshot_checksum
        );
        let groups = after.selected_superblock.generation - before.selected_superblock.generation;
        assert!((1..=ROWS as u64).contains(&groups));
        println!(
            "GROUP {connections} {ROWS} {} {groups} {samples:?}",
            wall.as_nanos()
        );
        next += ROWS;
    }
    // A separate process validates the durable WAL, without a shutdown checkpoint.
    std::mem::forget(rt);
}
