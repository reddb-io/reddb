use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn seed(rows: u64) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("open");
    insert_and_seal(&rt, rows);
    rt
}

fn insert_and_seal(rt: &RedDBRuntime, rows: u64) {
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    rt.execute_query("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'")
        .expect("create");
    for start in (0..rows).step_by(500) {
        let values = (start..rows.min(start + 500))
            .map(|i| format!("({}, {})", timestamp(i), (i * 17) % 1009))
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!("INSERT INTO cpu (ts, value) VALUES {values}"))
            .expect("insert");
    }
    assert_eq!(rt.seal_hypertable_chunks("cpu").expect("seal"), 1);
}

fn timestamp(i: u64) -> u64 {
    if i < 25_000 {
        i
    } else {
        i + 75_000
    }
}

#[test]
#[ignore = "release SQL latency comparison"]
fn sql_range_latency() {
    let rt = seed(50_000);
    measure_ranges(&rt, false);
}

#[test]
#[ignore = "release SQL latency across a persistent restart"]
fn persistent_sql_range_latency() {
    // The default persistent store can move rows to disk during ingestion.
    // Use a second profile to isolate a complete seal from that effect.
    let single_file = std::env::var_os("REDDB_BENCH_SINGLE_FILE").is_some();
    const CHILD_DB: &str = "REDDB_BENCH_CHILD_DB";
    let Some(path) = std::env::var_os(CHILD_DB) else {
        let dir = tempfile::tempdir().expect("benchmark directory");
        let path = dir.path().join("cpu.rdb");
        // The writer must exit before the reader starts. No runtime or cache is shared.
        for phase in ["checkpoint", "restart"] {
            assert_eq!(path.exists(), phase == "restart");
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "persistent_sql_range_latency",
                    "--nocapture",
                ])
                .env(CHILD_DB, &path)
                .env("REDDB_BENCH_PHASE", phase)
                .status()
                .expect("run benchmark child");
            assert!(status.success(), "{phase} failed");
        }
        return;
    };
    let path = std::path::PathBuf::from(path);
    let phase = std::env::var("REDDB_BENCH_PHASE").unwrap();
    let start = std::time::Instant::now();
    let options = if single_file {
        RedDBOptions::embedded_single_file(&path).expect("single file")
    } else {
        RedDBOptions::persistent(&path)
    };
    let rt = RedDBRuntime::with_options(options).expect("open");
    let open_ns = start.elapsed().as_nanos();
    if phase == "checkpoint" {
        insert_and_seal(&rt, 50_000);
        rt.checkpoint().expect("persist benchmark");
    } else {
        assert_eq!(phase, "restart");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache");
    }
    let bytes = path.metadata().unwrap().len();
    assert!(bytes > 0);
    let chunks = rt.db().hypertables().show_chunks("cpu");
    // Page zero identifies a block stored inline with the embedded snapshot.
    let page = chunks
        .first()
        .and_then(|c| c.columnar_page)
        .map_or(0, |loc| loc.page_id);
    assert_eq!(chunks.len(), 1);
    assert_eq!(page == 0, single_file);
    println!(
        "phase,{phase},{},{bytes},{page},{open_ns}",
        std::process::id()
    );
    measure_ranges(&rt, true);
    let total = rt
        .execute_query("SELECT COUNT(*) AS n FROM cpu")
        .expect("total");
    assert_eq!(
        total.result.records[0].get("n"),
        Some(&Value::Integer(50_000))
    );
    // A page location alone does not establish coverage of the SQL source.
    let scan = rt
        .columnar_chunk_range_scan("cpu", 0, 0, u64::MAX)
        .expect("read persisted RDCC");
    let points = &scan.points;
    let wide = points
        .iter()
        .filter(|p| (5_000..=119_999).contains(&p.timestamp_ns))
        .count();
    println!("coverage,{phase},{single_file},{},{wide}", points.len());
    assert_eq!((points.len(), wide), (50_000, 40_000));
}

fn measure_ranges(rt: &RedDBRuntime, diagnostics: bool) {
    let hits = rt.result_cache_metrics().0;
    for (window, lo, hi) in [
        ("empty", 25_000, 99_999),
        ("narrow", 12_345, 12_444),
        ("wide", 5_000, 119_999),
    ] {
        let selected = (0..50_000).filter(|&i| (lo..=hi).contains(&timestamp(i)));
        let count = selected.clone().count() as i64;
        let sum = if count == 0 {
            Value::Null
        } else {
            Value::Integer(selected.map(|i| ((i * 17) % 1009) as i64).sum())
        };
        for (name, projection, expected) in [
            ("count", "COUNT(*) AS n", vec![("n", Value::Integer(count))]),
            ("sum", "SUM(value) AS total", vec![("total", sum.clone())]),
            (
                "both",
                "COUNT(*) AS n, SUM(value) AS total",
                vec![("n", Value::Integer(count)), ("total", sum.clone())],
            ),
        ] {
            let sql = format!("SELECT {projection} FROM cpu WHERE ts BETWEEN {lo} AND {hi}");
            let mut times = Vec::new();
            for iteration in 0..36 {
                let start = std::time::Instant::now();
                let result = rt
                    .execute_query(std::hint::black_box(&sql))
                    .expect("execute SQL")
                    .result;
                let elapsed = start.elapsed().as_nanos();
                assert_eq!(result.records.len(), 1, "{sql}: {result:?}");
                for (key, value) in &expected {
                    assert_eq!(result.records[0].get(key), Some(value), "{sql}: {result:?}");
                }
                if diagnostics && iteration == 0 {
                    println!("first_ns,{window},{name},{elapsed}");
                }
                if iteration >= 5 {
                    times.push(elapsed);
                }
            }
            times.sort_unstable();
            println!("sql_ns,{window},{name},{},{}", times[15], times[29]);
            if !diagnostics {
                continue;
            }
            let (_, metrics) = reddb_engine::storage::scan_metrics::capture(|| {
                rt.execute_query(&sql).expect("scan metrics")
            });
            let scan = metrics.count_scan;
            println!(
                "scan,{window},{name},{:?},{:?},{},{}",
                scan.map(|m| m.resident),
                scan.map(|m| m.decoded),
                metrics.logical_page_reads,
                metrics.file_page_reads,
            );
        }
    }
    assert_eq!(hits, rt.result_cache_metrics().0);
}

#[test]
fn paged_seal_includes_the_base_and_overlay_and_survives_reopening() {
    persistent_aggregates(false);
}

#[test]
fn single_file_restores_the_sealed_block_and_rejects_stale_coverage() {
    persistent_aggregates(true);
}

#[test]
fn verified_paged_reopen_skips_primary_row_validation() {
    use reddb_engine::storage::scan_metrics::capture;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("verified.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    {
        let rt = open();
        insert_and_seal(&rt, 4096);
        let (_, first) = capture(|| rt.checkpoint().unwrap());
        assert_eq!(first.projection_rows_checked, 4096);
        let metadata = rt.db().physical_metadata().unwrap();
        assert!(metadata.hypertables[0].projection_seal.is_some());
    }
    let (rt, boot) = capture(open);
    assert_eq!(boot.projection_rows_checked, 0);
    check_count(&rt, "ts BETWEEN 2 AND 6", 5, true);
    check_pair(&rt, "ts BETWEEN 2 AND 6", 5, Value::Integer(340));
}

#[test]
fn paged_seal_rejects_another_tables_block_with_identical_timestamps() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("swapped.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    {
        let rt = open();
        insert_and_seal(&rt, 8);
        rt.execute_query("CREATE HYPERTABLE other TIME_COLUMN ts CHUNK_INTERVAL '1h'")
            .unwrap();
        rt.execute_query(
            "INSERT INTO other (ts, value) VALUES (0,1),(1,1),(2,1),(3,1),(4,1),(5,1),(6,1),(7,1)",
        )
        .unwrap();
        assert_eq!(rt.seal_hypertable_chunks("other").unwrap(), 1);
        rt.checkpoint().unwrap();
        let db = rt.db();
        let registry = db.hypertables();
        let cpu = registry.show_chunks("cpu").pop().unwrap();
        let other = registry.show_chunks("other").pop().unwrap();
        let bytes = registry.columnar_block(&other.id).unwrap();
        assert!(registry.seal_chunk_columnar(&cpu.id, other.columnar_page.unwrap(), bytes));
        let (_, swapped) =
            reddb_engine::storage::scan_metrics::capture(|| rt.checkpoint().unwrap());
        assert_eq!(swapped.projection_rows_checked, 8);
    }
    let rt = open();
    check_count(&rt, "ts BETWEEN 2 AND 6", 5, false);
    check_pair(&rt, "ts BETWEEN 2 AND 6", 5, Value::Integer(340));
}

#[test]
fn equal_row_count_does_not_certify_an_unrelated_snapshot_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("different.rdb");
    let open =
        || RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&path).unwrap()).unwrap();
    {
        let rt = open();
        insert_and_seal(&rt, 8);
        let db = rt.db();
        let registry = db.hypertables();
        let chunk = registry.show_chunks("cpu").pop().unwrap();
        let mut wrong =
            reddb_server::storage::timeseries::TimeSeriesChunk::new("cpu", Default::default());
        for i in 0..8 {
            assert!(wrong.append(i, 123.0));
        }
        let bytes = wrong.seal_columnar(0, 0).unwrap();
        let mut location = chunk.columnar_page.unwrap();
        location.length = u32::try_from(bytes.len()).unwrap();
        assert!(registry.seal_chunk_columnar(&chunk.id, location, bytes));
        rt.checkpoint().unwrap();
    }
    let rt = open();
    assert_eq!(
        rt.columnar_chunk_range_scan("cpu", 0, 0, 7)
            .unwrap()
            .points
            .len(),
        8
    );
    check_count(&rt, "ts BETWEEN 2 AND 6", 5, false);
    check_pair(&rt, "ts BETWEEN 2 AND 6", 5, Value::Integer(340));
}

fn persistent_aggregates(single_file: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ranges.rdb");
    let open = || {
        let opts = if single_file {
            RedDBOptions::embedded_single_file(&path).unwrap()
        } else {
            RedDBOptions::persistent(&path)
        };
        let rt = RedDBRuntime::with_options(opts).unwrap();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt
    };
    {
        let rt = open();
        rt.execute_query("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'")
            .unwrap();
        rt.execute_query("INSERT INTO cpu (ts, value) VALUES (1,10),(2,20),(3,30),(4,40)")
            .unwrap();
        rt.checkpoint().unwrap();
        rt.execute_query("INSERT INTO cpu (ts, value) VALUES (5,50),(6,60),(7,70),(8,80)")
            .unwrap();
        assert_eq!(rt.seal_hypertable_chunks("cpu").unwrap(), 1);
        rt.checkpoint().unwrap();
        check_count(&rt, "ts BETWEEN 2 AND 7", 6, true);
        check_pair(&rt, "ts BETWEEN 2 AND 7", 6, Value::Integer(270));
    }
    {
        let rt = open();
        let block = rt.columnar_chunk_range_scan("cpu", 0, 0, u64::MAX).unwrap();
        assert_eq!(block.points.len(), 8);
        check_count(&rt, "ts BETWEEN 2 AND 7", 6, true);
        check_pair(&rt, "ts BETWEEN 2 AND 7", 6, Value::Integer(270));
        check_count(&rt, "ts >= 1 AND value < 50", 4, false);
        rt.execute_query("INSERT INTO cpu (ts, value) VALUES (3,99)")
            .unwrap();
        check_count(&rt, "ts BETWEEN 2 AND 7", 7, false);
        rt.checkpoint().unwrap();
    }
    let rt = open();
    check_count(&rt, "ts BETWEEN 2 AND 7", 7, false);
    check_pair(&rt, "ts BETWEEN 2 AND 7", 7, Value::Integer(369));
}

// A filtered columnar COUNT visits no row entities, even for an empty range.
fn check_count(rt: &RedDBRuntime, predicate: &str, expected: i64, columnar: bool) {
    let sql = format!("SELECT COUNT(*) AS n FROM cpu WHERE {predicate}");
    let count = || {
        let (result, metrics) = reddb_engine::storage::scan_metrics::capture(|| {
            rt.execute_query(&sql).expect("count").result
        });
        assert_eq!(
            result.records[0].get("n"),
            Some(&Value::Integer(expected)),
            "{sql}"
        );
        metrics.count_scan.expect("observed count")
    };
    let mut scan = count();
    // A count beside a save reads the rows instead of waiting for the save.
    for _ in 0..100 {
        if !columnar || scan.resident + scan.decoded == 0 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
        scan = count();
    }
    assert_eq!(scan.matched, expected as u64);
    assert_eq!(
        scan.resident + scan.decoded == 0,
        columnar,
        "{sql} visited {} resident and {} decoded rows",
        scan.resident,
        scan.decoded
    );
}

fn check_pair(rt: &RedDBRuntime, predicate: &str, count: i64, sum: Value) {
    let sql = format!("SELECT COUNT(*) AS n, SUM(value) AS total FROM cpu WHERE {predicate}");
    let result = rt.execute_query(&sql).expect("aggregate").result;
    assert_eq!(result.records.len(), 1);
    assert_eq!(
        result.records[0].get("n"),
        Some(&Value::Integer(count)),
        "{sql}"
    );
    assert_eq!(result.records[0].get("total"), Some(&sum), "{sql}");
}

#[test]
fn sealed_sql_ranges_require_exact_predicates_and_current_rows() {
    let rt = seed(10);
    check_count(&rt, "ts BETWEEN 2 AND 6", 5, true);
    check_count(&rt, "ts > 1 AND ts < 7", 5, true);
    check_count(&rt, "ts BETWEEN 7 AND 4", 0, true);
    check_pair(&rt, "ts BETWEEN 2 AND 6", 5, Value::Integer(340));
    check_pair(&rt, "ts > 99", 0, Value::Null);
    check_count(&rt, "ts < 2 OR ts > 7", 4, false);
    check_count(&rt, "ts >= 2 AND ts != 4", 7, false);
    check_count(&rt, "ts >= 2 AND value < 68", 2, false);
    check_pair(&rt, "ts >= 2 AND value < 68", 2, Value::Integer(85));

    rt.execute_query("INSERT INTO cpu (ts, value) VALUES (3, 99)")
        .expect("late row");
    check_count(&rt, "ts BETWEEN 2 AND 6", 6, false);
    check_pair(&rt, "ts BETWEEN 2 AND 6", 6, Value::Integer(439));
    rt.execute_query("INSERT INTO cpu (ts, value) VALUES (3600000000000, 1)")
        .expect("tail");
    check_pair(&rt, "ts >= 0", 12, Value::Integer(865));
}

#[test]
fn two_sealed_blocks_preserve_duplicate_endpoints_and_aliases() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("open");
    rt.execute_query("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'")
        .expect("create");
    rt.execute_query(
        "INSERT INTO cpu (ts, value) VALUES (3,2),(1,3),(3,4),(2,5), \
        (3600000000000,6),(3600000000001,7),(3600000000000,8),(3600000000002,9)",
    )
    .expect("insert");
    assert_eq!(rt.seal_hypertable_chunks("cpu").expect("seal"), 2);
    check_count(&rt, "ts BETWEEN 3 AND 3600000000000", 4, true);
    check_pair(&rt, "ts BETWEEN 3 AND 3600000000000", 4, Value::Integer(20));
    let result = rt
        .execute_query("SELECT SUM(c.value) AS total FROM cpu c WHERE c.ts > 1")
        .expect("alias")
        .result;
    assert_eq!(result.records[0].get("total"), Some(&Value::Integer(41)));
}

#[test]
fn nulls_are_not_columnar_zeroes() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("open");
    rt.execute_query("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'")
        .expect("create");
    rt.execute_query("INSERT INTO cpu (ts, value) VALUES (1,NULL),(2,NULL),(4,2),(3,3)")
        .expect("insert");
    assert_eq!(rt.seal_hypertable_chunks("cpu").expect("seal"), 1);
    check_pair(&rt, "ts <= 2", 2, Value::Null);
    check_pair(&rt, "ts >= 1", 4, Value::Integer(5));
}

#[test]
fn inexact_sum_preserves_the_original_scan_order() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("open");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    rt.execute_query("CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'")
        .expect("create");
    rt.execute_query("INSERT INTO cpu (ts, value) VALUES (1,10000000000000000),(3,-10000000000000000),(2,1),(4,0)").expect("insert");
    let sql = "SELECT SUM(value) AS total FROM cpu WHERE ts BETWEEN 1 AND 4";
    let before = rt.execute_query(sql).expect("before").result;
    assert_eq!(rt.seal_hypertable_chunks("cpu").expect("seal"), 1);
    let after = rt.execute_query(sql).expect("after").result;
    assert_eq!(
        before.records[0].get("total"),
        after.records[0].get("total")
    );
}

/// B-588: a sealed block stores every value as `f64`. A SUM over it still has
/// the type that the rows give, before and after a checkpoint and a restart.
#[test]
fn sealed_sums_keep_the_type_of_the_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("types.rdb");
    let open = || {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt
    };
    let (whole, float) = (Value::Integer, Value::Float);
    let tables = [
        (
            "whole",
            ["10", "20", "30", "42"],
            [whole(102), whole(50), whole(42)],
        ),
        (
            "floats",
            ["1.0", "2.0", "3.0", "4.0"],
            [float(10.0), float(5.0), float(4.0)],
        ),
        // 0.5 + 0.5 is a FLOAT, and the single 2 is a whole number.
        (
            "mixed",
            ["1", "0.5", "0.5", "2"],
            [float(4.0), float(1.0), whole(2)],
        ),
        (
            "fractions",
            ["1", "0.5", "2", "3"],
            [float(6.5), float(2.5), whole(3)],
        ),
    ];
    let check = |rt: &RedDBRuntime, when: &str| {
        for (table, _, [all, middle, last]) in &tables {
            for (filter, expected) in [
                ("", all),
                (" WHERE ts >= 1", all),
                (" WHERE ts BETWEEN 2 AND 3", middle),
                (" WHERE ts > 3", last),
                (" WHERE ts > 9", &Value::Null),
            ] {
                let sql = format!("SELECT SUM(value) AS total FROM {table}{filter}");
                let result = rt.execute_query(&sql).expect("sum").result;
                assert_eq!(
                    result.records[0].get("total"),
                    Some(expected),
                    "{when}: {sql}"
                );
            }
        }
    };
    {
        let rt = open();
        for (table, values, _) in &tables {
            rt.execute_query(&format!(
                "CREATE HYPERTABLE {table} TIME_COLUMN ts CHUNK_INTERVAL '1h'"
            ))
            .unwrap();
            for (index, value) in values.iter().enumerate() {
                rt.execute_query(&format!(
                    "INSERT INTO {table} (ts, value) VALUES ({}, {value})",
                    index + 1
                ))
                .unwrap();
            }
        }
        check(&rt, "from the rows");
        for (table, ..) in &tables {
            assert_eq!(rt.seal_hypertable_chunks(table).unwrap(), 1);
        }
        check(&rt, "from the sealed block");
        rt.checkpoint().unwrap();
        check(&rt, "after a checkpoint");
    }
    check(&open(), "after a restart");
}
