use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn seed(rows: u64) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("open");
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
    rt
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
                if iteration >= 5 {
                    times.push(elapsed);
                }
            }
            times.sort_unstable();
            println!("sql_ns,{window},{name},{},{}", times[15], times[29]);
        }
    }
    assert_eq!(hits, rt.result_cache_metrics().0);
}

// A filtered columnar COUNT visits no row entities, even for an empty range.
fn check_count(rt: &RedDBRuntime, predicate: &str, expected: i64, columnar: bool) {
    let sql = format!("SELECT COUNT(*) AS n FROM cpu WHERE {predicate}");
    let (result, metrics) = reddb_engine::storage::scan_metrics::capture(|| {
        rt.execute_query(&sql).expect("count").result
    });
    assert_eq!(
        result.records[0].get("n"),
        Some(&Value::Integer(expected)),
        "{sql}"
    );
    let scan = metrics.count_scan.expect("observed count");
    assert_eq!(scan.matched, expected as u64);
    assert_eq!(
        scan.resident == 0,
        columnar,
        "{sql} visited {} rows",
        scan.resident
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
