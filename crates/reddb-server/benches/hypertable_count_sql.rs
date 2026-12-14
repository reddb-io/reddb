//! Measure a filtered SQL COUNT on a persisted hypertable with 50,000 rows.
//! Run with cargo bench -p reddb-io-server --bench hypertable_count_sql.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::time::{Duration, Instant};

const HOUR_NS: u64 = 3_600_000_000_000;
const ROWS_PER_PACKED_CHUNK: u64 = 24_900;
const INSERT_BATCH: u64 = 250;
const LATE_ROWS: usize = 200;
const SAMPLES: usize = 25;

fn load_fixture(options: &RedDBOptions) {
    let rt = RedDBRuntime::with_options(options.clone()).expect("open fixture");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable result cache");
    rt.execute_query(
        "CREATE HYPERTABLE events TIME_COLUMN emitted CHUNK_INTERVAL '1h' NO COLUMNAR",
    )
    .expect("create hypertable");
    let body = "temperature reading from lab sensor ".repeat(8);
    for hour in 0..2 {
        for batch in (0..ROWS_PER_PACKED_CHUNK).step_by(INSERT_BATCH as usize) {
            let end = (batch + INSERT_BATCH).min(ROWS_PER_PACKED_CHUNK);
            let tuples = (batch..end)
                .map(|seq| format!("({}, {seq}, '{body}')", hour * HOUR_NS + seq))
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO events (emitted, seq, body) VALUES {tuples}"
            ))
            .expect("insert historical events");
        }
    }
    rt.compact_append_only_history("events")
        .expect("pack historical events");
    let tuples = (0..LATE_ROWS)
        .map(|seq| format!("({}, {seq})", HOUR_NS + 100))
        .collect::<Vec<_>>()
        .join(",");
    rt.execute_query(&format!(
        "INSERT INTO events (emitted, seq) VALUES {tuples}"
    ))
    .expect("insert late, ordinary rows");
    rt.checkpoint().expect("persist the ordinary rows");
}

fn measure(rt: &RedDBRuntime, query: &str, expected: i64) -> Duration {
    let start = Instant::now();
    let count = rt.execute_query(query).expect("count events");
    let elapsed = start.elapsed();
    assert_eq!(count.result.records.len(), 1);
    assert_eq!(
        count.result.records[0].get("n"),
        Some(&Value::Integer(expected))
    );
    elapsed
}

fn report(window: &str, cache: &str, samples: &mut [Duration]) {
    samples.sort_unstable();
    let p50 = samples[samples.len().div_ceil(2) - 1];
    let p95 = samples[(95 * samples.len()).div_ceil(100) - 1];
    println!(
        "{window} {cache} p50_ms={:.3} p95_ms={:.3}",
        p50.as_secs_f64() * 1e3,
        p95.as_secs_f64() * 1e3
    );
}

fn main() {
    let dir = tempfile::tempdir().expect("benchmark directory");
    let options = RedDBOptions::persistent(dir.path().join("events.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 << 20)
        .with_auto_checkpoint(0);
    load_fixture(&options);

    for (window, start, end, expected) in [
        ("empty", 25_000, HOUR_NS - 1, 0),
        ("narrow", 12_345, 12_444, 100),
        ("wide", 5_100, HOUR_NS + 19_999, 40_000),
    ] {
        let query = format!(
            "SELECT COUNT(*) AS n FROM events WHERE emitted >= {start} AND emitted <= {end}"
        );
        let mut warm = Vec::with_capacity(SAMPLES);
        let mut reopened = Vec::with_capacity(SAMPLES);
        for _ in 0..SAMPLES {
            // First COUNT after opening a new runtime. The OS file cache is
            // deliberately shared. Compare to a second COUNT in the same runtime.
            let rt = RedDBRuntime::with_options(options.clone()).expect("reopen fixture");
            let hits = rt.result_cache_metrics().0;
            reopened.push(measure(&rt, &query, expected));
            warm.push(measure(&rt, &query, expected));
            assert_eq!(rt.result_cache_metrics().0, hits);
        }
        report(window, "reopened", &mut reopened);
        report(window, "warm", &mut warm);
    }
}
