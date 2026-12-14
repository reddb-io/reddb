//! Run with `cargo bench -p reddb-io-server --bench group_count_sql`.
//! Times SQL submission through fully materialized results in the embedded server.

use reddb_server::RedDBRuntime;
use reddb_types::Value;
use std::time::{Duration, Instant};

const ROWS: usize = 262_144;
const FEW: usize = 64;
const MANY: usize = 32_768;
const RUNS: usize = 9;

fn load(runtime: &RedDBRuntime) {
    runtime
        .execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable cache");
    runtime
        .execute_query("CREATE TABLE events (few_id INTEGER, many_id INTEGER)")
        .expect("create events");
    let mut keys: Vec<_> = (0..ROWS).map(|i| i % MANY).collect();
    // A fixed shuffle keeps the histogram and scan order identical across revisions.
    let mut seed = 0x5265_6444_4201_u64;
    for i in (1..ROWS).rev() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        keys.swap(i, (seed % (i as u64 + 1)) as usize);
    }
    for batch in keys.chunks(256) {
        let values = batch
            .iter()
            .map(|k| format!("({},{k})", k % FEW))
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!(
                "INSERT INTO events (few_id, many_id) VALUES {values}"
            ))
            .expect("insert events");
    }
}

fn measure(runtime: &RedDBRuntime, column: &str, groups: usize) -> Duration {
    let sql = format!("SELECT {column}, COUNT(*) FROM events GROUP BY {column}");
    let start = Instant::now();
    let output = runtime.execute_query(&sql).expect("group count SQL");
    let elapsed = start.elapsed();
    assert_eq!(output.result.records.len(), groups);
    let mut seen = vec![false; groups];
    for row in &output.result.records {
        let Some(Value::Integer(key)) = row.get(column) else {
            panic!("missing integer group")
        };
        let key = usize::try_from(*key).expect("nonnegative group");
        assert!(!seen[key], "duplicate group {key}");
        seen[key] = true;
        assert_eq!(
            row.get("COUNT(*)"),
            Some(&Value::Integer((ROWS / groups) as i64))
        );
    }
    elapsed
}

fn main() {
    let runtime = RedDBRuntime::in_memory().expect("in-memory server");
    load(&runtime);
    let workloads = [("few_id", FEW), ("many_id", MANY)];
    let hits_before = runtime.result_cache_metrics().0;
    let mut samples = [Vec::new(), Vec::new()];
    for round in 0..=RUNS {
        for offset in 0..2 {
            let index = (round + offset) % 2;
            let (column, groups) = workloads[index];
            let elapsed = measure(&runtime, column, groups);
            if round > 0 {
                samples[index].push(elapsed.as_secs_f64() * 1000.0);
            }
        }
    }
    assert_eq!(runtime.result_cache_metrics().0, hits_before);
    for ((_, groups), mut times) in workloads.into_iter().zip(samples) {
        println!("rows={ROWS} groups={groups} samples_ms={times:.2?}");
        times.sort_by(f64::total_cmp);
        println!("groups={groups} median_ms={:.2}", times[RUNS / 2]);
    }
}
