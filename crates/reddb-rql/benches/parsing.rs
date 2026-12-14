mod common;

use std::hint::black_box;
use std::time::{Duration, Instant};

use serde_json::json;

fn batch(sql: &str, run: &mut dyn FnMut(&str), iterations: u32) -> Duration {
    let start = Instant::now();
    for _ in 0..iterations {
        run(black_box(sql));
    }
    start.elapsed()
}

fn main() {
    // Without --bench (including cargo test --all-targets), only check the corpus.
    if !std::env::args().any(|arg| arg == "--bench") {
        return common::for_each(|case, sql, stage, run| {
            run(sql);
            println!(
                "{}",
                json!({"case": case, "stage": stage, "bytes": sql.len()})
            );
        });
    }
    common::for_each(|case, sql, stage, run| {
        // Amortize the browser clock's coarse resolution over a warmed batch.
        // Require three long batches so one scheduling pause cannot end warmup.
        let mut iterations = 16;
        while iterations < 1 << 20
            && (0..3).any(|_| batch(sql, run, iterations) < Duration::from_millis(12))
        {
            iterations *= 2;
        }
        let samples = [(); 13].map(|_| batch(sql, run, iterations).as_nanos());
        let mut sorted = samples;
        sorted.sort_unstable();
        let ns_per_op = |i: usize| sorted[i] as f64 / f64::from(iterations);
        println!(
            "{}",
            json!({
                "case": case, "stage": stage, "bytes": sql.len(), "iterations": iterations,
                "batch_ns": samples, "p25_ns": ns_per_op(3), "median_ns": ns_per_op(6),
                "p75_ns": ns_per_op(9)
            })
        );
    });
}
