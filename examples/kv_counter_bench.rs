//! Run with `cargo run --profile release-fast --example kv_counter_bench`.
//! Each case uses a fresh in-memory engine and 2,300 completed counter writes.
use reddb::catalog::CollectionModel;
use reddb::runtime::impl_kv::KvAtomicOps;
use reddb::RedDBRuntime;
use std::sync::Barrier;
use std::time::Instant;

const OPERATIONS: usize = 2_300;
const TTL_MS: u64 = 600_000;
const COLLECTION: &str = "counter_bench";

fn measure(workers: usize, keys: usize, refresh_ttl: bool, step: i64) {
    let runtime = RedDBRuntime::memory_only().expect("open memory database");
    runtime
        .execute_query("CREATE KV counter_bench")
        .expect("create counters");
    let key_names: Vec<_> = (0..keys).map(|i| format!("user:{i}")).collect();
    for key in &key_names {
        runtime
            .execute_query(&format!(
                "KV PUT {COLLECTION}.'{key}' = 0 EXPIRE {TTL_MS} ms TAGS ['minute']"
            ))
            .expect("seed tagged counter");
    }
    let ready = Barrier::new(workers + 1);
    let start = Barrier::new(workers + 1);
    let (elapsed, batches) = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|lane| {
                let key = &key_names[lane % keys];
                let ready = &ready;
                let start = &start;
                let runtime = &runtime;
                scope.spawn(move || {
                    let ops = KvAtomicOps::new(runtime);
                    let mut samples = Vec::with_capacity(OPERATIONS.div_ceil(workers));
                    ready.wait();
                    start.wait();
                    for _ in (lane..OPERATIONS).step_by(workers) {
                        let begin = Instant::now();
                        let value = ops
                            .incr(
                                CollectionModel::Kv,
                                COLLECTION,
                                key,
                                step,
                                refresh_ttl.then_some(TTL_MS),
                            )
                            .expect("counter mutation");
                        samples.push((value, begin.elapsed()));
                    }
                    samples
                })
            })
            .collect();
        ready.wait();
        let begin = Instant::now();
        start.wait();
        let batches: Vec<_> = handles
            .into_iter()
            .map(|worker| worker.join().expect("counter worker"))
            .collect();
        (begin.elapsed(), batches)
    });

    let mut values = vec![Vec::new(); keys];
    let mut latencies = Vec::with_capacity(OPERATIONS);
    for (lane, samples) in batches.into_iter().enumerate() {
        for (value, latency) in samples {
            values[lane % keys].push(value * step);
            latencies.push(latency);
        }
    }
    assert_eq!(latencies.len(), OPERATIONS);
    for sequence in &mut values {
        sequence.sort_unstable();
        assert!(sequence.iter().copied().eq(1..=sequence.len() as i64));
    }
    latencies.sort_unstable();
    let p99 = latencies[(99 * OPERATIONS).div_ceil(100) - 1];
    println!(
        "{{\"workers\":{workers},\"keys\":{keys},\"refresh_ttl\":{refresh_ttl},\"step\":{step},\"ops\":{OPERATIONS},\"elapsed_ms\":{:.3},\"p99_us\":{:.1}}}",
        elapsed.as_secs_f64() * 1000.0, p99.as_secs_f64() * 1e6
    );
}

fn main() {
    for (workers, keys, refresh) in [
        (1, 1, false),
        (8, 1, false),
        (8, 8, false),
        (32, 1, true),
        (32, 32, true),
    ] {
        for step in [1, -1] {
            measure(workers, keys, refresh, step);
        }
    }
}
