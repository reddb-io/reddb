//! End-to-end timing and incremental peak live Rust heap for a single SQL call.
use reddb_server::RedDBRuntime;
use reddb_types::Value;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering::Relaxed};
use std::time::Instant;

struct Heap;
#[global_allocator]
static HEAP: Heap = Heap;
static TRACK: AtomicBool = AtomicBool::new(false);
static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

fn account(delta: isize) {
    if TRACK.load(Relaxed) {
        let live = LIVE.fetch_add(delta, Relaxed) + delta;
        if delta > 0 {
            PEAK.fetch_max(live, Relaxed);
        }
    }
}

unsafe impl GlobalAlloc for Heap {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            account(layout.size() as isize);
        }
        ptr
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc_zeroed(layout);
        if !ptr.is_null() {
            account(layout.size() as isize);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        account(-(layout.size() as isize));
        System.dealloc(ptr, layout);
    }
    unsafe fn realloc(&self, ptr: *mut u8, old: Layout, size: usize) -> *mut u8 {
        let ptr = System.realloc(ptr, old, size);
        if !ptr.is_null() {
            account(size as isize - old.size() as isize);
        }
        ptr
    }
}

const ROWS: usize = 524_288;
const SQL: &str = "SELECT user_id, COUNT(*) FROM events GROUP BY user_id";

fn load(groups: usize) -> RedDBRuntime {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("cache");
    rt.execute_query("CREATE TABLE events (user_id INTEGER)")
        .expect("table");
    let mut keys: Vec<_> = (0..ROWS).map(|i| i % groups).collect();
    let mut seed = 0x5265_6444_4201_u64;
    for i in (1..ROWS).rev() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        keys.swap(i, (seed % (i as u64 + 1)) as usize);
    }
    for chunk in keys.chunks(256) {
        let tuples = chunk
            .iter()
            .map(|k| format!("({k})"))
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!("INSERT INTO events (user_id) VALUES {tuples}"))
            .expect("insert");
    }
    rt
}

fn run(rt: &RedDBRuntime, groups: usize, partitioned: bool, memory: bool) -> (f64, isize) {
    let process_sample = memory && std::env::var_os("REDDB_BENCH_RSS_GROUPS").is_some();
    if partitioned {
        std::env::set_var("REDDB_BENCH_PARTITION_COUNT", "1");
    } else {
        std::env::remove_var("REDDB_BENCH_PARTITION_COUNT");
    }
    LIVE.store(0, Relaxed);
    PEAK.store(0, Relaxed);
    let wall_start = process_sample.then(std::time::SystemTime::now);
    TRACK.store(memory, Relaxed);
    let start = Instant::now();
    let output = rt.execute_query(SQL).expect("SQL group count");
    let ms = start.elapsed().as_secs_f64() * 1000.;
    TRACK.store(false, Relaxed);
    let peak = PEAK.load(Relaxed);
    if let Some(start) = wall_start {
        let end = std::time::SystemTime::now();
        let nanos = |t: std::time::SystemTime| {
            t.duration_since(std::time::UNIX_EPOCH)
                .expect("system clock")
                .as_nanos()
        };
        println!("window,{},{}", nanos(start), nanos(end));
    }
    assert_eq!(output.result.records.len(), groups);
    let mut seen = vec![false; groups];
    for row in &output.result.records {
        let Some(Value::Integer(k)) = row.get("user_id") else {
            panic!("integer group")
        };
        let idx = usize::try_from(*k).expect("nonnegative group");
        assert!(!seen[idx]);
        seen[idx] = true;
        assert_eq!(
            row.get("COUNT(*)"),
            Some(&Value::Integer((ROWS / groups) as i64))
        );
    }
    (ms, peak)
}

fn main() {
    if let Ok(raw) = std::env::var("REDDB_BENCH_RSS_GROUPS") {
        let groups = raw.parse().expect("group count");
        let rt = load(groups);
        println!("ready");
        std::io::stdin()
            .read_line(&mut String::new())
            .expect("sampler");
        run(
            &rt,
            groups,
            std::env::var_os("REDDB_BENCH_PARTITION_COUNT").is_some(),
            true,
        );
        return;
    }
    if std::env::var_os("REDDB_BENCH_SINGLE").is_some() {
        run_single();
        return;
    }
    for partitioned in [false, true] {
        if partitioned {
            std::env::set_var("REDDB_BENCH_PARTITION_COUNT", "1");
        } else {
            std::env::remove_var("REDDB_BENCH_PARTITION_COUNT");
        }
        let rt = RedDBRuntime::in_memory().expect("admission fixture");
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE events (user_id INTEGER)",
            "INSERT INTO events (user_id) VALUES (-7), (NULL), (-7), (NULL)",
            "SET CONFIG stream.executor.max_materialized_rows = 2",
        ] {
            rt.execute_query(sql).expect("admission setup");
        }
        let response = rt
            .execute_query(SQL)
            .expect("existing groups at the ceiling");
        assert_eq!(response.result.records.len(), 2);
        for key in [Value::Integer(-7), Value::Null] {
            let row = response
                .result
                .records
                .iter()
                .find(|r| r.get("user_id") == Some(&key))
                .expect("group key");
            assert_eq!(row.get("COUNT(*)"), Some(&Value::Integer(2)));
        }
        rt.execute_query("INSERT INTO events (user_id) VALUES (8)")
            .expect("extra group");
        assert!(matches!(
            rt.execute_query(SQL),
            Err(reddb_server::RedDBError::MaterializationLimitExceeded {
                limit: 2,
                current: 3,
                ..
            })
        ));
    }
    let reverse = std::env::var_os("REDDB_BENCH_REVERSE").is_some();
    let mut cardinalities = [64, 1024, 8192, 32_768, 131_072, 262_144, 524_288];
    if reverse {
        cardinalities.reverse();
    }
    for groups in cardinalities {
        let rt = load(groups);
        let hits = rt.result_cache_metrics().0;
        for mode in [false, true] {
            run(&rt, groups, mode, false);
        }
        for round in 0..12 {
            let first = (round % 2 != 0) ^ reverse;
            for partitioned in [first, !first] {
                let (ms, _) = run(&rt, groups, partitioned, false);
                println!("time,{groups},{round},{partitioned},{ms:.3}");
            }
        }
        for round in 0..4 {
            for partitioned in [round % 2 != 0, round % 2 == 0] {
                let (_, peak) = run(&rt, groups, partitioned, true);
                println!("heap,{groups},{round},{partitioned},{peak}");
            }
        }
        assert_eq!(rt.result_cache_metrics().0, hits);
    }
}

fn run_single() {
    let reverse = std::env::var_os("REDDB_BENCH_REVERSE").is_some();
    let mut cardinalities = [64, 1024, 8192, 16_384, 32_768, 131_072, 262_144, 524_288];
    if reverse {
        cardinalities.reverse();
    }
    for g in cardinalities {
        let rt = load(g);
        let hits = rt.result_cache_metrics().0;
        run(&rt, g, false, false);
        for i in 0..9 {
            let (ms, _) = run(&rt, g, false, false);
            println!("time,{g},{i},false,{ms:.3}");
        }
        for i in 0..3 {
            let (_, peak) = run(&rt, g, false, true);
            println!("heap,{g},{i},false,{peak}");
        }
        assert_eq!(rt.result_cache_metrics().0, hits);
    }
}
