//! End-to-end timing and incremental peak live Rust heap for a single SQL call.
use reddb_server::RedDBRuntime;
use reddb_types::Value;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

struct Heap;
#[global_allocator]
static HEAP: Heap = Heap;
static TRACK: AtomicBool = AtomicBool::new(false);
static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

static CALLS: AtomicUsize = AtomicUsize::new(0);

fn account(delta: isize, allocating: bool) {
    if TRACK.load(Relaxed) {
        if allocating {
            CALLS.fetch_add(1, Relaxed);
        }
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
            account(layout.size() as isize, true);
        }
        ptr
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc_zeroed(layout);
        if !ptr.is_null() {
            account(layout.size() as isize, true);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        account(-(layout.size() as isize), false);
        System.dealloc(ptr, layout);
    }
    unsafe fn realloc(&self, ptr: *mut u8, old: Layout, size: usize) -> *mut u8 {
        let ptr = System.realloc(ptr, old, size);
        if !ptr.is_null() {
            account(size as isize - old.size() as isize, true);
        }
        ptr
    }
}

const DEFAULT_ROWS: usize = 524_288;
const SQL: &str = "SELECT user_id, COUNT(*) FROM events GROUP BY user_id";

fn load(groups: usize, rows: usize) -> RedDBRuntime {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("cache");
    rt.execute_query("CREATE TABLE events (user_id INTEGER)")
        .expect("table");
    let mut keys: Vec<_> = (0..rows).map(|i| i % groups).collect();
    let mut seed = 0x5265_6444_4201_u64;
    for i in (1..rows).rev() {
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

fn unix_ns() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("wall clock")
        .as_nanos()
}

fn main() {
    use std::io::{BufRead, Write};
    let groups: usize = std::env::args()
        .nth(1)
        .expect("group count")
        .parse()
        .unwrap();
    let rows = std::env::args()
        .nth(2)
        .map(|n| n.parse().expect("row count"))
        .unwrap_or(DEFAULT_ROWS);
    assert!(groups > 0 && rows >= groups && rows % groups == 0);
    let rt = load(groups, rows);
    let hits = rt.result_cache_metrics().0;
    println!("ready");
    std::io::stdout().flush().unwrap();
    for line in std::io::stdin().lock().lines() {
        let mode = line.unwrap();
        assert!(matches!(mode.as_str(), "rss" | "time" | "heap"));
        LIVE.store(0, Relaxed);
        PEAK.store(0, Relaxed);
        CALLS.store(0, Relaxed);
        let begin = unix_ns();
        TRACK.store(mode == "heap", Relaxed);
        let start = Instant::now();
        let output = rt.execute_query(SQL).expect("group count SQL");
        let ms = start.elapsed().as_secs_f64() * 1000.0;
        TRACK.store(false, Relaxed);
        let end = unix_ns();
        assert_eq!(output.result.columns, ["user_id", "COUNT(*)"]);
        assert_eq!(output.result.records.len(), groups);
        let mut seen = vec![false; groups];
        for row in &output.result.records {
            let Some(Value::Integer(key)) = row.get("user_id") else {
                panic!("missing integer key")
            };
            let index = usize::try_from(*key).expect("nonnegative group");
            assert!(!seen[index], "duplicate group");
            seen[index] = true;
            assert_eq!(
                row.get("COUNT(*)"),
                Some(&Value::Integer((rows / groups) as i64))
            );
        }
        assert_eq!(rt.result_cache_metrics().0, hits);
        drop(output);
        println!(
            "{begin},{end},{ms:.6},{},{}",
            PEAK.load(Relaxed),
            CALLS.load(Relaxed)
        );
        std::io::stdout().flush().unwrap();
    }
}
