//! Standalone benchmark of the GROUP BY spill operator.
//! Build reddb-io-server first. Use the dependency directory of that build:
//! rustc --edition 2021 -O -L dependency=<deps> --extern reddb_file=<reddb_file.rlib>
//!   --extern tempfile=<tempfile.rlib> bench/query/group_by_spill.rs -o group_by_spill
//! To measure the baseline, point the module path at the baseline agg_spill.rs
//! and compile with `--cfg legacy_spill`.

#[path = "../../crates/reddb-server/src/storage/query/executors/agg_spill.rs"]
pub mod agg_spill;

use agg_spill::{AvgState, SpilledHashAgg};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

const GROUPS: usize = 800_000;
const ROUNDS: usize = 2;
const HOT_ROWS: usize = 100_000;
const WORK_BYTES: usize = 64 * 1024 * 1024;
const ENTRY_BYTES: usize = 256;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

struct CountingAllocator;

impl CountingAllocator {
    fn add(size: usize) {
        let live = LIVE.fetch_add(size, Relaxed) + size;
        PEAK.fetch_max(live, Relaxed);
    }
}

// SAFETY: every allocation and deallocation is forwarded to the same System
// allocator with the pointer and layout given by the caller.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            Self::add(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !ptr.is_null() {
            if new_size >= layout.size() {
                Self::add(new_size - layout.size());
            } else {
                LIVE.fetch_sub(layout.size() - new_size, Relaxed);
            }
        }
        ptr
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn group_key(index: usize) -> String {
    format!("{index:08}-group-by-spill-value")
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let directory = std::env::temp_dir().join(format!("reddb-spill-bench-{}", std::process::id()));
    std::fs::create_dir(&directory)?;
    let result = run(&directory);
    std::fs::remove_dir(&directory)?;
    result?;
    Ok(())
}

fn run(directory: &std::path::Path) -> Result<(), agg_spill::SpillError> {
    let mut seen = vec![false; GROUPS];
    let before = LIVE.load(Relaxed);
    PEAK.store(before, Relaxed);
    let start = Instant::now();
    let mut aggregation = SpilledHashAgg::new(directory, WORK_BYTES, ENTRY_BYTES);
    for round in 0..ROUNDS {
        for row in 0..GROUPS {
            let index = (row * 13 + round * 301) % GROUPS;
            aggregation.accumulate(
                group_key(index),
                AvgState {
                    sum: (index % 1000 + round + 1) as f64,
                    count: 1,
                },
            )?;
            if row % (GROUPS / HOT_ROWS) == 0 {
                aggregation.accumulate(group_key(0), AvgState { sum: 7.0, count: 1 })?;
            }
        }
    }
    let spill_batches = aggregation.spilled_batch_count();
    let spill_bytes = aggregation.total_spilled_bytes;
    assert!(
        spill_batches > 1,
        "benchmark must exercise multiple spill batches"
    );
    let peak_accumulate = PEAK.load(Relaxed) - before;
    PEAK.store(LIVE.load(Relaxed), Relaxed);
    let drain_start = Instant::now();
    let verify =
        |groups: std::collections::HashMap<String, AvgState>| -> Result<(), agg_spill::SpillError> {
            for (key, state) in groups {
                let index = key[..8].parse::<usize>().expect("numeric group key");
                assert_eq!(&key[8..], "-group-by-spill-value");
                assert!(
                    !std::mem::replace(&mut seen[index], true),
                    "duplicate group {key}"
                );
                let hot = if index == 0 { HOT_ROWS * ROUNDS } else { 0 };
                let expected_sum = (0..ROUNDS)
                    .map(|round| index % 1000 + round + 1)
                    .sum::<usize>()
                    + hot * 7;
                assert_eq!(state.count, (ROUNDS + hot) as u64, "{key}");
                assert_eq!(state.sum, expected_sum as f64, "{key}");
            }
            Ok(())
        };

    #[cfg(legacy_spill)]
    {
        let mut verify = verify;
        verify(aggregation.drain()?)?;
    }
    #[cfg(not(legacy_spill))]
    aggregation.try_drain_partitions(WORK_BYTES / ENTRY_BYTES, verify, std::convert::identity)?;

    let drain = drain_start.elapsed();
    let elapsed = start.elapsed();
    let peak_drain = PEAK.load(Relaxed).saturating_sub(before);
    assert!(seen.into_iter().all(|present| present), "missing groups");
    println!(
        concat!(
            "rows={} groups={} parity=exact spill_batches={} spill_bytes={} ",
            "elapsed_ms={} drain_ms={} peak_heap_bytes={} drain_peak_heap_bytes={}"
        ),
        ROUNDS * (GROUPS + HOT_ROWS),
        GROUPS,
        spill_batches,
        spill_bytes,
        elapsed.as_millis(),
        drain.as_millis(),
        peak_accumulate.max(peak_drain),
        peak_drain,
    );
    Ok(())
}
