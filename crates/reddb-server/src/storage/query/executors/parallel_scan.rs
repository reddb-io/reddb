//! Morsel-driven parallel scan coordinator (`M-14` Pillar 5 / Fase 4 P5).
//!
//! Zero-copy work-stealing helper for chunked collection scans and reductions:
//!
//! - Uses `std::thread::scope` + an `AtomicUsize` work-stealing morsel cursor
//!   over borrowed `&[T]` L2-resident slices (`2,048–4,096` rows) — **zero
//!   `input[idx..end].to_vec()` chunk cloning**!
//! - Scales worker count cleanly from cgroup-aware `effective_vcpus` up to
//!   `32` (`HTAP_MAX_PARALLEL_WORKERS`), and couples directly with
//!   [`MorselExecutionPlan`] (`workers = 1` under `HardwareGreedMode::Yielding`
//!   or `< 8,192` rows so OLTP tail latency is never disturbed).
//! - Preserves exact input ordering on [`parallel_scan`] and
//!   [`morsel_parallel_scan`], and supports zero-allocation thread-local
//!   reductions via [`morsel_parallel_fold`].

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::utils::hardware_envelope::{
    MorselExecutionPlan, HTAP_DEFAULT_MORSEL_ROWS, HTAP_MAX_PARALLEL_WORKERS,
};

/// Minimum input length below which [`parallel_scan`] / [`parallel_count`]
/// falls back to sequential execution.
pub const MIN_PARALLEL_ROWS: usize = 4096;

/// Execute `worker` across `input` in parallel using up to `chunk_count`
/// scoped worker threads stealing zero-copy L2-resident morsels (`&[T]`).
/// Preserves exact input order in the output.
///
/// Falls back to sequential inline execution when the input is smaller than
/// `MIN_PARALLEL_ROWS`, when `chunk_count <= 1`, or on `wasm32`.
pub fn parallel_scan<T, U, F>(input: &[T], chunk_count: usize, worker: F) -> Vec<U>
where
    T: Send + Sync,
    U: Send,
    F: Fn(&[T]) -> Vec<U> + Send + Sync,
{
    let plan = MorselExecutionPlan::new(chunk_count, HTAP_DEFAULT_MORSEL_ROWS, MIN_PARALLEL_ROWS);
    morsel_parallel_scan(input, plan, worker)
}

/// Zero-copy morsel-driven parallel scan governed by [`MorselExecutionPlan`].
///
/// Splits `input` into `plan.morsel_rows`-sized borrowed slices (`&[T]`) with
/// dynamic work stealing via an `AtomicUsize` cursor, placing each morsel's
/// output into its exact original index slot before flattening in input order.
pub fn morsel_parallel_scan<T, U, F>(input: &[T], plan: MorselExecutionPlan, worker: F) -> Vec<U>
where
    T: Send + Sync,
    U: Send,
    F: Fn(&[T]) -> Vec<U> + Send + Sync,
{
    if cfg!(target_family = "wasm") || !plan.should_parallelize(input.len()) {
        return worker(input);
    }

    #[cfg(not(target_family = "wasm"))]
    {
        let morsel_rows = plan.morsel_rows.max(1);
        let morsel_count = input.len().div_ceil(morsel_rows);
        if morsel_count <= 1 {
            return worker(input);
        }
        let active_workers = plan.workers.min(morsel_count).max(1);
        let cursor = AtomicUsize::new(0);
        let worker_ref = &worker;

        let worker_buckets: Vec<Vec<(usize, Vec<U>)>> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(active_workers);
            for _ in 0..active_workers {
                let cursor_ref = &cursor;
                handles.push(scope.spawn(move || {
                    let mut local = Vec::new();
                    loop {
                        let idx = cursor_ref.fetch_add(1, Ordering::Relaxed);
                        if idx >= morsel_count {
                            break;
                        }
                        let start = idx * morsel_rows;
                        let end = (start + morsel_rows).min(input.len());
                        local.push((idx, worker_ref(&input[start..end])));
                    }
                    local
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().expect("morsel scan worker panicked"))
                .collect()
        });

        let mut indexed: Vec<Option<Vec<U>>> = (0..morsel_count).map(|_| None).collect();
        let mut total_out = 0usize;
        for bucket in worker_buckets {
            for (idx, chunk_out) in bucket {
                total_out += chunk_out.len();
                indexed[idx] = Some(chunk_out);
            }
        }
        let mut out = Vec::with_capacity(total_out);
        for chunk_result in indexed.into_iter().flatten() {
            out.extend(chunk_result);
        }
        out
    }

    #[cfg(target_family = "wasm")]
    {
        worker(input)
    }
}

/// Zero-copy morsel-driven parallel fold with thread-local accumulators merged
/// once at completion (ZERO shared lock contention during scan).
pub fn morsel_parallel_fold<T, A, FInit, FFold, FReduce>(
    input: &[T],
    plan: MorselExecutionPlan,
    init: FInit,
    fold: FFold,
    reduce: FReduce,
) -> A
where
    T: Send + Sync,
    A: Send,
    FInit: Fn() -> A + Send + Sync,
    FFold: Fn(&mut A, &[T]) + Send + Sync,
    FReduce: Fn(A, A) -> A,
{
    if cfg!(target_family = "wasm") || !plan.should_parallelize(input.len()) {
        let mut acc = init();
        if !input.is_empty() {
            fold(&mut acc, input);
        }
        return acc;
    }

    #[cfg(not(target_family = "wasm"))]
    {
        let morsel_rows = plan.morsel_rows.max(1);
        let morsel_count = input.len().div_ceil(morsel_rows);
        if morsel_count <= 1 {
            let mut acc = init();
            if !input.is_empty() {
                fold(&mut acc, input);
            }
            return acc;
        }
        let active_workers = plan.workers.min(morsel_count).max(1);
        let cursor = AtomicUsize::new(0);
        let init_ref = &init;
        let fold_ref = &fold;

        let partials: Vec<A> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(active_workers);
            for _ in 0..active_workers {
                let cursor_ref = &cursor;
                handles.push(scope.spawn(move || {
                    let mut local = init_ref();
                    loop {
                        let idx = cursor_ref.fetch_add(1, Ordering::Relaxed);
                        if idx >= morsel_count {
                            break;
                        }
                        let start = idx * morsel_rows;
                        let end = (start + morsel_rows).min(input.len());
                        fold_ref(&mut local, &input[start..end]);
                    }
                    local
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().expect("morsel fold worker panicked"))
                .collect()
        });

        let mut iter = partials.into_iter();
        let Some(first) = iter.next() else {
            return init();
        };
        iter.fold(first, reduce)
    }

    #[cfg(target_family = "wasm")]
    {
        let mut acc = init();
        if !input.is_empty() {
            fold(&mut acc, input);
        }
        acc
    }
}

/// Count-only variant of `parallel_scan` that avoids materialising intermediate
/// output vectors and copies zero input rows.
pub fn parallel_count<T, F>(input: &[T], chunk_count: usize, counter: F) -> u64
where
    T: Send + Sync,
    F: Fn(&[T]) -> u64 + Send + Sync,
{
    let plan = MorselExecutionPlan::new(chunk_count, HTAP_DEFAULT_MORSEL_ROWS, MIN_PARALLEL_ROWS);
    morsel_parallel_fold(
        input,
        plan,
        || 0u64,
        |acc, morsel| *acc += counter(morsel),
        |a, b| a + b,
    )
}

/// Number of worker threads to use by default — derived from cgroup-aware
/// `effective_vcpus` clamped to `1..=32` (`HTAP_MAX_PARALLEL_WORKERS`),
/// respecting container CPU quotas while scaling cleanly on multi-socket
/// servers.
pub fn default_parallelism() -> usize {
    let (vcpus, _, _) = crate::utils::cgroup_cpu::resolve_effective_vcpus();
    (vcpus.floor() as usize).clamp(1, HTAP_MAX_PARALLEL_WORKERS)
}

/// Phase 3.4 wiring entry point. Calls `parallel_scan` with
/// `default_parallelism()` worker count.
pub fn parallel_scan_default<T, U, F>(input: &[T], worker: F) -> Vec<U>
where
    T: Send + Sync,
    U: Send,
    F: Fn(&[T]) -> Vec<U> + Send + Sync,
{
    parallel_scan(input, default_parallelism(), worker)
}

/// Phase 3.4 wiring entry point for COUNT(*) over a filtered
/// scan. Same default parallelism as `parallel_scan_default`.
pub fn parallel_count_default<T, F>(input: &[T], counter: F) -> u64
where
    T: Send + Sync,
    F: Fn(&[T]) -> u64 + Send + Sync,
{
    parallel_count(input, default_parallelism(), counter)
}

// ──────── Issue #768 / S9 — pull-based scan iterator ────────

/// Default number of rows processed per pulled batch. Sized so the
/// per-batch working set stays well under one engine page worth of
/// row payload for typical row widths, while amortising the
/// per-batch closure-call overhead.
pub const DEFAULT_SCAN_BATCH_ROWS: usize = 256;

/// Lazily-evaluated, pull-based counterpart to [`parallel_scan`].
pub struct ScanBatches<'a, T, U, F>
where
    F: Fn(&[T]) -> Vec<U>,
{
    input: &'a [T],
    cursor: usize,
    batch_rows: usize,
    worker: F,
    _marker: std::marker::PhantomData<fn() -> U>,
}

impl<'a, T, U, F> Iterator for ScanBatches<'a, T, U, F>
where
    F: Fn(&[T]) -> Vec<U>,
{
    type Item = Vec<U>;

    fn next(&mut self) -> Option<Vec<U>> {
        if self.cursor >= self.input.len() {
            return None;
        }
        let end = (self.cursor + self.batch_rows).min(self.input.len());
        let batch = &self.input[self.cursor..end];
        self.cursor = end;
        Some((self.worker)(batch))
    }
}

/// Construct a pull-based [`ScanBatches`] over `input`, applying
/// `worker` to each `batch_rows`-sized slice on demand. A
/// `batch_rows` of 0 is clamped to 1 so the iterator always makes
/// progress.
pub fn parallel_scan_stream<T, U, F>(
    input: &[T],
    batch_rows: usize,
    worker: F,
) -> ScanBatches<'_, T, U, F>
where
    F: Fn(&[T]) -> Vec<U>,
{
    ScanBatches {
        input,
        cursor: 0,
        batch_rows: batch_rows.max(1),
        worker,
        _marker: std::marker::PhantomData,
    }
}

/// Per-row flattening helper over [`parallel_scan_stream`]. Yields
/// one `U` at a time — the natural shape for a record-at-a-time
/// streaming driver — while keeping the same lazy, bounded-memory
/// pull semantics (at most one batch is materialised at a time).
pub fn parallel_scan_rows<'a, T, U, F>(
    input: &'a [T],
    batch_rows: usize,
    worker: F,
) -> impl Iterator<Item = U> + 'a
where
    T: 'a,
    U: 'a,
    F: Fn(&[T]) -> Vec<U> + 'a,
{
    parallel_scan_stream(input, batch_rows, worker).flat_map(|batch| batch.into_iter())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copy_worker(chunk: &[u64]) -> Vec<u64> {
        chunk.to_vec()
    }

    #[test]
    fn scan_stream_yields_batches_in_order_and_matches_eager_collect() {
        let input: Vec<u64> = (0..1000).collect();
        let eager = parallel_scan(&input, default_parallelism(), copy_worker);
        let streamed: Vec<u64> = parallel_scan_rows(&input, 64, copy_worker).collect();
        assert_eq!(eager, streamed);
        assert_eq!(streamed, input);
    }

    #[test]
    fn scan_stream_applies_filter_worker_with_parity() {
        let input: Vec<u64> = (0..500).collect();
        let even =
            |chunk: &[u64]| -> Vec<u64> { chunk.iter().copied().filter(|n| n % 2 == 0).collect() };
        let eager = parallel_scan(&input, default_parallelism(), even);
        let streamed: Vec<u64> = parallel_scan_rows(&input, 16, even).collect();
        assert_eq!(eager, streamed);
        assert!(streamed.iter().all(|n| n % 2 == 0));
    }

    #[test]
    fn scan_stream_batch_rows_zero_is_clamped_to_one() {
        let input: Vec<u64> = (0..5).collect();
        let batches: Vec<Vec<u64>> = parallel_scan_stream(&input, 0, copy_worker).collect();
        assert_eq!(batches.len(), 5, "batch_rows 0 must clamp to 1 row/batch");
        assert_eq!(batches.concat(), input);
    }

    #[test]
    fn scan_stream_materialises_at_most_one_batch_at_a_time() {
        let input: Vec<u64> = (0..10_000).collect();
        const BATCH: usize = 128;
        let bounded = |chunk: &[u64]| -> Vec<u64> {
            assert!(
                chunk.len() <= BATCH,
                "worker saw {} rows, exceeding batch cap {BATCH}",
                chunk.len()
            );
            chunk.to_vec()
        };
        let total: usize = parallel_scan_rows(&input, BATCH, bounded).count();
        assert_eq!(total, input.len());
    }

    #[test]
    fn morsel_parallel_scan_preserves_exact_order_and_zero_copy_on_large_input() {
        // Non-Clone row struct proves zero-copy borrowed `&[T]` morsel slicing!
        struct NonCloneRow {
            id: u64,
            keep: bool,
        }
        let input: Vec<NonCloneRow> = (0..25_000)
            .map(|id| NonCloneRow {
                id,
                keep: id % 3 == 0,
            })
            .collect();
        let expected: Vec<u64> = input.iter().filter(|r| r.keep).map(|r| r.id).collect();
        let par = morsel_parallel_scan(
            &input,
            MorselExecutionPlan::new(8, 2_048, 8_192),
            |morsel| morsel.iter().filter(|r| r.keep).map(|r| r.id).collect(),
        );
        assert_eq!(par, expected);

        let count = parallel_count(&input, 8, |morsel| {
            morsel.iter().filter(|r| r.keep).count() as u64
        });
        assert_eq!(count, expected.len() as u64);
    }

    #[test]
    fn morsel_parallel_fold_matches_single_threaded_sum_and_group_counts() {
        let input: Vec<u64> = (0..32_768).collect();
        let seq = morsel_parallel_fold(
            &input,
            MorselExecutionPlan::single_threaded(),
            || [0u64; 8],
            |buckets, morsel| {
                for &v in morsel {
                    buckets[(v % 8) as usize] += v;
                }
            },
            |mut a, b| {
                for i in 0..8 {
                    a[i] += b[i];
                }
                a
            },
        );
        let par = morsel_parallel_fold(
            &input,
            MorselExecutionPlan::new(8, 2_048, 8_192),
            || [0u64; 8],
            |buckets, morsel| {
                for &v in morsel {
                    buckets[(v % 8) as usize] += v;
                }
            },
            |mut a, b| {
                for i in 0..8 {
                    a[i] += b[i];
                }
                a
            },
        );
        assert_eq!(seq, par);
    }
}
