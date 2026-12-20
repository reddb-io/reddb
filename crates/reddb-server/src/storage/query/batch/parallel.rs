//! Morsel-driven parallel reductions and vectorized HTAP aggregations over
//! columnar batches (`M-14` Pillar 5 / `B-14`).
//!
//! Inspired by Umbra / DuckDB morsel-driven parallelism:
//!
//! - Input [`ColumnBatch`]es (one large batch or many frozen segments) are
//!   partitioned into fixed L2-cache-resident morsels (`2,048–4,096` rows,
//!   zero-copy [`MorselSlice`] descriptors).
//! - Worker threads (`1..=32`, sized from [`AutoTuningPlan::effective_htap_workers`])
//!   dynamically pull morsels via a lock-free `AtomicUsize` cursor inside
//!   `std::thread::scope`, accumulating into strictly thread-local `IndexMap`
//!   partial states (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, and `GROUP BY`) with
//!   **zero shared lock contention** during scan/filter/aggregate, followed by
//!   one deterministic final merge.
//! - **Stress-First Governor Coupling (`M-12`):** under
//!   [`HardwareGreedMode::Yielding`] or small scans (`< 8,192` rows), execution
//!   stays strictly single-threaded (`workers = 1`) on the calling thread so
//!   OLTP p99 latency is never disturbed by background analytics.

use std::sync::atomic::{AtomicUsize, Ordering};

use indexmap::IndexMap;

use super::column_batch::ColumnBatch;
use super::operators::aggregate::{
    aggregate_morsel_into, finalize_group_map, AggregateRow, AggregateSpec, GroupKeyPart,
    PartialAggregateState,
};
use super::operators::filter::{evaluate_predicate_range, Predicate};
use super::simd::sum_f64;
use crate::utils::hardware_envelope::{
    AutoTuningPlan, MorselExecutionPlan, HTAP_DEFAULT_MORSEL_ROWS, HTAP_MAX_PARALLEL_WORKERS,
    HTAP_MIN_PARALLEL_ROWS,
};
use crate::utils::hardware_governor::HardwareGreedMode;

const DEFAULT_MIN_PARALLEL_SUM_LEN: usize = 4096;

/// Zero-copy descriptor referencing one L2-resident morsel inside a batch list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MorselSlice {
    pub batch_idx: usize,
    pub start_row: usize,
    pub end_row: usize,
}

impl MorselSlice {
    #[inline]
    pub const fn len(&self) -> usize {
        self.end_row.saturating_sub(self.start_row)
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Execution telemetry returned by [`morsel_parallel_aggregate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MorselAggregateStats {
    pub total_rows: usize,
    pub morsels_processed: usize,
    pub workers_used: usize,
    pub fell_back_single_threaded: bool,
}

/// Resolve host/container cgroup-aware default HTAP worker count (`1..=32`).
pub fn default_htap_workers() -> usize {
    let (vcpus, _, _) = crate::utils::cgroup_cpu::resolve_effective_vcpus();
    (vcpus.floor() as usize).clamp(1, HTAP_MAX_PARALLEL_WORKERS)
}

/// Partition `batches` into zero-copy L2-resident morsel descriptors of at most
/// `morsel_rows` rows each.
pub fn build_morsel_slices(batches: &[ColumnBatch], morsel_rows: usize) -> Vec<MorselSlice> {
    let step = morsel_rows.max(1);
    let total_morsels: usize = batches.iter().map(|b| b.len().div_ceil(step)).sum();
    let mut morsels = Vec::with_capacity(total_morsels);
    for (batch_idx, batch) in batches.iter().enumerate() {
        let len = batch.len();
        let mut start = 0usize;
        while start < len {
            let end = (start + step).min(len);
            morsels.push(MorselSlice {
                batch_idx,
                start_row: start,
                end_row: end,
            });
            start = end;
        }
    }
    morsels
}

/// Parallel reduction for `sum_f64`. Falls back to single-threaded
/// SIMD under `DEFAULT_MIN_PARALLEL_SUM_LEN`.
pub fn parallel_sum_f64(data: &[f64]) -> f64 {
    parallel_sum_f64_with(data, DEFAULT_MIN_PARALLEL_SUM_LEN)
}

/// Parallel reduction for `sum_f64` using morsel-stealing scoped threads
/// bounded to cgroup-aware `effective_vcpus` (`1..=32`). Falls back to inline
/// SIMD under `min_parallel_len` or on `wasm32`.
pub fn parallel_sum_f64_with(data: &[f64], min_parallel_len: usize) -> f64 {
    let workers = default_htap_workers();
    if cfg!(target_family = "wasm") || workers <= 1 || data.len() < min_parallel_len {
        return sum_f64(data);
    }

    #[cfg(not(target_family = "wasm"))]
    {
        let morsel_len = HTAP_DEFAULT_MORSEL_ROWS.max(1024);
        let morsel_count = data.len().div_ceil(morsel_len);
        if morsel_count <= 1 {
            return sum_f64(data);
        }
        let active_workers = workers.min(morsel_count);
        let cursor = AtomicUsize::new(0);
        let partials: Vec<f64> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(active_workers);
            for _ in 0..active_workers {
                let cursor_ref = &cursor;
                handles.push(scope.spawn(move || {
                    let mut local = 0.0f64;
                    loop {
                        let idx = cursor_ref.fetch_add(1, Ordering::Relaxed);
                        if idx >= morsel_count {
                            break;
                        }
                        let start = idx * morsel_len;
                        let end = (start + morsel_len).min(data.len());
                        local += sum_f64(&data[start..end]);
                    }
                    local
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().expect("morsel sum worker panicked"))
                .collect()
        });
        partials.into_iter().sum()
    }

    #[cfg(target_family = "wasm")]
    {
        sum_f64(data)
    }
}

/// Merge worker-local partial group maps into one combined map without
/// finalizing intermediate `AVG` values.
pub fn merge_partial_group_maps(
    partials: Vec<IndexMap<Vec<GroupKeyPart>, Vec<PartialAggregateState>>>,
) -> IndexMap<Vec<GroupKeyPart>, Vec<PartialAggregateState>> {
    let mut iter = partials.into_iter().filter(|m| !m.is_empty());
    let Some(mut combined) = iter.next() else {
        return IndexMap::new();
    };
    for partial in iter {
        for (key, accs) in partial {
            match combined.get_mut(&key) {
                Some(existing) => {
                    for (dst, src) in existing.iter_mut().zip(accs.iter()) {
                        dst.merge(src);
                    }
                }
                None => {
                    combined.insert(key, accs);
                }
            }
        }
    }
    combined
}

/// Execute one morsel slice against optional `WHERE` predicate and optional
/// MVCC visibility mask, folding directly into the caller's thread-local
/// `groups` map with zero batch copying.
#[inline]
fn process_morsel(
    batches: &[ColumnBatch],
    morsel: MorselSlice,
    group_columns: &[usize],
    specs: &[AggregateSpec],
    predicate: Option<&Predicate>,
    mvcc_visibility: Option<&[&[bool]]>,
    groups: &mut IndexMap<Vec<GroupKeyPart>, Vec<PartialAggregateState>>,
) {
    let batch = &batches[morsel.batch_idx];
    let range = morsel.start_row..morsel.end_row;
    let vis_slice = mvcc_visibility
        .and_then(|slices| slices.get(morsel.batch_idx))
        .and_then(|slice| slice.get(morsel.start_row..morsel.end_row));

    match (predicate, vis_slice) {
        (Some(pred), Some(vis)) => {
            let mut mask = evaluate_predicate_range(batch, range.clone(), pred);
            for (keep, &visible) in mask.iter_mut().zip(vis.iter()) {
                *keep = *keep && visible;
            }
            aggregate_morsel_into(batch, range, Some(&mask), group_columns, specs, groups);
        }
        (Some(pred), None) => {
            let mask = evaluate_predicate_range(batch, range.clone(), pred);
            aggregate_morsel_into(batch, range, Some(&mask), group_columns, specs, groups);
        }
        (None, Some(vis)) => {
            aggregate_morsel_into(batch, range, Some(vis), group_columns, specs, groups);
        }
        (None, None) => {
            aggregate_morsel_into(batch, range, None, group_columns, specs, groups);
        }
    }
}

/// Umbra/DuckDB-style morsel-driven parallel vectorized aggregation over one
/// or more [`ColumnBatch`]es with optional `WHERE` predicate and MVCC
/// visibility masks.
///
/// - Partitions input rows into fixed `plan.morsel_rows` (`2,048–4,096`)
///   L2-resident morsels.
/// - Runs strictly single-threaded when `total_rows < plan.min_parallel_rows`,
///   `plan.workers <= 1`, `morsels.len() <= 1`, or on `wasm32`.
/// - Otherwise fans out across `plan.workers.min(morsels.len())` scoped
///   threads using an `AtomicUsize` work-stealing cursor, building completely
///   thread-local partial hash maps and merging once at completion.
pub fn morsel_parallel_aggregate(
    batches: &[ColumnBatch],
    group_columns: &[usize],
    specs: &[AggregateSpec],
    predicate: Option<&Predicate>,
    mvcc_visibility: Option<&[&[bool]]>,
    plan: MorselExecutionPlan,
) -> (Vec<AggregateRow>, MorselAggregateStats) {
    let total_rows: usize = batches.iter().map(ColumnBatch::len).sum();
    if total_rows == 0 {
        return (
            Vec::new(),
            MorselAggregateStats {
                total_rows: 0,
                morsels_processed: 0,
                workers_used: 1,
                fell_back_single_threaded: true,
            },
        );
    }

    let morsels = build_morsel_slices(batches, plan.morsel_rows);
    let morsel_count = morsels.len();

    if cfg!(target_family = "wasm") || !plan.should_parallelize(total_rows) || morsel_count <= 1 {
        let mut local: IndexMap<Vec<GroupKeyPart>, Vec<PartialAggregateState>> = IndexMap::new();
        for morsel in &morsels {
            process_morsel(
                batches,
                *morsel,
                group_columns,
                specs,
                predicate,
                mvcc_visibility,
                &mut local,
            );
        }
        return (
            finalize_group_map(local, specs),
            MorselAggregateStats {
                total_rows,
                morsels_processed: morsel_count,
                workers_used: 1,
                fell_back_single_threaded: true,
            },
        );
    }

    #[cfg(not(target_family = "wasm"))]
    {
        let active_workers = plan.workers.min(morsel_count).max(1);
        let cursor = AtomicUsize::new(0);
        let partials: Vec<IndexMap<Vec<GroupKeyPart>, Vec<PartialAggregateState>>> =
            std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(active_workers);
                for _ in 0..active_workers {
                    let cursor_ref = &cursor;
                    let morsels_ref = &morsels;
                    handles.push(scope.spawn(move || {
                        let mut local: IndexMap<Vec<GroupKeyPart>, Vec<PartialAggregateState>> =
                            IndexMap::new();
                        loop {
                            let idx = cursor_ref.fetch_add(1, Ordering::Relaxed);
                            if idx >= morsels_ref.len() {
                                break;
                            }
                            process_morsel(
                                batches,
                                morsels_ref[idx],
                                group_columns,
                                specs,
                                predicate,
                                mvcc_visibility,
                                &mut local,
                            );
                        }
                        local
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| h.join().expect("morsel aggregate worker panicked"))
                    .collect()
            });

        let merged = merge_partial_group_maps(partials);
        (
            finalize_group_map(merged, specs),
            MorselAggregateStats {
                total_rows,
                morsels_processed: morsel_count,
                workers_used: active_workers,
                fell_back_single_threaded: false,
            },
        )
    }

    #[cfg(target_family = "wasm")]
    {
        unreachable!("wasm branch returns above")
    }
}

/// Convenience entrypoint coupling [`morsel_parallel_aggregate`] directly to
/// [`AutoTuningPlan`] and live [`HardwareGreedMode`] (`M-12` stress-first
/// governor: automatically drops to `workers = 1` under `Yielding` or
/// `< 8,192` rows, and scales smoothly across `effective_vcpus` up to 32
/// under `Balanced`/`Greedy`).
pub fn morsel_parallel_aggregate_with_tuning(
    batches: &[ColumnBatch],
    group_columns: &[usize],
    specs: &[AggregateSpec],
    predicate: Option<&Predicate>,
    mvcc_visibility: Option<&[&[bool]]>,
    tuning: &AutoTuningPlan,
    mode: HardwareGreedMode,
) -> (Vec<AggregateRow>, MorselAggregateStats) {
    let total_rows: usize = batches.iter().map(ColumnBatch::len).sum();
    let plan = tuning.morsel_execution_plan(total_rows, mode);
    morsel_parallel_aggregate(
        batches,
        group_columns,
        specs,
        predicate,
        mvcc_visibility,
        plan,
    )
}

/// Parallel aggregate over one or more [`ColumnBatch`]es using morsel-driven
/// execution sized from container/host `effective_vcpus` (`1..=32`).
///
/// Small inputs (`< 8,192` rows) run inline on the calling thread; larger
/// single-batch or multi-batch inputs automatically fan out across L2-resident
/// `2,048`-row morsels with exact partial-state merging (no intermediate `AVG`
/// rounding drift).
pub fn parallel_aggregate(
    batches: &[ColumnBatch],
    group_columns: &[usize],
    specs: &[AggregateSpec],
) -> Vec<AggregateRow> {
    let plan = MorselExecutionPlan::new(
        default_htap_workers(),
        HTAP_DEFAULT_MORSEL_ROWS,
        HTAP_MIN_PARALLEL_ROWS,
    );
    let (rows, _stats) = morsel_parallel_aggregate(batches, group_columns, specs, None, None, plan);
    rows
}

#[cfg(test)]
mod tests {
    use super::super::column_batch::{ColumnKind, ColumnVector, Field, Schema};
    use super::super::operators::aggregate::{batch_aggregate, AggregateOp};
    use super::super::operators::filter::Literal;
    use super::super::simd::sum_f64_scalar;
    use super::*;
    use crate::storage::memory_budget::{MemoryBudget, MemoryBudgetSource};
    use crate::storage::profile::DeployProfile;
    use crate::utils::cgroup_cpu::CpuQuotaSource;
    use crate::utils::hardware_envelope::{HardwareEnvelope, StorageHardwareProbe, StorageTier};
    use reddb_file::fs_probe::FsProfile;
    use std::sync::Arc;

    fn synthetic_sum_sample() -> Vec<f64> {
        (0..10_000).map(|i| i as f64 * 0.25).collect()
    }

    #[test]
    fn parallel_sum_matches_scalar_on_large_input() {
        let data = synthetic_sum_sample();
        let expected = sum_f64_scalar(&data);
        let actual = parallel_sum_f64(&data);
        assert!((expected - actual).abs() < 1e-4);
    }

    #[test]
    fn parallel_sum_falls_back_under_threshold() {
        let data = vec![1.0; 100];
        let actual = parallel_sum_f64(&data);
        assert!((actual - 100.0).abs() < 1e-9);
    }

    fn batch_with_regions() -> ColumnBatch {
        let schema = Arc::new(Schema::new(vec![
            Field {
                name: "region".into(),
                kind: ColumnKind::Text,
                nullable: false,
            },
            Field {
                name: "v".into(),
                kind: ColumnKind::Float64,
                nullable: false,
            },
        ]));
        ColumnBatch::new(
            schema,
            vec![
                ColumnVector::Text {
                    data: vec!["a".into(), "a".into(), "b".into(), "b".into(), "a".into()],
                    validity: None,
                },
                ColumnVector::Float64 {
                    data: vec![1.0, 2.0, 10.0, 20.0, 3.0],
                    validity: None,
                },
            ],
        )
    }

    fn large_htap_batch(rows: usize) -> ColumnBatch {
        let schema = Arc::new(Schema::new(vec![
            Field {
                name: "region".into(),
                kind: ColumnKind::Text,
                nullable: true,
            },
            Field {
                name: "tier".into(),
                kind: ColumnKind::Int64,
                nullable: false,
            },
            Field {
                name: "amount_int".into(),
                kind: ColumnKind::Int64,
                nullable: true,
            },
            Field {
                name: "amount_f64".into(),
                kind: ColumnKind::Float64,
                nullable: true,
            },
        ]));
        let regions_pool = ["us", "eu", "ap", "sa", "af", "me", "oc", "ca"];
        let mut region_data = Vec::with_capacity(rows);
        let mut region_valid = Vec::with_capacity(rows);
        let mut tier_data = Vec::with_capacity(rows);
        let mut int_data = Vec::with_capacity(rows);
        let mut int_valid = Vec::with_capacity(rows);
        let mut f64_data = Vec::with_capacity(rows);
        let mut f64_valid = Vec::with_capacity(rows);

        for i in 0..rows {
            // 1 in 17 rows has NULL region key to test NULL-group parity.
            if i % 17 == 0 {
                region_data.push(String::new());
                region_valid.push(false);
            } else {
                // Zipf-like skew: "us" appears much more frequently than others.
                let idx = if i % 3 == 0 {
                    0
                } else {
                    (i.wrapping_mul(2654435761) >> 24) % regions_pool.len()
                };
                region_data.push(regions_pool[idx].to_string());
                region_valid.push(true);
            }
            let tier = (i % 5) as i64;
            tier_data.push(tier);

            // Group (NULL, tier=0) has all-NULL amount values to test all-NULL groups!
            let force_null = (i % 17 == 0 && tier == 0) || (i % 13 == 0);
            if force_null {
                int_data.push(0);
                int_valid.push(false);
                f64_data.push(0.0);
                f64_valid.push(false);
            } else {
                let signed = (i as i64 % 200) - 75;
                int_data.push(signed);
                int_valid.push(true);
                // Dyadic floats (multiples of 0.25) ensure exact bit-level representation.
                f64_data.push((signed as f64) * 0.25);
                f64_valid.push(true);
            }
        }

        ColumnBatch::new(
            schema,
            vec![
                ColumnVector::Text {
                    data: region_data,
                    validity: Some(region_valid),
                },
                ColumnVector::Int64 {
                    data: tier_data,
                    validity: None,
                },
                ColumnVector::Int64 {
                    data: int_data,
                    validity: Some(int_valid),
                },
                ColumnVector::Float64 {
                    data: f64_data,
                    validity: Some(f64_valid),
                },
            ],
        )
    }

    fn assert_rows_bit_identical(expected: &[AggregateRow], actual: &[AggregateRow]) {
        assert_eq!(expected.len(), actual.len(), "group count mismatch");
        for (e, a) in expected.iter().zip(actual.iter()) {
            assert_eq!(e.key, a.key, "group key mismatch");
            assert_eq!(e.results.len(), a.results.len(), "result arity mismatch");
            for (er, ar) in e.results.iter().zip(a.results.iter()) {
                assert_eq!(er.op, ar.op);
                assert_eq!(er.column, ar.column);
                assert_eq!(er.count, ar.count, "count mismatch for key {:?}", e.key);
                assert_eq!(
                    er.value.to_bits(),
                    ar.value.to_bits(),
                    "bit-identical mismatch for key {:?} op {:?}: expected {} vs actual {}",
                    e.key,
                    er.op,
                    er.value,
                    ar.value
                );
            }
        }
    }

    #[test]
    fn parallel_aggregate_merges_partials_correctly() {
        let b1 = batch_with_regions();
        let b2 = batch_with_regions();
        let out = parallel_aggregate(
            &[b1, b2],
            &[0],
            &[AggregateSpec {
                column: 1,
                op: AggregateOp::Sum,
            }],
        );
        assert_eq!(out.len(), 2);
        let a = out
            .iter()
            .find(|r| r.key[0] == GroupKeyPart::Text("a".into()))
            .unwrap();
        let b = out
            .iter()
            .find(|r| r.key[0] == GroupKeyPart::Text("b".into()))
            .unwrap();
        assert!((a.results[0].value - 12.0).abs() < 1e-9);
        assert!((b.results[0].value - 60.0).abs() < 1e-9);
    }

    #[test]
    fn parallel_aggregate_handles_avg_via_partial_reconstruction() {
        let b1 = batch_with_regions();
        let b2 = batch_with_regions();
        let out = parallel_aggregate(
            &[b1, b2],
            &[0],
            &[AggregateSpec {
                column: 1,
                op: AggregateOp::Avg,
            }],
        );
        let a = out
            .iter()
            .find(|r| r.key[0] == GroupKeyPart::Text("a".into()))
            .unwrap();
        assert!((a.results[0].value - 2.0).abs() < 1e-9);
    }

    #[test]
    fn parallel_aggregate_count_across_batches() {
        let batches: Vec<ColumnBatch> = (0..4).map(|_| batch_with_regions()).collect();
        let out = parallel_aggregate(
            &batches,
            &[],
            &[AggregateSpec {
                column: 0,
                op: AggregateOp::Count,
            }],
        );
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].results[0].value, 20.0);
    }

    #[test]
    fn parallel_aggregate_empty_input_is_empty_output() {
        let out = parallel_aggregate(
            &[],
            &[],
            &[AggregateSpec {
                column: 0,
                op: AggregateOp::Count,
            }],
        );
        assert!(out.is_empty());
    }

    #[test]
    fn morsel_parallel_is_bit_identical_to_single_threaded_across_all_ops_and_nulls() {
        let batch = large_htap_batch(32_768);
        let specs = vec![
            AggregateSpec {
                column: 0,
                op: AggregateOp::Count,
            },
            AggregateSpec {
                column: 2,
                op: AggregateOp::Sum,
            },
            AggregateSpec {
                column: 2,
                op: AggregateOp::Avg,
            },
            AggregateSpec {
                column: 2,
                op: AggregateOp::Min,
            },
            AggregateSpec {
                column: 2,
                op: AggregateOp::Max,
            },
            AggregateSpec {
                column: 3,
                op: AggregateOp::Sum,
            },
            AggregateSpec {
                column: 3,
                op: AggregateOp::Avg,
            },
            AggregateSpec {
                column: 3,
                op: AggregateOp::Min,
            },
            AggregateSpec {
                column: 3,
                op: AggregateOp::Max,
            },
        ];

        // Baseline: single-threaded batch_aggregate on the full batch.
        let baseline = batch_aggregate(&batch, &[0, 1], &specs);

        // Verify exact parity across workers = 1, 2, 4, 8 and morsel sizes 2048 & 4096.
        for &(workers, morsel_rows) in &[(1, 2048), (2, 2048), (4, 2048), (8, 4096)] {
            let plan = MorselExecutionPlan::new(workers, morsel_rows, HTAP_MIN_PARALLEL_ROWS);
            let (rows, stats) = morsel_parallel_aggregate(
                std::slice::from_ref(&batch),
                &[0, 1],
                &specs,
                None,
                None,
                plan,
            );
            assert_rows_bit_identical(&baseline, &rows);
            assert_eq!(stats.total_rows, 32_768);
            assert_eq!(stats.morsels_processed, 32_768usize.div_ceil(morsel_rows));
            if workers > 1 {
                assert_eq!(stats.workers_used, workers);
                assert!(!stats.fell_back_single_threaded);
            } else {
                assert_eq!(stats.workers_used, 1);
                assert!(stats.fell_back_single_threaded);
            }
        }

        // Also check un-grouped scalar aggregate across all ops.
        let scalar_base = batch_aggregate(&batch, &[], &specs);
        let (scalar_par, _) = morsel_parallel_aggregate(
            std::slice::from_ref(&batch),
            &[],
            &specs,
            None,
            None,
            MorselExecutionPlan::new(4, 2048, HTAP_MIN_PARALLEL_ROWS),
        );
        assert_rows_bit_identical(&scalar_base, &scalar_par);
    }

    #[test]
    fn morsel_parallel_matches_single_threaded_with_where_filter_and_mvcc_visibility() {
        let b1 = large_htap_batch(12_000);
        let b2 = large_htap_batch(12_000);
        let vis1: Vec<bool> = (0..12_000).map(|i| i % 5 != 0).collect();
        let vis2: Vec<bool> = (0..12_000).map(|i| i % 7 != 0).collect();
        let vis_slices: [&[bool]; 2] = [&vis1, &vis2];

        let pred = Predicate::And(vec![
            Predicate::GtEq {
                column: 1,
                value: Literal::Int64(1),
            },
            Predicate::Lt {
                column: 2,
                value: Literal::Int64(80),
            },
        ]);
        let specs = vec![
            AggregateSpec {
                column: 0,
                op: AggregateOp::Count,
            },
            AggregateSpec {
                column: 2,
                op: AggregateOp::Sum,
            },
            AggregateSpec {
                column: 2,
                op: AggregateOp::Min,
            },
            AggregateSpec {
                column: 2,
                op: AggregateOp::Max,
            },
            AggregateSpec {
                column: 3,
                op: AggregateOp::Avg,
            },
        ];

        let batches = [b1, b2];
        let (seq_rows, seq_stats) = morsel_parallel_aggregate(
            &batches,
            &[0],
            &specs,
            Some(&pred),
            Some(&vis_slices),
            MorselExecutionPlan::single_threaded(),
        );
        assert!(seq_stats.fell_back_single_threaded);

        let (par_rows, par_stats) = morsel_parallel_aggregate(
            &batches,
            &[0],
            &specs,
            Some(&pred),
            Some(&vis_slices),
            MorselExecutionPlan::new(8, 2048, HTAP_MIN_PARALLEL_ROWS),
        );
        assert!(!par_stats.fell_back_single_threaded);
        assert_eq!(par_stats.workers_used, 8);
        assert_rows_bit_identical(&seq_rows, &par_rows);

        // Filter eliminating 100% of rows yields an empty result set on both paths.
        let empty_pred = Predicate::Gt {
            column: 1,
            value: Literal::Int64(999),
        };
        let (empty_par, _) = morsel_parallel_aggregate(
            &batches,
            &[0],
            &specs,
            Some(&empty_pred),
            Some(&vis_slices),
            MorselExecutionPlan::new(4, 2048, HTAP_MIN_PARALLEL_ROWS),
        );
        assert!(empty_par.is_empty());
    }

    #[test]
    fn morsel_tuning_coupling_yields_under_contention_and_small_scans() {
        let storage = StorageHardwareProbe {
            fs: FsProfile::from_linux_magic(0xEF53, 4096),
            tier: StorageTier::Nvme,
            baseline_fsync_us: 200,
            hw_queues: 16,
            available_disk_bytes: 200 * (1u64 << 30),
        };
        let env = HardwareEnvelope::from_parts(
            8.0,
            CpuQuotaSource::Host,
            8,
            MemoryBudget {
                resolved_bytes: 16 * (1u64 << 30),
                source: MemoryBudgetSource::CgroupV2,
            },
            storage,
        );
        let plan = env.derive_tuning_plan(DeployProfile::Cluster);
        let specs = [AggregateSpec {
            column: 2,
            op: AggregateOp::Sum,
        }];

        // Small scan (< 8,192 rows) stays single-threaded even under Greedy.
        let small = large_htap_batch(4_096);
        let (_, small_stats) = morsel_parallel_aggregate_with_tuning(
            std::slice::from_ref(&small),
            &[0],
            &specs,
            None,
            None,
            &plan,
            HardwareGreedMode::Greedy,
        );
        assert!(small_stats.fell_back_single_threaded);
        assert_eq!(small_stats.workers_used, 1);

        // Large scan under Yielding stays strictly single-threaded to protect OLTP p99.
        let large = large_htap_batch(32_768);
        let (yield_rows, yield_stats) = morsel_parallel_aggregate_with_tuning(
            std::slice::from_ref(&large),
            &[0],
            &specs,
            None,
            None,
            &plan,
            HardwareGreedMode::Yielding,
        );
        assert!(yield_stats.fell_back_single_threaded);
        assert_eq!(yield_stats.workers_used, 1);

        // Same large scan under Greedy unlocks all 8 vCPUs with bit-identical results.
        let (greedy_rows, greedy_stats) = morsel_parallel_aggregate_with_tuning(
            std::slice::from_ref(&large),
            &[0],
            &specs,
            None,
            None,
            &plan,
            HardwareGreedMode::Greedy,
        );
        assert!(!greedy_stats.fell_back_single_threaded);
        assert_eq!(greedy_stats.workers_used, 8);
        assert_rows_bit_identical(&yield_rows, &greedy_rows);
    }
}
