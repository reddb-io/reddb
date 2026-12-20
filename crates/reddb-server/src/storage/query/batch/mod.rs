//! Vectorised columnar execution — a ClickHouse-inspired batch path
//! that runs in parallel to the existing Volcano iterators.
//!
//! The batch path represents in-flight data as [`ColumnBatch`]es of
//! up to `BATCH_SIZE` rows (default 2048). Operators consume and
//! produce batches; SIMD-friendly loops inside each operator can
//! work on one column at a time instead of chasing pointers across
//! rows.
//!
//! ## Invariants
//!
//! * Every column in a batch has `len == batch.len`.
//! * Schema is shared (cheap clone of `Arc<Schema>`).
//! * Batches are immutable after construction — operators produce
//!   fresh batches rather than mutating.
//!
//! The module is self-contained in this sprint: SQL dispatch learns
//! the batch path in a follow-up. Tests cover the operators
//! end-to-end on synthetic data.

pub mod column_batch;
pub mod columnar_scan;
pub mod operators;
pub mod parallel;
pub mod simd;

pub use column_batch::{ColumnBatch, ColumnVector, Schema, ValueRef, BATCH_SIZE};
pub use columnar_scan::{
    column_batch_from_block, column_batch_from_block_lazy, columnar_top_k_blocks,
    morsel_scan_and_aggregate_blocks, ColumnarScanError, LazyScanStats,
};
pub use operators::{
    aggregate_dict_column_into, aggregate_morsel_into, aggregate_morsel_into_with_stats,
    aggregate_selection_into, batch_aggregate, batch_filter, batch_project, batch_top_k_with_zones,
    build_chunk_zone_maps, evaluate_predicate_range, evaluate_selection_vector, finalize_group_map,
    AggregateOp, AggregateResult, AggregateRow, AggregateSpec, ChunkZoneMap, DenseGroupStats,
    DictEncodedColumn, GroupKeyPart, Literal, NullsOrder, PartialAggregateState, Predicate,
    SelectionVector, SortDirection, SortKeySpec, TopKSpec, TopKStats, ZoneBound,
    DENSE_DIRECT_GROUP_MAX_DOMAIN, SOA_L2_CHUNK_ROWS,
};
pub use parallel::{
    build_morsel_slices, default_htap_workers, merge_partial_group_maps, morsel_parallel_aggregate,
    morsel_parallel_aggregate_with_tuning, parallel_aggregate, parallel_sum_f64,
    parallel_sum_f64_with, MorselAggregateStats, MorselSlice,
};
