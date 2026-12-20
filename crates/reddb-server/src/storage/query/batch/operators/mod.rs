//! Columnar operators — filter / project / aggregate over batches.
//!
//! Each operator takes one or more [`ColumnBatch`]es and produces
//! fresh batches. No mutation of input. The inner loops stay as
//! simple as possible so the compiler auto-vectorises them; a
//! future B2 sprint plugs explicit SIMD into the hot loops.
//!
//! The operators are plain functions rather than an `Operator` trait
//! for now — keeps the surface small until there's a real planner
//! call site. The trait can land when B1 + B2 + B5 share a pipeline.

pub mod aggregate;
pub mod filter;
pub mod project;
pub mod top_k;

pub use aggregate::{
    aggregate_dict_column_into, aggregate_morsel_into, aggregate_morsel_into_with_stats,
    aggregate_selection_into, batch_aggregate, finalize_group_map, AggregateOp, AggregateResult,
    AggregateRow, AggregateSpec, DenseGroupStats, DictEncodedColumn, GroupKeyPart,
    PartialAggregateState, DENSE_DIRECT_GROUP_MAX_DOMAIN,
};
pub use filter::{
    batch_filter, evaluate_predicate_range, evaluate_selection_vector, Literal, Predicate,
    SelectionVector,
};
pub use project::batch_project;
pub use top_k::{
    batch_top_k_with_zones, build_chunk_zone_maps, ChunkZoneMap, NullsOrder, SortDirection,
    SortKeySpec, TopKSpec, TopKStats, ZoneBound, SOA_L2_CHUNK_ROWS,
};
