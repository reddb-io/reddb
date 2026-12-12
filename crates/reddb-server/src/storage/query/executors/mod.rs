//! Query executors for aggregation, joins, set ops, subqueries, windows, and CTE inlining.

pub mod agg_spill;
pub mod bitmap_scan;
pub mod cte;
pub mod parallel_scan;

// Native public paths alias the same portable modules and types (ADR 0077).
pub(crate) use reddb_engine::query::executors::value_compare;
pub use reddb_engine::query::executors::{aggregation, join, set_ops, subquery, window};

pub use aggregation::{
    create_aggregator, execute_group_by, execute_having, AggregationDef, Aggregator, AvgAggregator,
    CountAggregator, CountDistinctAggregator, GroupConcatAggregator, MaxAggregator, MinAggregator,
    PercentileAggregator, SampleAggregator, StdDevAggregator, SumAggregator, VarianceAggregator,
};
pub use cte::inline_ctes;
pub use join::{
    choose_strategy, execute_join, hash_join, merge_join, nested_loop_join, JoinCondition,
    JoinStats, JoinStrategy, JoinType,
};
pub use set_ops::{execute_set_op, set_except, set_intersect, set_union, SetOpStats, SetOpType};
pub use subquery::{
    bind_outer_refs, detect_correlation, CompareOp, SubqueryCache, SubqueryDef, SubqueryExecutor,
    SubqueryType, ValueHash,
};
pub use window::{
    FrameBound, FrameExclude, FrameSpec, FrameType, NullsOrder, SortDirection, WindowDef,
    WindowExecutor, WindowFunc, WindowFuncType, WindowOrderBy,
};
