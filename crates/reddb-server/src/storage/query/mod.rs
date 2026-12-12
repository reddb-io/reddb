//! Query Engine for RedDB
//!
//! Provides query execution, filtering, sorting, planning, and batch operators
//! for the RedDB storage engine.

pub mod analyze_cmd;
pub mod batch;
pub mod engine;
pub mod executors;
pub mod planner;
#[cfg(test)]
pub(crate) mod test_support;
pub mod unified;
pub mod user_params;
pub(crate) mod value_compare;

// Native public paths alias the same portable modules and types (ADR 0077).
pub use reddb_engine::query::{evaluator, executor, filter, filter_compiled, sort};

pub use engine::{
    Binding, BindingBuilder, BindingIterator, QueryIter, QueryIterBase, QueryIterFilter,
    QueryIterJoin, QueryIterProject, QueryIterSlice, QueryIterSort, QueryIterUnion, Var,
};
pub use executor::{QueryExecutor, QueryPlan, QueryResult};
pub use filter::{Filter, FilterOp, Predicate};
pub use planner::{
    CacheStats, CachedPlan, CardinalityEstimate, CostEstimator, PlanCache, PlanCost,
    QueryPlan as PlannerQueryPlan, QueryPlanner,
};
pub use reddb_types::{SqlTypeName, TypeModifier};
pub use sort::{Direction, NullsOrder, OrderBy, QueryLimits, SortKey};
pub use unified::{
    ExecutionError, GraphPath, MatchedEdge, MatchedNode, QueryStats, UnifiedExecutor,
    UnifiedRecord, UnifiedResult,
};

/// Returns true when the table source should be interpreted as the universal entity
/// space (table, document, graph, vector mixed mode).
pub use reddb_engine::query::runtime::is_universal_entity_source;
