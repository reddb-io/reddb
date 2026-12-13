//! Minimal AST consumed by [`super::AggregateQueryPlanner`].
//!
//! Intentionally narrow: the planner only handles the subset of
//! aggregate queries described in the module header. The wider SQL
//! AST lives in [`reddb_rql::ast`]; the dispatch site
//! lowers the relevant subset into this shape and falls back to the
//! legacy path otherwise.

/// Supported aggregate operations.
///
/// `STDDEV`, `PERCENTILE`, `GROUP_CONCAT`, etc. are deliberately
/// absent — see the module header. Adding a variant here also
/// requires a matching `Accumulator` arm in
/// `accumulator.rs::Accumulator::accumulate` and `finalize`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateOp {
    /// `COUNT(*)` — counts every row that reaches the accumulator
    /// (NULL or not).
    CountStar,
    /// `COUNT(col)` — counts rows where the input is non-NULL.
    CountColumn,
    /// `SUM(col)` over numeric input. NULLs ignored.
    Sum,
    /// `AVG(col)` — internally tracks `(sum, count)`; finalised
    /// at emission. NULL when the group has no numeric input.
    Avg,
    /// `MIN(col)` — running extremum, type-preserving.
    Min,
    /// `MAX(col)` — running extremum, type-preserving.
    Max,
}

/// One aggregate column in the SELECT list.
///
/// `output_name` is the column name the planner stamps onto each
/// result row, so the dispatcher above can match positions back to
/// the user-visible projection list without extra plumbing.
#[derive(Debug, Clone)]
pub struct AggregateExpr {
    pub op: AggregateOp,
    /// Index into [`super::ScanRow::agg_inputs`] for this aggregate.
    /// `CountStar` ignores this — by convention the dispatch layer
    /// stores `0` and never reads the slot.
    pub input_index: usize,
    pub output_name: String,
}

/// AST consumed by the planner.
///
/// Single GROUP BY column, single output row per distinct group.
#[derive(Debug, Clone)]
pub struct AggregateQueryAst {
    pub aggregates: Vec<AggregateExpr>,
}

/// Planning and admission errors. The dispatcher propagates them; a rejected
/// group must not retry through an unbounded fallback.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    /// Aggregate list is empty — at least one expression is required.
    #[error("aggregate plan has no aggregates")]
    NoAggregates,
    /// The next distinct group would exceed the configured output ceiling.
    #[error("aggregate group count {current} exceeds limit {limit}")]
    GroupLimitExceeded { limit: usize, current: usize },
    /// Output name collision (duplicate column name in the AST).
    #[error("duplicate aggregate output name: {0}")]
    DuplicateOutputName(String),
}
