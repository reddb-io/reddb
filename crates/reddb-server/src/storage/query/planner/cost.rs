//! Cost Estimation
//!
//! Cost-based query plan selection with cardinality estimation.
//!
//! # Cost Model
//!
//! - **CPU cost**: Computation overhead
//! - **IO cost**: Disk/memory access
//! - **Network cost**: For distributed queries
//! - **Memory cost**: Working memory required

use std::sync::Arc;

use super::stats_provider::{NullProvider, StatsProvider};
use reddb_rql::ast::{
    CompareOp, FieldRef, Filter as AstFilter, GraphQuery, HybridQuery, JoinQuery, JoinType,
    PathQuery, QueryExpr, TableQuery, VectorQuery,
};
use reddb_types::Value;

pub use reddb_engine::query::logical_plan::CardinalityEstimate;

/// Cost of executing a query plan.
///
/// Mirrors PostgreSQL's `Cost` split: `startup_cost` is the work needed
/// before the **first** row can be produced, `total` is the work to
/// produce the **last** row. Both are reported so plan selection can
/// pick a low-startup plan when a small `LIMIT` is in scope, even if
/// total work is higher.
///
/// See `src/storage/query/planner/README.md` § Invariant 1.
#[derive(Debug, Clone, Default)]
pub struct PlanCost {
    /// CPU computation cost
    pub cpu: f64,
    /// IO access cost
    pub io: f64,
    /// Network transfer cost (for distributed)
    pub network: f64,
    /// Memory requirement
    pub memory: f64,
    /// Cost to produce the **first** row.
    ///
    /// Zero for streaming operators (full scan, index scan, filter over
    /// scan). Equal to `total` for blocking operators (sort, hash join
    /// build side, materialize).
    pub startup_cost: f64,
    /// Cost to produce the **last** row.
    pub total: f64,
}

impl PlanCost {
    /// Create a new cost estimate with `startup_cost = 0` (streaming).
    pub fn new(cpu: f64, io: f64, memory: f64) -> Self {
        let total = cpu + io * 10.0 + memory * 0.1; // IO is expensive
        Self {
            cpu,
            io,
            network: 0.0,
            memory,
            startup_cost: 0.0,
            total,
        }
    }

    /// Create a cost with an explicit `startup_cost`. Use for blocking
    /// operators (sort, hash build) and for index point lookups whose
    /// first-row cost is non-zero.
    pub fn with_startup(cpu: f64, io: f64, memory: f64, startup_cost: f64) -> Self {
        let total = cpu + io * 10.0 + memory * 0.1;
        Self {
            cpu,
            io,
            network: 0.0,
            memory,
            startup_cost: startup_cost.max(0.0),
            total: total.max(startup_cost),
        }
    }

    /// Compose two costs in a **pipelined** fashion: the second operator
    /// consumes the first as a stream.
    ///
    /// Both `startup_cost` and `total` add together. Use for filter
    /// over scan, projection over filter, etc.
    pub fn combine_pipelined(&self, other: &PlanCost) -> PlanCost {
        PlanCost {
            cpu: self.cpu + other.cpu,
            io: self.io + other.io,
            network: self.network + other.network,
            memory: self.memory.max(other.memory),
            startup_cost: self.startup_cost + other.startup_cost,
            total: self.total + other.total,
        }
    }

    /// Compose two costs where `self` must be **fully consumed** before
    /// `blocker` can produce its first row.
    ///
    /// `self.total` flows into `blocker.startup_cost`. Use for sort,
    /// hash build, materialise — anything that has to drain its input
    /// before emitting.
    pub fn combine_blocking(&self, blocker: &PlanCost) -> PlanCost {
        PlanCost {
            cpu: self.cpu + blocker.cpu,
            io: self.io + blocker.io,
            network: self.network + blocker.network,
            memory: self.memory.max(blocker.memory),
            startup_cost: self.total + blocker.startup_cost,
            total: self.total + blocker.total,
        }
    }

    /// Backwards-compatible alias for [`combine_pipelined`].
    ///
    /// New code should prefer `combine_pipelined` / `combine_blocking`
    /// explicitly. This is kept so existing callers compile unchanged.
    pub fn combine(&self, other: &PlanCost) -> PlanCost {
        self.combine_pipelined(other)
    }

    /// Scale cost by a factor (cardinality multiplier, etc.).
    pub fn scale(&self, factor: f64) -> PlanCost {
        PlanCost {
            cpu: self.cpu * factor,
            io: self.io * factor,
            network: self.network * factor,
            memory: self.memory,             // Memory doesn't scale linearly
            startup_cost: self.startup_cost, // startup is per-plan, not per-row
            total: self.total * factor,
        }
    }

    /// Plan-comparison helper. Picks `Less` when `self` should be
    /// preferred over `other`.
    ///
    /// When `limit` is `Some(k)` and `k < 0.1 * cardinality`, the
    /// comparison switches from `total` to `startup_cost` — the client
    /// will only consume a small slice of the result, so we want the
    /// plan that produces the first rows fastest even if the full scan
    /// would be more expensive.
    ///
    /// This mirrors PostgreSQL's `compare_path_costs_fuzzily` logic for
    /// `STARTUP` vs `TOTAL` cost ordering.
    pub fn prefer_over(
        &self,
        other: &PlanCost,
        limit: Option<u64>,
        cardinality: f64,
    ) -> std::cmp::Ordering {
        let use_startup = matches!(limit, Some(k) if (k as f64) < 0.1 * cardinality.max(1.0));
        let (lhs, rhs) = if use_startup {
            (self.startup_cost, other.startup_cost)
        } else {
            (self.total, other.total)
        };
        lhs.partial_cmp(&rhs).unwrap_or(std::cmp::Ordering::Equal)
    }
}

/// Statistics about a table or graph
#[derive(Debug, Clone, Default)]
pub struct TableStats {
    /// Total row count
    pub row_count: u64,
    /// Average row size in bytes
    pub avg_row_size: u32,
    /// Number of pages
    pub page_count: u64,
    /// Column statistics
    pub columns: Vec<ColumnStats>,
}

/// Statistics about a column
#[derive(Debug, Clone, Default)]
pub struct ColumnStats {
    /// Column name
    pub name: String,
    /// Number of distinct values
    pub distinct_count: u64,
    /// Null count
    pub null_count: u64,
    /// Minimum value (if orderable)
    pub min_value: Option<String>,
    /// Maximum value (if orderable)
    pub max_value: Option<String>,
    /// Has index
    pub has_index: bool,
}

/// Cost estimator for query plans
pub struct CostEstimator {
    /// Default table row count estimate
    default_row_count: f64,
    /// Cost per row scan
    row_scan_cost: f64,
    /// Cost per index lookup
    index_lookup_cost: f64,
    /// Cost per hash join probe
    hash_probe_cost: f64,
    /// Cost per nested loop iteration
    nested_loop_cost: f64,
    /// Cost per graph edge traversal
    edge_traversal_cost: f64,
    /// Optional stats provider. When present, `estimate_table_cardinality`
    /// and the selectivity computation use real per-table / per-column
    /// statistics instead of the heuristic constants. `None` preserves the
    /// legacy behaviour so callers can adopt stats incrementally.
    stats: Arc<dyn StatsProvider>,
}

impl CostEstimator {
    /// Create a new cost estimator with default parameters and a
    /// [`NullProvider`] — no real stats, pure heuristic mode.
    pub fn new() -> Self {
        Self {
            default_row_count: 1000.0,
            row_scan_cost: 1.0,
            index_lookup_cost: 0.1,
            hash_probe_cost: 0.5,
            nested_loop_cost: 2.0,
            edge_traversal_cost: 1.5,
            stats: Arc::new(NullProvider),
        }
    }

    /// Create a cost estimator that consults `provider` for real table /
    /// column / index statistics. Any lookups the provider cannot satisfy
    /// fall back to the heuristic path automatically.
    pub fn with_stats(provider: Arc<dyn StatsProvider>) -> Self {
        Self {
            stats: provider,
            ..Self::new()
        }
    }

    /// Swap the stats provider on an existing estimator. Useful for tests
    /// and for planners that build one `CostEstimator` and repoint it at
    /// per-query snapshots.
    pub fn set_stats(&mut self, provider: Arc<dyn StatsProvider>) {
        self.stats = provider;
    }

    /// Estimate cost of a query expression
    pub fn estimate(&self, query: &QueryExpr) -> PlanCost {
        match query {
            QueryExpr::Table(tq) => self.estimate_table(tq),
            QueryExpr::Graph(gq) => self.estimate_graph(gq),
            QueryExpr::Join(jq) => self.estimate_join(jq),
            QueryExpr::Path(pq) => self.estimate_path(pq),
            QueryExpr::Vector(vq) => self.estimate_vector(vq),
            QueryExpr::Hybrid(hq) => self.estimate_hybrid(hq),
            QueryExpr::Explain(explain) => self.estimate(&explain.inner),
            // DML/DDL statements have minimal query cost
            _ => PlanCost::new(1.0, 1.0, 0.0),
        }
    }

    /// Estimate cardinality of a query result
    pub fn estimate_cardinality(&self, query: &QueryExpr) -> CardinalityEstimate {
        match query {
            QueryExpr::Table(tq) => self.estimate_table_cardinality(tq),
            QueryExpr::Graph(gq) => self.estimate_graph_cardinality(gq),
            QueryExpr::Join(jq) => self.estimate_join_cardinality(jq),
            QueryExpr::Path(pq) => self.estimate_path_cardinality(pq),
            QueryExpr::Vector(vq) => self.estimate_vector_cardinality(vq),
            QueryExpr::Hybrid(hq) => self.estimate_hybrid_cardinality(hq),
            QueryExpr::Explain(explain) => self.estimate_cardinality(&explain.inner),
            // DML/DDL/Command statements return affected-row count or nothing
            _ => CardinalityEstimate::new(1.0, 1.0),
        }
    }

    // =========================================================================
    // Table Query Estimation
    // =========================================================================

    fn estimate_table(&self, query: &TableQuery) -> PlanCost {
        let cardinality = self.estimate_table_cardinality(query);

        let cpu = cardinality.rows * self.row_scan_cost;

        // I/O cost: use Mackert-Lohman when we have index stats and a filter
        // column with a known index; otherwise fall back to the naive heuristic.
        let io = self.estimate_table_io(query, cardinality.rows);

        let memory = cardinality.rows * 100.0; // 100 bytes per row estimate

        PlanCost::new(cpu, io, memory)
    }

    /// Compute the I/O page cost for a table scan.
    ///
    /// When the query has a simple equality or range filter on an indexed
    /// column, use `IndexStats::correlated_io_cost` (Mackert-Lohman) which
    /// accounts for `index_correlation` (0.0 = random I/O, 1.0 = sequential).
    /// Falls back to the naive `rows / 100` heuristic otherwise.
    fn estimate_table_io(&self, query: &TableQuery, result_rows: f64) -> f64 {
        const ROWS_PER_PAGE: f64 = 100.0;

        // Look up total heap pages from table stats if available
        let table_stats = self.stats.table_stats(&query.table);
        let heap_pages = table_stats
            .map(|s| s.page_count as f64)
            .unwrap_or_else(|| (result_rows / ROWS_PER_PAGE).max(1.0));

        // If the filter is a simple comparison on an indexed column, use
        // the Mackert-Lohman formula with correlation from IndexStats.
        if let Some(filter) = reddb_rql::sql_lowering::effective_table_filter(query) {
            if let Some(col) = first_filter_column(&filter, &query.table) {
                if let Some(idx) = self.stats.index_stats(&query.table, col) {
                    return idx.correlated_io_cost(result_rows, heap_pages);
                }
            }
        }

        // Heuristic fallback: assume sequential pages = rows / 100
        (result_rows / ROWS_PER_PAGE).ceil()
    }

    fn estimate_table_cardinality(&self, query: &TableQuery) -> CardinalityEstimate {
        // Prefer real row counts from the stats provider; fall back to the
        // heuristic `default_row_count` when no stats are registered.
        let base_rows = self
            .stats
            .table_stats(&query.table)
            .map(|s| s.row_count as f64)
            .unwrap_or(self.default_row_count);

        let mut estimate = CardinalityEstimate::full_scan(base_rows);

        // Apply filter selectivity (stats-aware when provider has index
        // stats on the compared column).
        if let Some(filter) = reddb_rql::sql_lowering::effective_table_filter(query) {
            let selectivity = self.filter_selectivity(&filter, Some(&query.table));
            estimate = estimate.with_filter(selectivity);
        }

        // Apply limit
        if let Some(limit) = query.limit {
            estimate.rows = estimate.rows.min(limit as f64);
        }

        estimate
    }

    /// Stats-aware selectivity computation.
    ///
    /// Resolution order (best → worst):
    ///   1. `column_mcv` for equality on a known frequent value
    ///   2. `column_histogram` for ranges and BETWEEN
    ///   3. `index_stats.point_selectivity()` for indexed columns
    ///   4. Hardcoded heuristic constants as final fallback
    ///
    /// Mirrors postgres `var_eq_const` / `histogram_selectivity` in
    /// `src/backend/utils/adt/selfuncs.c`. Histogram + MCV data
    /// structures already live in `super::histogram`; this method is
    /// where we finally consume them on the hot planner path.
    fn filter_selectivity(&self, filter: &AstFilter, table: Option<&str>) -> f64 {
        let resolve_col = |field: &FieldRef| table.and_then(move |t| column_name_for_table(field, t).map(|c| (t, c)));
        match filter {
            AstFilter::Compare { field, op, value } => {
                let col = resolve_col(field);
                match op {
                    CompareOp::Eq => self.eq_selectivity(col, value),
                    CompareOp::Ne => 1.0 - self.eq_selectivity(col, value),
                    CompareOp::Lt | CompareOp::Le => self.range_selectivity(col, None, Some(value)),
                    CompareOp::Gt | CompareOp::Ge => self.range_selectivity(col, Some(value), None),
                }
            }
            AstFilter::Between {
                field, low, high, ..
            } => self.range_selectivity(resolve_col(field), Some(low), Some(high)),
            AstFilter::In { field, values, .. } => {
                if let Some((t, c)) = resolve_col(field) {
                    if let Some(mcv) = self.stats.column_mcv(t, c) {
                        let mut hits = 0.0;
                        let mut residual_count = 0usize;
                        for v in values {
                            if let Some(freq) = column_value_from(v).and_then(|cv| mcv.frequency_of(&cv)) {
                                hits += freq;
                            } else {
                                residual_count += 1;
                            }
                        }
                        let distinct = self.stats.distinct_values(t, c).unwrap_or(100);
                        let non_mcv_distinct =
                            distinct.saturating_sub(mcv.values.len() as u64).max(1);
                        let per_residual = (1.0 - mcv.total_frequency()) / non_mcv_distinct as f64;
                        return (hits + (residual_count as f64) * per_residual)
                            .clamp(0.0, 1.0)
                            .min(0.5);
                    }
                    if let Some(s) = self.stats.index_stats(t, c) {
                        return (s.point_selectivity() * values.len() as f64).min(0.5);
                    }
                }
                (values.len() as f64 * 0.01).min(0.5)
            }
            AstFilter::Like { .. }
            | AstFilter::Contains { .. }
            | AstFilter::CompareFields { .. }
            | AstFilter::CompareExpr { .. } => 0.1,
            AstFilter::StartsWith { .. } | AstFilter::EndsWith { .. } => 0.15,
            AstFilter::IsNull { .. } => 0.01,
            AstFilter::IsNotNull { .. } => 0.99,
            AstFilter::And(left, right) => {
                self.filter_selectivity(left, table) * self.filter_selectivity(right, table)
            }
            AstFilter::Or(left, right) => {
                let s1 = self.filter_selectivity(left, table);
                let s2 = self.filter_selectivity(right, table);
                s1 + s2 - (s1 * s2)
            }
            AstFilter::Not(inner) => 1.0 - self.filter_selectivity(inner, table),
        }
    }

    // =========================================================================
    // Graph Query Estimation
    // =========================================================================

    fn estimate_graph(&self, query: &GraphQuery) -> PlanCost {
        let cardinality = self.estimate_graph_cardinality(query);

        // Graph queries are more expensive due to pointer chasing
        let nodes = query.pattern.nodes.len() as f64;
        let edges = query.pattern.edges.len() as f64;

        let cpu = cardinality.rows * self.edge_traversal_cost * (nodes + edges);
        let io = cardinality.rows * 0.1; // More random IO
        let memory = cardinality.rows * 200.0; // Larger due to paths

        PlanCost::new(cpu, io, memory)
    }

    fn estimate_graph_cardinality(&self, query: &GraphQuery) -> CardinalityEstimate {
        let nodes = query.pattern.nodes.len() as f64;
        let edges = query.pattern.edges.len() as f64;

        // Each edge reduces cardinality
        let base_rows = self.default_row_count;
        let edge_factor = 0.1_f64.powf(edges); // Each edge is highly selective

        let mut estimate = CardinalityEstimate::new(base_rows * nodes * edge_factor, edge_factor);
        estimate.confidence = 0.5; // Graph estimates are less accurate

        // Apply filter
        if let Some(ref filter) = query.filter {
            let selectivity = self.filter_selectivity(filter, None);
            estimate = estimate.with_filter(selectivity);
        }

        estimate
    }

    // =========================================================================
    // Join Query Estimation
    // =========================================================================

    fn estimate_join(&self, query: &JoinQuery) -> PlanCost {
        let left_cost = self.estimate(&query.left);
        let right_cost = self.estimate(&query.right);

        let left_card = self.estimate_cardinality(&query.left);
        let right_card = self.estimate_cardinality(&query.right);

        // Hash join cost model.
        //
        // Build side (left) is **blocking** — we must drain the entire
        // left input and populate the hash table before any probe can
        // produce its first output row. Probe side (right) is then
        // streamed pipelined.
        let build_cpu = left_card.rows * self.hash_probe_cost;
        let probe_cpu = right_card.rows * self.hash_probe_cost;
        let join_memory = left_card.rows * 100.0; // hash table footprint

        // The build operator: zero work upstream, blocking on left input.
        let build_op = PlanCost::with_startup(build_cpu, 0.0, join_memory, build_cpu);
        // The probe operator: pipelined over right input.
        let probe_op = PlanCost::new(probe_cpu, 0.0, 0.0);

        // Compose: left → block on build → pipelined probe with right.
        let after_build = left_cost.combine_blocking(&build_op);
        after_build
            .combine_pipelined(&right_cost)
            .combine_pipelined(&probe_op)
    }

    fn estimate_join_cardinality(&self, query: &JoinQuery) -> CardinalityEstimate {
        let left = self.estimate_cardinality(&query.left);
        let right = self.estimate_cardinality(&query.right);

        // Join selectivity based on join type
        let selectivity = match query.join_type {
            JoinType::Inner => 0.1,      // Inner join is selective
            JoinType::LeftOuter => 1.0,  // Left join preserves left side
            JoinType::RightOuter => 1.0, // Right join preserves right side
            JoinType::FullOuter => 1.0,  // Full outer preserves both sides entirely
            JoinType::Cross => 1.0,      // Cartesian product — every pair matches
        };

        CardinalityEstimate::new(
            left.rows * right.rows * selectivity,
            left.selectivity * right.selectivity * selectivity,
        )
    }

    // =========================================================================
    // Path Query Estimation
    // =========================================================================

    fn estimate_path(&self, query: &PathQuery) -> PlanCost {
        // BFS/DFS cost
        let max_hops = query.max_length;
        let branching_factor: f64 = 5.0; // Average edges per node

        let nodes_visited = branching_factor.powf(max_hops as f64).min(10000.0);
        let cpu = nodes_visited * self.edge_traversal_cost;
        let io = nodes_visited * 0.1;
        let memory = nodes_visited * 50.0; // Visited set

        PlanCost::new(cpu, io, memory)
    }

    fn estimate_path_cardinality(&self, _query: &PathQuery) -> CardinalityEstimate {
        // Path queries typically return few results
        let max_paths = 10.0;
        CardinalityEstimate::new(max_paths, 0.001)
    }

    // =========================================================================
    // Vector Query Estimation
    // =========================================================================

    fn estimate_vector(&self, query: &VectorQuery) -> PlanCost {
        // HNSW search is O(log n) with relatively low constant
        // Typical search visits ~100-500 nodes for 1M vectors
        let k = query.k as f64;

        // Base cost from HNSW traversal — must descend the layer graph
        // before *any* candidate can be returned. This is the operator's
        // intrinsic startup cost.
        let hnsw_cost = 100.0 * (1.0 + k.ln()); // ~100-300 node visits

        // Metadata filtering adds cost if present
        let filter_cost = if reddb_rql::sql_lowering::effective_vector_filter(query).is_some() {
            50.0
        } else {
            0.0
        };

        let cpu = hnsw_cost + filter_cost;
        let io = 20.0; // HNSW layers are cached
        let memory = k * 32.0 + 1000.0; // k results + working set

        // Vector search is *partly* blocking: HNSW must traverse the
        // entry layers before the first neighbour is known, so the
        // first-row cost is roughly the descent cost. Subsequent rows
        // come essentially free until `k`.
        PlanCost::with_startup(cpu, io, memory, hnsw_cost * 0.5)
    }

    fn estimate_vector_cardinality(&self, query: &VectorQuery) -> CardinalityEstimate {
        // Vector search returns exactly k results (or fewer if not enough vectors)
        let k = query.k as f64;
        CardinalityEstimate::new(k, 0.1)
    }

    // =========================================================================
    // Hybrid Query Estimation
    // =========================================================================

    fn estimate_hybrid(&self, query: &HybridQuery) -> PlanCost {
        // Hybrid cost = structured + vector + fusion overhead
        let structured_cost = self.estimate(&query.structured);
        let vector_cost = self.estimate_vector(&query.vector);

        // Fusion overhead depends on strategy
        let fusion_overhead = match &query.fusion {
            reddb_rql::ast::FusionStrategy::Rerank { .. } => 50.0,
            reddb_rql::ast::FusionStrategy::FilterThenSearch => 10.0,
            reddb_rql::ast::FusionStrategy::SearchThenFilter => 10.0,
            reddb_rql::ast::FusionStrategy::RRF { .. } => 30.0,
            reddb_rql::ast::FusionStrategy::Intersection => 20.0,
            reddb_rql::ast::FusionStrategy::Union { .. } => 40.0,
        };

        PlanCost::new(
            structured_cost.cpu + vector_cost.cpu + fusion_overhead,
            structured_cost.io + vector_cost.io,
            structured_cost.memory + vector_cost.memory,
        )
    }

    fn estimate_hybrid_cardinality(&self, query: &HybridQuery) -> CardinalityEstimate {
        let structured_card = self.estimate_cardinality(&query.structured);
        let vector_card = self.estimate_vector_cardinality(&query.vector);

        // Result size depends on fusion strategy
        let rows = match &query.fusion {
            reddb_rql::ast::FusionStrategy::Intersection => {
                structured_card.rows.min(vector_card.rows)
            }
            reddb_rql::ast::FusionStrategy::Union { .. } => structured_card.rows + vector_card.rows,
            _ => vector_card.rows, // Rerank and filter strategies return vector k
        };

        CardinalityEstimate::new(rows, 0.2)
    }
}

impl CostEstimator {
    /// Equality selectivity for `column = value`.
    ///
    /// Resolution order: MCV list -> index stats -> heuristic `0.01`.
    fn eq_selectivity(&self, col: Option<(&str, &str)>, value: &Value) -> f64 {
        if let Some((table, col)) = col {
            if let Some(mcv) = self.stats.column_mcv(table, col) {
                if let Some(cv) = column_value_from(value) {
                    if let Some(freq) = mcv.frequency_of(&cv) {
                        return freq;
                    }
                    let distinct = self.stats.distinct_values(table, col).unwrap_or(100);
                    let non_mcv_distinct = distinct.saturating_sub(mcv.values.len() as u64).max(1);
                    return ((1.0 - mcv.total_frequency()) / non_mcv_distinct as f64).clamp(0.0, 1.0);
                }
            }
            if let Some(s) = self.stats.index_stats(table, col) {
                return s.point_selectivity();
            }
        }
        0.01
    }

    /// Range selectivity for `lo <= column <= hi`.
    ///
    /// Resolution order: histogram -> index stats -> heuristic `0.25` / `0.3`.
    fn range_selectivity(
        &self,
        col: Option<(&str, &str)>,
        lo: Option<&Value>,
        hi: Option<&Value>,
    ) -> f64 {
        let cap = if lo.is_some() && hi.is_some() { 0.25 } else { 0.3 };
        if let Some((table, col)) = col {
            if let Some(h) = self.stats.column_histogram(table, col) {
                let lo_cv = lo.and_then(column_value_from);
                let hi_cv = hi.and_then(column_value_from);
                return h.range_selectivity(lo_cv.as_ref(), hi_cv.as_ref());
            }
            if let Some(s) = self.stats.index_stats(table, col) {
                return (s.point_selectivity() * (s.distinct_keys as f64 / 2.0)).min(cap);
            }
        }
        cap
    }
}

impl Default for CostEstimator {
    fn default() -> Self {
        Self::new()
    }
}

/// Convert a query AST `Value` into a histogram-comparable
/// [`super::histogram::ColumnValue`]. Returns `None` for value types
/// that histograms don't support (Bool, Null, Bytes, etc.).
pub(super) fn column_value_from(v: &reddb_types::Value) -> Option<super::histogram::ColumnValue> {
    use super::histogram::ColumnValue;
    use reddb_types::Value;
    match v {
        Value::Integer(i)
        | Value::BigInt(i)
        | Value::Timestamp(i)
        | Value::Duration(i)
        | Value::TimestampMs(i)
        | Value::Decimal(i) => Some(ColumnValue::Int(*i)),
        Value::UnsignedInteger(u) | Value::Phone(u) => Some(ColumnValue::Int(*u as i64)),
        Value::Semver(v) | Value::PageRef(v) | Value::Time(v) => {
            Some(ColumnValue::Int(i64::from(*v)))
        }
        Value::Date(v) | Value::Latitude(v) | Value::Longitude(v) => {
            Some(ColumnValue::Int(i64::from(*v)))
        }
        Value::Port(v) => Some(ColumnValue::Int(i64::from(*v))),
        Value::EnumValue(v) => Some(ColumnValue::Int(i64::from(*v))),
        Value::Float(f) if f.is_finite() => Some(ColumnValue::Float(*f)),
        Value::Text(s) => Some(ColumnValue::Text(s.to_string())),
        Value::Email(s)
        | Value::Url(s)
        | Value::NodeRef(s)
        | Value::EdgeRef(s)
        | Value::TableRef(s)
        | Value::Password(s) => Some(ColumnValue::Text(s.clone())),
        _ => None,
    }
}

/// Resolve a `FieldRef` to a bare column name when it refers to `table`.
/// Returns `None` when the field targets another relation — in that case
/// Extract the first plain column name from a filter for index-stat lookup.
/// Walks AND nodes; stops at OR/NOT (too complex for simple correlation lookup).
fn first_filter_column<'a>(filter: &'a AstFilter, table: &str) -> Option<&'a str> {
    match filter {
        AstFilter::Compare { field, .. } => column_name_for_table(field, table),
        AstFilter::Between { field, .. } => column_name_for_table(field, table),
        AstFilter::And(l, r) => {
            first_filter_column(l, table).or_else(|| first_filter_column(r, table))
        }
        _ => None,
    }
}

/// the legacy heuristic still applies.
fn column_name_for_table<'a>(field: &'a FieldRef, table: &str) -> Option<&'a str> {
    match field {
        FieldRef::TableColumn { table: t, column } if t == table || t.is_empty() => {
            Some(column.as_str())
        }
        // Node / edge property refs don't map to table-level stats.
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::super::histogram::{ColumnValue, Histogram, MostCommonValues};
    use super::super::stats_provider::StaticProvider;
    use super::*;
    use crate::storage::index::{IndexKind, IndexStats};
    use reddb_rql::ast::{FieldRef, Projection};
    use reddb_types::Value;

    fn cmp(table: &str, column: &str, op: CompareOp, value: Value) -> AstFilter {
        AstFilter::Compare { field: FieldRef::column(table, column), op, value }
    }
    fn eq_filter(table: &str, column: &str, value: i64) -> AstFilter {
        cmp(table, column, CompareOp::Eq, Value::Integer(value))
    }
    fn tbl_stats(row_count: u64, avg_row_size: usize, page_count: u64) -> TableStats {
        TableStats { row_count, avg_row_size, page_count, columns: vec![] }
    }
    fn idx_stats(entries: u64, distinct_keys: u64, kind: IndexKind, has_bloom: bool) -> IndexStats {
        IndexStats { entries, distinct_keys, approx_bytes: 0, kind, has_bloom, index_correlation: 0.0 }
    }
    fn table_query(name: &str, filter: Option<AstFilter>, limit: Option<usize>) -> TableQuery {
        TableQuery {
            table: name.to_string(),
            source: None,
            alias: None,
            select_items: Vec::new(),
            columns: vec![Projection::All],
            where_expr: None,
            filter,
            group_by_exprs: Vec::new(),
            group_by: Vec::new(),
            having_expr: None,
            having: None,
            order_by: vec![],
            limit,
            limit_param: None,
            offset: None,
            offset_param: None,
            expand: None,
            as_of: None,
            sessionize: None,
            distinct: false,
            distinct_on: Vec::new(),
            grouping_sets: Vec::new(),
        }
    }
    fn plan_cost(cpu: f64, io: f64, memory: f64, startup_cost: f64, total: f64) -> PlanCost {
        PlanCost { cpu, io, network: 0.0, memory, startup_cost, total }
    }

    fn provider_with_skew() -> Arc<StaticProvider> {
        let sample: Vec<ColumnValue> = (0..80)
            .map(|i| ColumnValue::Int(i % 10))
            .chain((0..20).map(|i| ColumnValue::Int(10 + i * 50)))
            .collect();
        let h = Histogram::equi_depth_from_sample(sample, 10);
        let mcv = MostCommonValues::new(vec![
            (ColumnValue::Text("boss".into()), 0.5),
            (ColumnValue::Text("intern".into()), 0.05),
        ]);
        Arc::new(
            StaticProvider::new()
                .with_table("people", tbl_stats(100_000, 64, 100))
                .with_histogram("people", "score", h)
                .with_mcv("people", "role", mcv),
        )
    }

    #[test]
    fn stats_cardinality_and_selectivity_estimation() {
        let e1 = CostEstimator::with_stats(Arc::new(StaticProvider::new().with_table("users", tbl_stats(50_000, 256, 500))));
        assert_eq!(e1.estimate_table_cardinality(&table_query("users", None, None)).rows, 50_000.0);

        let e2 = CostEstimator::with_stats(Arc::new(
            StaticProvider::new()
                .with_table("users", tbl_stats(1_000_000, 256, 10_000))
                .with_index("users", "email", idx_stats(1_000_000, 1_000_000, IndexKind::Hash, true)),
        ));
        let card = e2.estimate_table_cardinality(&table_query("users", Some(eq_filter("users", "email", 0)), None));
        assert!(card.rows < 2.0, "expected ~1 row, got {}", card.rows);

        let e3 = CostEstimator::with_stats(Arc::new(StaticProvider::new().with_table("users", tbl_stats(1_000_000, 256, 10_000))));
        assert!((e3.estimate_table_cardinality(&table_query("users", Some(eq_filter("users", "email", 0)), None)).rows - 10_000.0).abs() < 1.0);

        let default_est = CostEstimator::new();
        assert!((default_est.estimate_table_cardinality(&table_query("whatever", Some(eq_filter("whatever", "id", 1)), None)).rows - 10.0).abs() < 1.0);
        assert!(default_est.estimate_table_cardinality(&table_query("hosts", None, Some(10))).rows <= 10.0);

        let e4 = CostEstimator::with_stats(Arc::new(
            StaticProvider::new()
                .with_table("t", tbl_stats(100_000, 64, 100))
                .with_index("t", "a", idx_stats(100_000, 10, IndexKind::BTree, false))
                .with_index("t", "b", idx_stats(100_000, 1000, IndexKind::BTree, false)),
        ));
        let and_f = AstFilter::And(Box::new(eq_filter("t", "a", 1)), Box::new(eq_filter("t", "b", 1)));
        assert!(e4.estimate_table_cardinality(&table_query("t", Some(and_f), None)).rows < 15.0);

        let cost = default_est.estimate(&QueryExpr::Table(table_query("hosts", None, None)));
        assert!(cost.cpu > 0.0 && cost.total > 0.0 && cost.startup_cost == 0.0);
        assert!(CostEstimator::estimate_filter_selectivity(&eq_filter("hosts", "id", 1)) < 0.1);
        assert!(CostEstimator::estimate_filter_selectivity(&cmp("hosts", "id", CompareOp::Ne, Value::Integer(1))) > 0.9);
        assert!(CostEstimator::estimate_filter_selectivity(&AstFilter::And(Box::new(eq_filter("hosts", "a", 1)), Box::new(eq_filter("hosts", "b", 2)))) < 0.01);
    }

    #[test]
    fn startup_cost_composition_and_preference_ordering() {
        let input = PlanCost::new(100.0, 10.0, 50.0);
        let blocker = PlanCost::new(20.0, 0.0, 10.0);
        let composed = input.combine_blocking(&blocker);
        assert_eq!((composed.startup_cost, composed.total), (input.total, input.total + blocker.total));
        assert!(composed.startup_cost > 0.0);

        let up = PlanCost::with_startup(50.0, 5.0, 10.0, 30.0);
        let down = PlanCost::with_startup(20.0, 0.0, 0.0, 5.0);
        let pipe = up.combine_pipelined(&down);
        assert_eq!((pipe.startup_cost, pipe.total), (35.0, up.total + down.total));

        let fast_first = plan_cost(100.0, 10.0, 50.0, 5.0, 200.0);
        let slow_first = plan_cost(100.0, 10.0, 50.0, 150.0, 200.0);
        assert_eq!(fast_first.prefer_over(&slow_first, Some(10), 10_000.0), std::cmp::Ordering::Less);

        let low_total = plan_cost(50.0, 5.0, 0.0, 30.0, 100.0);
        let low_startup = plan_cost(100.0, 10.0, 0.0, 5.0, 200.0);
        assert_eq!(low_total.prefer_over(&low_startup, None, 10_000.0), std::cmp::Ordering::Less);
        assert_eq!(low_total.prefer_over(&low_startup, Some(5000), 10_000.0), std::cmp::Ordering::Less);

        let left = PlanCost::new(80.0, 8.0, 100.0);
        let build = PlanCost::with_startup(50.0, 0.0, 200.0, 50.0);
        let after_build = left.combine_blocking(&build);
        assert!(after_build.startup_cost >= left.total && after_build.total >= after_build.startup_cost);

        let vec_cost = PlanCost::with_startup(150.0, 20.0, 1320.0, 50.0);
        assert!(vec_cost.startup_cost > 0.0 && vec_cost.startup_cost < vec_cost.total);
        let clamped = PlanCost::with_startup(1.0, 0.0, 0.0, 100.0);
        assert!(clamped.total >= clamped.startup_cost);
        assert_eq!((PlanCost::default().startup_cost, PlanCost::default().total), (0.0, 0.0));
    }

    #[test]
    fn histogram_and_mcv_selectivity_with_fallback() {
        let est = CostEstimator::with_stats(provider_with_skew());
        let boss_eq = est.filter_selectivity(&cmp("people", "role", CompareOp::Eq, Value::text("boss")), "people");
        assert!((boss_eq - 0.5).abs() < 1e-9, "got {boss_eq}");
        let staff_eq = est.filter_selectivity(&cmp("people", "role", CompareOp::Eq, Value::text("staff")), "people");
        assert!(staff_eq > 0.0 && staff_eq < 0.01, "got {staff_eq}");
        let boss_ne = est.filter_selectivity(&cmp("people", "role", CompareOp::Ne, Value::text("boss")), "people");
        assert!((boss_ne - 0.5).abs() < 1e-9, "got {boss_ne}");
        assert!(est.filter_selectivity(&cmp("people", "score", CompareOp::Le, Value::Integer(9)), "people") > 0.5);
        let between = AstFilter::Between { field: FieldRef::column("people", "score"), low: Value::Integer(0), high: Value::Integer(9) };
        assert!(est.filter_selectivity(&between, "people") > 0.5);

        let no_hist = CostEstimator::with_stats(Arc::new(StaticProvider::new().with_table("people", tbl_stats(1000, 64, 10))));
        let fallback = no_hist.filter_selectivity(&cmp("people", "unknown_col", CompareOp::Lt, Value::Integer(50)), "people");
        assert!((fallback - 0.3).abs() < 1e-9, "got {fallback}");
    }
}
