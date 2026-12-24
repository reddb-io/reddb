use std::sync::Arc;

use crate::storage::RedDB;
use reddb_rql::ast::QueryExpr;
use reddb_rql::planner::{QueryOptimizer, QueryRewriter};

use super::logical::{
    logical_plan_node_to_run, logical_plan_node_with_catalog, table_plan_node_over_candidates,
};
use super::{CachedPlan, CostEstimator, PlanCache, PlanCost, StatsProvider};

/// Query plan ready for execution
#[derive(Debug, Clone)]
pub struct QueryPlan {
    /// Original query expression
    pub original: QueryExpr,
    /// Optimized query expression
    pub optimized: QueryExpr,
    /// Estimated cost
    pub cost: PlanCost,
    /// Optimization passes applied
    pub passes_applied: Vec<String>,
}

impl QueryPlan {
    /// Create a new query plan
    pub fn new(original: QueryExpr, optimized: QueryExpr, cost: PlanCost) -> Self {
        Self {
            original,
            optimized,
            cost,
            passes_applied: Vec::new(),
        }
    }

    /// Add an optimization pass record
    pub fn add_pass(&mut self, pass_name: &str) {
        self.passes_applied.push(pass_name.to_string());
    }
}

pub use reddb_engine::query::logical_plan::{CanonicalLogicalNode, CanonicalLogicalPlan};

pub use reddb_engine::query::logical_plan::AccessPathDecision;

/// Query planner that combines rewriting, caching, and cost estimation
pub struct QueryPlanner {
    /// Query rewriter for AST transformations
    rewriter: QueryRewriter,
    /// Plan cache for avoiding recompilation
    cache: PlanCache,
    /// Cost estimator for plan selection
    cost_estimator: CostEstimator,
    /// Query optimizer
    optimizer: QueryOptimizer,
}

impl QueryPlanner {
    /// Create a new query planner
    pub fn new() -> Self {
        Self {
            rewriter: QueryRewriter::new(),
            cache: PlanCache::new(1000), // 1000 entry cache
            cost_estimator: CostEstimator::new(),
            optimizer: QueryOptimizer::new(),
        }
    }

    /// Create with custom cache size
    pub fn with_cache_size(cache_size: usize) -> Self {
        Self {
            rewriter: QueryRewriter::new(),
            cache: PlanCache::new(cache_size),
            cost_estimator: CostEstimator::new(),
            optimizer: QueryOptimizer::new(),
        }
    }

    /// Create a planner backed by a real stats provider.
    pub fn with_stats_provider(provider: Arc<dyn StatsProvider>) -> Self {
        Self {
            rewriter: QueryRewriter::new(),
            cache: PlanCache::new(1000),
            cost_estimator: CostEstimator::with_stats(provider),
            optimizer: QueryOptimizer::new(),
        }
    }

    /// Plan a query - returns cached plan if available
    pub fn plan(&mut self, query: QueryExpr) -> QueryPlan {
        // Check cache first
        let cache_key = self.compute_cache_key(&query);
        if let Some(cached) = self.cache.get(&cache_key) {
            return cached.plan.clone();
        }

        // Rewrite the query
        let rewritten = self.rewriter.rewrite(query.clone());

        // Optimize the query
        let (optimized, passes) = self.optimizer.optimize(rewritten);

        // Estimate cost
        let cost = self.cost_estimator.estimate(&optimized);

        // Create plan
        let mut plan = QueryPlan::new(query, optimized, cost);
        for pass in passes {
            plan.add_pass(&pass);
        }

        // Cache the plan
        self.cache.insert(cache_key, CachedPlan::new(plan.clone()));

        plan
    }

    /// Invalidate cache entries matching a predicate
    pub fn invalidate_cache<F>(&mut self, predicate: F)
    where
        F: Fn(&str) -> bool,
    {
        self.cache.invalidate(predicate);
    }

    /// Clear the entire cache
    pub fn clear_cache(&mut self) {
        self.cache.clear();
    }

    /// Get cache statistics
    pub fn cache_stats(&self) -> CacheStats {
        self.cache.stats()
    }

    /// Compute cache key for a query
    fn compute_cache_key(&self, query: &QueryExpr) -> String {
        // Use debug representation as cache key
        // In production, use a hash function
        format!("{:?}", query)
    }
}

impl Default for QueryPlanner {
    fn default() -> Self {
        Self::new()
    }
}

/// Builder for canonical logical plans used by explain/introspection.
pub struct CanonicalPlanner<'a> {
    db: &'a RedDB,
}

impl<'a> CanonicalPlanner<'a> {
    /// Create a canonical planner bound to a database handle.
    pub fn new(db: &'a RedDB) -> Self {
        Self { db }
    }

    /// Build a canonical logical plan from an optimized query expression.
    pub fn build(&self, expr: &QueryExpr) -> CanonicalLogicalPlan {
        CanonicalLogicalPlan {
            root: logical_plan_node_with_catalog(self.db, expr),
        }
    }

    /// The plan [`Self::build`] gives `query`, for a read of `candidates`
    /// index-named rows: the same operators without catalog-wide statistics.
    pub fn build_over_candidates(
        &self,
        query: &reddb_rql::ast::TableQuery,
        candidates: usize,
    ) -> CanonicalLogicalPlan {
        CanonicalLogicalPlan {
            root: table_plan_node_over_candidates(self.db, query, candidates),
        }
    }

    /// The plan [`Self::build`] gives `expr`, to run it: the same operators
    /// without the index names and row estimates that only `EXPLAIN` shows.
    pub fn build_to_run(&self, expr: &QueryExpr) -> CanonicalLogicalPlan {
        CanonicalLogicalPlan {
            root: logical_plan_node_to_run(self.db, expr),
        }
    }
}

/// Build a canonical logical plan for explain/introspection.
pub fn build_canonical_plan(db: &RedDB, expr: &QueryExpr) -> CanonicalLogicalPlan {
    CanonicalPlanner::new(db).build(expr)
}

/// Cache statistics
#[derive(Debug, Clone, Default)]
pub struct CacheStats {
    /// Number of cache hits
    pub hits: u64,
    /// Number of cache misses
    pub misses: u64,
    /// Current cache size
    pub size: usize,
    /// Maximum cache size
    pub capacity: usize,
}

impl CacheStats {
    /// Hit rate as percentage
    pub fn hit_rate(&self) -> f64 {
        let total = self.hits + self.misses;
        if total == 0 {
            0.0
        } else {
            (self.hits as f64 / total as f64) * 100.0
        }
    }
}
