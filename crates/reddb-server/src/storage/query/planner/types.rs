use std::sync::Arc;

use crate::storage::RedDB;
use reddb_rql::ast::QueryExpr;
use reddb_rql::planner::{QueryOptimizer, QueryRewriter};

use super::logical::{logical_plan_node_with_catalog, table_plan_node_over_candidates};
use super::{CachedPlan, CostEstimator, PlanCache, PlanCost, StatsProvider};

#[derive(Debug, Clone)]
pub struct QueryPlan {
    pub original: QueryExpr,
    pub optimized: QueryExpr,
    pub cost: PlanCost,
    pub passes_applied: Vec<String>,
}

impl QueryPlan {
    pub fn new(original: QueryExpr, optimized: QueryExpr, cost: PlanCost) -> Self {
        Self {
            original,
            optimized,
            cost,
            passes_applied: Vec::new(),
        }
    }

    pub fn add_pass(&mut self, pass_name: &str) {
        self.passes_applied.push(pass_name.to_string());
    }
}

pub use reddb_engine::query::logical_plan::{CanonicalLogicalNode, CanonicalLogicalPlan};

pub use reddb_engine::query::logical_plan::AccessPathDecision;

pub struct QueryPlanner {
    rewriter: QueryRewriter,
    cache: PlanCache,
    cost_estimator: CostEstimator,
    optimizer: QueryOptimizer,
}

impl QueryPlanner {
    pub fn new() -> Self {
        Self {
            rewriter: QueryRewriter::new(),
            cache: PlanCache::new(1000),
            cost_estimator: CostEstimator::new(),
            optimizer: QueryOptimizer::new(),
        }
    }

    pub fn with_cache_size(cache_size: usize) -> Self {
        Self {
            rewriter: QueryRewriter::new(),
            cache: PlanCache::new(cache_size),
            cost_estimator: CostEstimator::new(),
            optimizer: QueryOptimizer::new(),
        }
    }

    pub fn with_stats_provider(provider: Arc<dyn StatsProvider>) -> Self {
        Self {
            rewriter: QueryRewriter::new(),
            cache: PlanCache::new(1000),
            cost_estimator: CostEstimator::with_stats(provider),
            optimizer: QueryOptimizer::new(),
        }
    }

    pub fn plan(&mut self, query: QueryExpr) -> QueryPlan {
        let cache_key = self.compute_cache_key(&query);
        if let Some(cached) = self.cache.get(&cache_key) {
            return cached.plan.clone();
        }

        let rewritten = self.rewriter.rewrite(query.clone());

        let (optimized, passes) = self.optimizer.optimize(rewritten);

        let cost = self.cost_estimator.estimate(&optimized);

        let mut plan = QueryPlan::new(query, optimized, cost);
        for pass in passes {
            plan.add_pass(&pass);
        }

        self.cache.insert(cache_key, CachedPlan::new(plan.clone()));

        plan
    }

    pub fn invalidate_cache<F>(&mut self, predicate: F)
    where
        F: Fn(&str) -> bool,
    {
        self.cache.invalidate(predicate);
    }

    pub fn clear_cache(&mut self) {
        self.cache.clear();
    }

    pub fn cache_stats(&self) -> CacheStats {
        self.cache.stats()
    }

    fn compute_cache_key(&self, query: &QueryExpr) -> String {
        format!("{:?}", query)
    }
}

impl Default for QueryPlanner {
    fn default() -> Self {
        Self::new()
    }
}

pub struct CanonicalPlanner<'a> {
    db: &'a RedDB,
}

impl<'a> CanonicalPlanner<'a> {
    pub fn new(db: &'a RedDB) -> Self {
        Self { db }
    }

    pub fn build(&self, expr: &QueryExpr) -> CanonicalLogicalPlan {
        CanonicalLogicalPlan {
            root: logical_plan_node_with_catalog(self.db, expr),
        }
    }

    pub fn build_over_candidates(
        &self,
        query: &reddb_rql::ast::TableQuery,
        candidates: usize,
    ) -> CanonicalLogicalPlan {
        CanonicalLogicalPlan {
            root: table_plan_node_over_candidates(self.db, query, candidates),
        }
    }
}

pub fn build_canonical_plan(db: &RedDB, expr: &QueryExpr) -> CanonicalLogicalPlan {
    CanonicalPlanner::new(db).build(expr)
}

#[derive(Debug, Clone, Default)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub size: usize,
    pub capacity: usize,
}

impl CacheStats {
    pub fn hit_rate(&self) -> f64 {
        let total = self.hits + self.misses;
        if total == 0 {
            0.0
        } else {
            (self.hits as f64 / total as f64) * 100.0
        }
    }
}
