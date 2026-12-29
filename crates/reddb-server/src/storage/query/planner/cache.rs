use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use reddb_rql::ast::QueryExpr;
use reddb_types::Value;

use super::{cache_key, reuse, shape, CacheStats, QueryPlan};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheEntryState {
    Inactive,
    Active,
}

#[derive(Debug, Clone)]
pub struct CachedPlan {
    pub plan: QueryPlan,
    pub cached_at: Instant,
    pub access_count: u64,
    pub last_accessed: Instant,
    pub shape_key: Option<String>,
    pub exact_query: Option<std::sync::Arc<str>>,
    pub state: CacheEntryState,
    pub expected_rows_scanned: Option<u64>,
    pub last_observed_rows_scanned: Option<u64>,
    pub parameter_count: usize,
    reusable: OnceLock<Option<Vec<Value>>>,
    pub(crate) vector_bindings: reddb_rql::parser::VectorBindings,
    pub replan_pending: bool,
    lru_seq: u64,
}

impl CachedPlan {
    pub fn new(plan: QueryPlan) -> Self {
        let now = Instant::now();
        Self {
            plan,
            cached_at: now,
            access_count: 0,
            last_accessed: now,
            shape_key: None,
            exact_query: None,
            state: CacheEntryState::Inactive,
            expected_rows_scanned: None,
            last_observed_rows_scanned: None,
            parameter_count: 0,
            reusable: OnceLock::new(),
            vector_bindings: Default::default(),
            replan_pending: false,
            lru_seq: 0,
        }
    }

    pub fn with_shape_key(mut self, shape_key: impl Into<String>) -> Self {
        self.shape_key = Some(shape_key.into());
        self
    }

    pub fn with_exact_query(mut self, query: impl Into<String>) -> Self {
        let s: String = query.into();
        self.exact_query = Some(std::sync::Arc::<str>::from(s));
        self
    }

    pub fn with_parameter_count(mut self, parameter_count: usize) -> Self {
        self.parameter_count = parameter_count;
        self
    }

    pub fn is_expired(&self, ttl: Duration) -> bool {
        self.cached_at.elapsed() > ttl
    }

    pub fn touch(&mut self) {
        self.access_count += 1;
        self.last_accessed = Instant::now();
    }

    pub fn matches_exact_query(&self, query: &str) -> bool {
        self.exact_query.as_deref() == Some(query)
    }

    pub fn statement_for(&self, query: &str, values: &[Value]) -> Option<QueryExpr> {
        let first = self.exact_query.as_deref()?;
        if first == query {
            return Some(self.plan.original.clone());
        }
        if self.parameter_count != values.len() || values.is_empty() {
            return None;
        }
        let form = &self.plan.optimized;
        let first_values = self
            .reusable
            .get_or_init(|| {
                reuse::takes_other_values(first, form, self.parameter_count)
                    .then(|| cache_key::normalize_and_extract(first).1)
            })
            .as_ref()?;
        if !reuse::same_kinds(form, first_values, values) {
            return None;
        }
        shape::bind_parameterized_query(form, values, self.parameter_count)
    }

    pub fn needs_replan(&self) -> bool {
        self.replan_pending
    }

    pub fn record_observation(&mut self, rows_scanned: u64) {
        self.last_observed_rows_scanned = Some(rows_scanned);
        match (self.state, self.expected_rows_scanned) {
            (_, None) => {
                self.expected_rows_scanned = Some(rows_scanned.max(1));
                self.replan_pending = false;
            }
            (CacheEntryState::Inactive, Some(expected)) => {
                if rows_scanned <= expected {
                    self.state = CacheEntryState::Active;
                    self.expected_rows_scanned = Some(rows_scanned.max(1));
                    self.replan_pending = false;
                } else {
                    self.expected_rows_scanned = Some(rows_scanned.min(expected.saturating_mul(2)));
                }
            }
            (CacheEntryState::Active, Some(expected)) => {
                if rows_scanned > expected.saturating_mul(10).max(10) {
                    self.state = CacheEntryState::Inactive;
                    self.expected_rows_scanned = Some(rows_scanned.max(1));
                    self.replan_pending = true;
                } else if rows_scanned < expected {
                    self.expected_rows_scanned = Some(rows_scanned.max(1));
                    self.replan_pending = false;
                }
            }
        }
    }
}

pub struct PlanCache {
    entries: HashMap<String, Box<CachedPlan>>,
    clock: u64,
    capacity: usize,
    ttl: Duration,
    hits: u64,
    misses: u64,
}

impl PlanCache {
    pub fn new(capacity: usize) -> Self {
        debug_assert!(capacity > 0, "plan cache capacity must be positive");
        Self {
            entries: HashMap::new(),
            clock: 0,
            capacity,
            ttl: Duration::from_secs(3600),
            hits: 0,
            misses: 0,
        }
    }

    fn next_seq(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    pub fn peek(&self, key: &str) -> Option<&CachedPlan> {
        let entry = self.entries.get(key)?;
        if entry.needs_replan() || entry.is_expired(self.ttl) {
            return None;
        }
        Some(entry.as_ref())
    }

    pub fn get(&mut self, key: &str) -> Option<&CachedPlan> {
        if self
            .entries
            .get(key)
            .is_some_and(|entry| entry.needs_replan())
        {
            self.remove(key);
            self.misses += 1;
            return None;
        }

        let expired = match self.entries.get(key) {
            Some(entry) => entry.is_expired(self.ttl),
            None => {
                self.misses += 1;
                return None;
            }
        };
        if expired {
            self.remove(key);
            self.misses += 1;
            return None;
        }

        let seq = self.next_seq();
        if let Some(entry) = self.entries.get_mut(key) {
            entry.touch();
            entry.lru_seq = seq;
        }
        self.hits += 1;
        self.entries.get(key).map(|entry| entry.as_ref())
    }

    pub fn insert(&mut self, key: String, mut plan: CachedPlan) {
        if self.entries.contains_key(&key) {
            self.remove(&key);
        }

        while self.entries.len() >= self.capacity && !self.entries.is_empty() {
            self.evict_lru();
        }

        plan.lru_seq = self.next_seq();
        self.entries.insert(key, Box::new(plan));
    }

    pub fn remove(&mut self, key: &str) -> Option<CachedPlan> {
        self.entries.remove(key).map(|entry| *entry)
    }

    pub fn invalidate<F>(&mut self, predicate: F)
    where
        F: Fn(&str) -> bool,
    {
        let keys_to_remove: Vec<String> = self
            .entries
            .keys()
            .filter(|k| predicate(k))
            .cloned()
            .collect();

        for key in keys_to_remove {
            self.remove(&key);
        }
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            hits: self.hits,
            misses: self.misses,
            size: self.entries.len(),
            capacity: self.capacity,
        }
    }

    fn evict_lru(&mut self) {
        let victim = self
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.lru_seq)
            .map(|(key, _)| key.clone());
        if let Some(key) = victim {
            self.remove(&key);
        }
    }

    pub fn prune_expired(&mut self) {
        let expired: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, v)| v.is_expired(self.ttl))
            .map(|(k, _)| k.clone())
            .collect();

        for key in expired {
            self.remove(&key);
        }
    }

    pub fn record_observation(&mut self, key: &str, rows_scanned: u64) {
        if let Some(entry) = self.entries.get_mut(key) {
            entry.record_observation(rows_scanned);
        }
    }
}

impl Default for PlanCache {
    fn default() -> Self {
        Self::new(1000)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::query::planner::cost::PlanCost;
    use reddb_rql::ast::{Projection, QueryExpr, TableQuery};

    fn make_test_plan() -> QueryPlan {
        QueryPlan::new(
            QueryExpr::Table(TableQuery {
                table: "test".to_string(),
                source: None,
                alias: None,
                select_items: Vec::new(),
                columns: vec![Projection::All],
                where_expr: None,
                filter: None,
                group_by_exprs: Vec::new(),
                group_by: Vec::new(),
                having_expr: None,
                having: None,
                order_by: vec![],
                limit: None,
                limit_param: None,
                offset: None,
                offset_param: None,
                expand: None,
                as_of: None,
                sessionize: None,
                distinct: false,
                distinct_on: Vec::new(),
                grouping_sets: Vec::new(),
            }),
            QueryExpr::Table(TableQuery {
                table: "test".to_string(),
                source: None,
                alias: None,
                select_items: Vec::new(),
                columns: vec![Projection::All],
                where_expr: None,
                filter: None,
                group_by_exprs: Vec::new(),
                group_by: Vec::new(),
                having_expr: None,
                having: None,
                order_by: vec![],
                limit: None,
                limit_param: None,
                offset: None,
                offset_param: None,
                expand: None,
                as_of: None,
                sessionize: None,
                distinct: false,
                distinct_on: Vec::new(),
                grouping_sets: Vec::new(),
            }),
            PlanCost::default(),
        )
    }

    #[test]
    fn test_cache_insert_and_get() {
        let mut cache = PlanCache::new(10);
        let plan = CachedPlan::new(make_test_plan());

        cache.insert("query1".to_string(), plan);
        assert!(cache.get("query1").is_some());
        assert!(cache.get("query2").is_none());
    }

    #[test]
    fn test_cache_lru_eviction() {
        let mut cache = PlanCache::new(2);

        cache.insert("q1".to_string(), CachedPlan::new(make_test_plan()));
        cache.insert("q2".to_string(), CachedPlan::new(make_test_plan()));

        let _ = cache.get("q1");

        cache.insert("q3".to_string(), CachedPlan::new(make_test_plan()));

        assert!(cache.get("q1").is_some());
        assert!(cache.get("q2").is_none());
        assert!(cache.get("q3").is_some());
    }

    #[test]
    fn test_cache_stats() {
        let mut cache = PlanCache::new(10);
        cache.insert("q1".to_string(), CachedPlan::new(make_test_plan()));

        let _ = cache.get("q1");
        let _ = cache.get("q2");
        let _ = cache.get("q1");

        let stats = cache.stats();
        assert_eq!(stats.hits, 2);
        assert_eq!(stats.misses, 1);
    }

    #[test]
    fn test_cache_invalidation() {
        let mut cache = PlanCache::new(10);
        cache.insert(
            "hosts_query1".to_string(),
            CachedPlan::new(make_test_plan()),
        );
        cache.insert(
            "hosts_query2".to_string(),
            CachedPlan::new(make_test_plan()),
        );
        cache.insert("users_query".to_string(), CachedPlan::new(make_test_plan()));

        cache.invalidate(|k| k.starts_with("hosts_"));

        assert!(cache.get("hosts_query1").is_none());
        assert!(cache.get("hosts_query2").is_none());
        assert!(cache.get("users_query").is_some());
    }

    #[test]
    fn lru_eviction_picks_least_recently_used_victim() {
        let mut cache = PlanCache::new(3);
        for k in ["a", "b", "c"] {
            cache.insert(k.to_string(), CachedPlan::new(make_test_plan()));
        }
        assert!(cache.get("a").is_some());
        assert!(cache.get("c").is_some());

        cache.insert("d".to_string(), CachedPlan::new(make_test_plan()));

        assert!(
            cache.peek("b").is_none(),
            "b was least-recently-used and must be the eviction victim"
        );
        assert!(cache.peek("a").is_some());
        assert!(cache.peek("c").is_some());
        assert!(cache.peek("d").is_some());
    }

    #[test]
    fn active_entry_forces_replan_after_large_regression() {
        let mut cache = PlanCache::new(10);
        cache.insert("q1".to_string(), CachedPlan::new(make_test_plan()));

        cache.record_observation("q1", 10);
        cache.record_observation("q1", 10);
        cache.record_observation("q1", 500);

        assert!(cache.get("q1").is_none());
    }
}
