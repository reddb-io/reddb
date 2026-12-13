//! Aggregation Framework
//!
//! Provides aggregation functions for query results.
//!
//! # Supported Functions
//!
//! - **COUNT**: Count rows (including COUNT(*) and COUNT DISTINCT)
//! - **SUM**: Sum numeric values
//! - **AVG**: Average of numeric values
//! - **MIN**: Minimum value
//! - **MAX**: Maximum value
//! - **STDDEV**: Standard deviation
//! - **VARIANCE**: Statistical variance
//! - **PERCENTILE**: Nth percentile value
//!
//! # GROUP BY
//!
//! Aggregations can be grouped by one or more columns.
//! HAVING clause filters groups after aggregation.

use std::collections::HashMap;

use super::super::engine::binding::{Binding, Value, Var};
use super::value_compare::total_compare_values;

// ============================================================================
// Aggregator Trait
// ============================================================================

/// Trait for aggregation functions
pub trait Aggregator: Send + Sync {
    /// Process a single value
    fn accumulate(&mut self, value: Option<&Value>);

    /// Get the final aggregated result
    fn finalize(&self) -> Value;

    /// Reset for new group
    fn reset(&mut self);

    /// Create a fresh copy for a new group
    fn new_instance(&self) -> Box<dyn Aggregator>;

    /// Name of the aggregator
    fn name(&self) -> &'static str;
}

// ============================================================================
// COUNT Aggregator
// ============================================================================

/// COUNT aggregator
#[derive(Debug, Clone, Default)]
pub struct CountAggregator {
    count: i64,
    count_all: bool, // COUNT(*) vs COUNT(column)
}

impl CountAggregator {
    /// Create COUNT(*) aggregator
    pub fn count_all() -> Self {
        Self {
            count: 0,
            count_all: true,
        }
    }

    /// Create COUNT(column) aggregator (ignores nulls)
    pub fn count_column() -> Self {
        Self {
            count: 0,
            count_all: false,
        }
    }
}

impl Aggregator for CountAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        if self.count_all || (value.is_some() && !matches!(value, Some(Value::Null))) {
            self.count += 1;
        }
    }

    fn finalize(&self) -> Value {
        Value::Integer(self.count)
    }

    fn reset(&mut self) {
        self.count = 0;
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self {
            count: 0,
            count_all: self.count_all,
        })
    }

    fn name(&self) -> &'static str {
        "COUNT"
    }
}

// ============================================================================
// COUNT DISTINCT Aggregator
// ============================================================================

/// COUNT DISTINCT aggregator
#[derive(Debug, Clone, Default)]
pub struct CountDistinctAggregator {
    seen: std::collections::HashSet<String>,
}

impl CountDistinctAggregator {
    pub fn new() -> Self {
        Self {
            seen: std::collections::HashSet::new(),
        }
    }
}

impl Aggregator for CountDistinctAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        if let Some(v) = value {
            if !matches!(v, Value::Null) {
                self.seen.insert(value_to_string(v));
            }
        }
    }

    fn finalize(&self) -> Value {
        Value::Integer(self.seen.len() as i64)
    }

    fn reset(&mut self) {
        self.seen.clear();
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self::new())
    }

    fn name(&self) -> &'static str {
        "COUNT_DISTINCT"
    }
}

// ============================================================================
// SUM Aggregator
// ============================================================================

/// SUM aggregator
#[derive(Debug, Clone, Default)]
pub struct SumAggregator {
    sum: f64,
    has_value: bool,
    all_integers: bool,
}

impl SumAggregator {
    pub fn new() -> Self {
        Self {
            sum: 0.0,
            has_value: false,
            all_integers: true,
        }
    }
}

impl Aggregator for SumAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        if let Some(v) = value {
            match v {
                Value::Integer(i) => {
                    self.sum += *i as f64;
                    self.has_value = true;
                }
                Value::Float(f) => {
                    self.sum += *f;
                    self.has_value = true;
                    if f.fract() != 0.0 {
                        self.all_integers = false;
                    }
                }
                _ => {}
            }
        }
    }

    fn finalize(&self) -> Value {
        if self.has_value {
            if self.all_integers && self.sum.fract() == 0.0 {
                Value::Integer(self.sum as i64)
            } else {
                Value::Float(self.sum)
            }
        } else {
            Value::Null
        }
    }

    fn reset(&mut self) {
        self.sum = 0.0;
        self.has_value = false;
        self.all_integers = true;
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self::new())
    }

    fn name(&self) -> &'static str {
        "SUM"
    }
}

// ============================================================================
// AVG Aggregator
// ============================================================================

/// AVG aggregator
#[derive(Debug, Clone, Default)]
pub struct AvgAggregator {
    sum: f64,
    count: i64,
}

impl AvgAggregator {
    pub fn new() -> Self {
        Self { sum: 0.0, count: 0 }
    }
}

impl Aggregator for AvgAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        if let Some(v) = value {
            if let Some(n) = value_to_number(v) {
                self.sum += n;
                self.count += 1;
            }
        }
    }

    fn finalize(&self) -> Value {
        if self.count > 0 {
            Value::Float(self.sum / self.count as f64)
        } else {
            Value::Null
        }
    }

    fn reset(&mut self) {
        self.sum = 0.0;
        self.count = 0;
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self::new())
    }

    fn name(&self) -> &'static str {
        "AVG"
    }
}

// ============================================================================
// MIN Aggregator
// ============================================================================

fn update_extreme(slot: &mut Option<Value>, value: Option<&Value>, ord: std::cmp::Ordering) {
    let Some(v) = value.filter(|v| !matches!(v, Value::Null)) else {
        return;
    };
    if slot
        .as_ref()
        .is_none_or(|current| total_compare_values(v, current) == ord)
    {
        *slot = Some(v.clone());
    }
}

/// MIN aggregator
#[derive(Debug, Clone, Default)]
pub struct MinAggregator {
    min: Option<Value>,
}

impl MinAggregator {
    pub fn new() -> Self {
        Self { min: None }
    }
}

impl Aggregator for MinAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        update_extreme(&mut self.min, value, std::cmp::Ordering::Less);
    }

    fn finalize(&self) -> Value {
        self.min.clone().unwrap_or(Value::Null)
    }

    fn reset(&mut self) {
        self.min = None;
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self::new())
    }

    fn name(&self) -> &'static str {
        "MIN"
    }
}

/// MAX aggregator
#[derive(Debug, Clone, Default)]
pub struct MaxAggregator {
    max: Option<Value>,
}

impl MaxAggregator {
    pub fn new() -> Self {
        Self { max: None }
    }
}

impl Aggregator for MaxAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        update_extreme(&mut self.max, value, std::cmp::Ordering::Greater);
    }

    fn finalize(&self) -> Value {
        self.max.clone().unwrap_or(Value::Null)
    }

    fn reset(&mut self) {
        self.max = None;
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self::new())
    }

    fn name(&self) -> &'static str {
        "MAX"
    }
}

// ============================================================================
// SAMPLE Aggregator
// ============================================================================

/// SAMPLE aggregator (returns first non-null value)
#[derive(Debug, Clone, Default)]
pub struct SampleAggregator {
    value: Option<Value>,
}

impl SampleAggregator {
    pub fn new() -> Self {
        Self { value: None }
    }
}

impl Aggregator for SampleAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        if self.value.is_some() {
            return;
        }
        if let Some(v) = value {
            if !matches!(v, Value::Null) {
                self.value = Some(v.clone());
            }
        }
    }

    fn finalize(&self) -> Value {
        self.value.clone().unwrap_or(Value::Null)
    }

    fn reset(&mut self) {
        self.value = None;
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self::new())
    }

    fn name(&self) -> &'static str {
        "SAMPLE"
    }
}

// ============================================================================
// GROUP_CONCAT Aggregator
// ============================================================================

/// GROUP_CONCAT aggregator
#[derive(Debug, Clone)]
pub struct GroupConcatAggregator {
    separator: String,
    values: Vec<String>,
}

impl GroupConcatAggregator {
    pub fn new(separator: Option<String>) -> Self {
        Self {
            separator: separator.unwrap_or_else(|| " ".to_string()),
            values: Vec::new(),
        }
    }
}

impl Aggregator for GroupConcatAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        if let Some(v) = value {
            if !matches!(v, Value::Null) {
                self.values.push(value_to_string(v));
            }
        }
    }

    fn finalize(&self) -> Value {
        if self.values.is_empty() {
            Value::Null
        } else {
            Value::String(self.values.join(&self.separator))
        }
    }

    fn reset(&mut self) {
        self.values.clear();
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self::new(Some(self.separator.clone())))
    }

    fn name(&self) -> &'static str {
        "GROUP_CONCAT"
    }
}

// ============================================================================
// STDDEV Aggregator (Population Standard Deviation)
// ============================================================================

fn population_variance(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let n = values.len() as f64;
    let mean = values.iter().sum::<f64>() / n;
    Some(values.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n)
}

/// Standard deviation aggregator
#[derive(Debug, Clone, Default)]
pub struct StdDevAggregator {
    values: Vec<f64>,
}

impl StdDevAggregator {
    pub fn new() -> Self {
        Self { values: Vec::new() }
    }
}

impl Aggregator for StdDevAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        if let Some(n) = value.and_then(value_to_number) {
            self.values.push(n);
        }
    }

    fn finalize(&self) -> Value {
        population_variance(&self.values).map_or(Value::Null, |v| Value::Float(v.sqrt()))
    }

    fn reset(&mut self) {
        self.values.clear();
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self::new())
    }

    fn name(&self) -> &'static str {
        "STDDEV"
    }
}

/// Variance aggregator
#[derive(Debug, Clone, Default)]
pub struct VarianceAggregator {
    values: Vec<f64>,
}

impl VarianceAggregator {
    pub fn new() -> Self {
        Self { values: Vec::new() }
    }
}

impl Aggregator for VarianceAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        if let Some(n) = value.and_then(value_to_number) {
            self.values.push(n);
        }
    }

    fn finalize(&self) -> Value {
        population_variance(&self.values).map_or(Value::Null, Value::Float)
    }

    fn reset(&mut self) {
        self.values.clear();
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self::new())
    }

    fn name(&self) -> &'static str {
        "VARIANCE"
    }
}

// ============================================================================
// PERCENTILE Aggregator
// ============================================================================

/// Percentile aggregator
#[derive(Debug, Clone)]
pub struct PercentileAggregator {
    values: Vec<f64>,
    percentile: f64, // 0.0 to 1.0 (e.g., 0.5 for median)
}

impl PercentileAggregator {
    pub fn new(percentile: f64) -> Self {
        Self {
            values: Vec::new(),
            percentile: percentile.clamp(0.0, 1.0),
        }
    }

    /// Create median aggregator (50th percentile)
    pub fn median() -> Self {
        Self::new(0.5)
    }
}

impl Aggregator for PercentileAggregator {
    fn accumulate(&mut self, value: Option<&Value>) {
        if let Some(v) = value {
            if let Some(n) = value_to_number(v) {
                self.values.push(n);
            }
        }
    }

    fn finalize(&self) -> Value {
        if self.values.is_empty() {
            return Value::Null;
        }

        let mut sorted = self.values.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let index = (self.percentile * (sorted.len() - 1) as f64).round() as usize;
        Value::Float(sorted[index])
    }

    fn reset(&mut self) {
        self.values.clear();
    }

    fn new_instance(&self) -> Box<dyn Aggregator> {
        Box::new(Self::new(self.percentile))
    }

    fn name(&self) -> &'static str {
        "PERCENTILE"
    }
}

// ============================================================================
// GROUP BY Executor
// ============================================================================

/// Definition of an aggregation to compute
pub struct AggregationDef {
    /// Source variable to aggregate
    pub source_var: Var,
    /// Result variable name
    pub result_var: Var,
    /// Aggregator factory
    pub aggregator: Box<dyn Aggregator>,
}

impl std::fmt::Debug for AggregationDef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AggregationDef")
            .field("source_var", &self.source_var)
            .field("result_var", &self.result_var)
            .field("aggregator", &self.aggregator.name())
            .finish()
    }
}

/// Soft memory cap for in-process hash aggregation.
///
/// When the groups HashMap grows beyond this threshold, an OOM-guard
/// warning fires. Full spill-to-disk requires changing the calling
/// convention to a row-at-a-time streaming API (tracked separately).
#[cfg(debug_assertions)]
const WORK_MEM_BYTES: usize = 64 * 1024 * 1024; // 64 MiB

/// Estimated heap cost per group entry in the streaming HashMap.
///
/// In practice each entry holds:
///   - a String group-key (~32 B avg)
///   - group key Var/Value pairs (~64 B)
///   - one Box<dyn Aggregator> per agg_def (~64 B each, assume ≤4 defs → ~256 B)
///
/// 512 B is deliberately conservative to avoid premature eviction
/// in the common case.
#[cfg(debug_assertions)]
const AVG_GROUP_ENTRY_BYTES: usize = 512;

/// 1-pass streaming GROUP BY.
///
/// Previous implementation accumulated ALL input bindings per group
/// (`HashMap<String, Vec<Binding>>`), then ran aggregations in a
/// second pass. Memory cost: O(input_rows) in the groups map.
///
/// This version keeps only the incremental aggregation state per group
/// — one `Box<dyn Aggregator>` per `AggregationDef`. Memory cost drops
/// to O(distinct_groups × agg_defs), which is dramatically lower for
/// high-cardinality inputs with few distinct groups.
pub fn execute_group_by(
    bindings: Vec<Binding>,
    group_vars: &[Var],
    aggregations: &[AggregationDef],
) -> Vec<Binding> {
    // Each entry: (snapshot of group-key values from first binding,
    //              incremental aggregator state for each agg_def)
    let mut groups: HashMap<String, (Binding, Vec<Box<dyn Aggregator>>)> = HashMap::new();

    // Reused scratch buffer for the group key. Rows falling into an existing
    // group only borrow it for the lookup, so the key String is cloned once
    // per *distinct* group (on insert) rather than once per row.
    let mut scratch = String::with_capacity(64);

    for binding in &bindings {
        scratch.clear();
        write_group_key(binding, group_vars, &mut scratch);
        if !groups.contains_key(scratch.as_str()) {
            // New group: capture group key values once from this first binding.
            let mut key_binding = Binding::empty();
            for var in group_vars {
                if let Some(value) = binding.get(var) {
                    let partial = Binding::one(var.clone(), value.clone());
                    key_binding = key_binding.merge(&partial).unwrap_or(key_binding);
                }
            }
            // Allocate one fresh aggregator instance per agg def.
            let agg_instances = aggregations
                .iter()
                .map(|a| a.aggregator.new_instance())
                .collect();
            groups.insert(scratch.clone(), (key_binding, agg_instances));
        }
        let entry = groups
            .get_mut(scratch.as_str())
            .expect("group inserted above when absent");

        // Accumulate each aggregation in a single pass over the binding.
        for (i, agg_def) in aggregations.iter().enumerate() {
            entry.1[i].accumulate(binding.get(&agg_def.source_var));
        }

        // Memory guard: O(1) check, avoids estimating actual heap usage.
        // When the number of distinct groups × avg cost exceeds WORK_MEM,
        // we've likely exhausted the intended budget. For now we continue
        // (the data is already in memory via the input Vec<Binding>) but
        // emit a debug trace so operators can see when this fires.
        #[cfg(debug_assertions)]
        if groups.len() * AVG_GROUP_ENTRY_BYTES > WORK_MEM_BYTES {
            // Only log once — on entry count crossing the threshold,
            // not on every subsequent row.
            static WARNED: std::sync::atomic::AtomicBool =
                std::sync::atomic::AtomicBool::new(false);
            if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
                eprintln!(
                    "[reddb] hash-agg: {} distinct groups × {} B ≈ {} MiB exceeds WORK_MEM {}  MiB; \
                     disk spill not yet wired — upgrade calling convention to streaming for OOM safety",
                    groups.len(),
                    AVG_GROUP_ENTRY_BYTES,
                    (groups.len() * AVG_GROUP_ENTRY_BYTES) / (1024 * 1024),
                    WORK_MEM_BYTES / (1024 * 1024),
                );
            }
        }
    }

    // Finalize: emit one output Binding per distinct group.
    let mut results = Vec::with_capacity(groups.len());
    for (_, (key_binding, agg_instances)) in groups {
        let mut result = key_binding;
        for (i, agg_def) in aggregations.iter().enumerate() {
            let agg_result = agg_instances[i].finalize();
            let partial = Binding::one(agg_def.result_var.clone(), agg_result);
            result = result.merge(&partial).unwrap_or(result);
        }
        results.push(result);
    }
    results
}

/// Execute HAVING clause (filter on aggregated results)
pub fn execute_having<F>(bindings: Vec<Binding>, predicate: F) -> Vec<Binding>
where
    F: Fn(&Binding) -> bool,
{
    bindings.into_iter().filter(|b| predicate(b)).collect()
}

// ============================================================================
// Helper Functions
// ============================================================================

/// Format a single `Value` as a String. **Cold path** — used by
/// non-hot consumers like GROUP_CONCAT result formatting. The
/// hot group-by key path inlines this logic into a shared buffer
/// in [`write_group_key`] to avoid per-row allocations.
fn value_to_string(value: &Value) -> String {
    match value {
        Value::Node(id) => format!("node:{}", id),
        Value::Edge(id) => format!("edge:{}", id),
        Value::String(s) => s.clone(),
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::Uri(u) => u.clone(),
        Value::Null => "null".to_string(),
    }
}

/// Build a group-by key for one row into a caller-provided buffer.
///
/// **Hot path** — called once per row in `execute_group_by`. The caller
/// reuses a single scratch `String` across all rows (clearing it before
/// each call), so rows landing in an existing group allocate nothing:
/// the buffer is only cloned when a *new* group is inserted. Everything
/// for one key is written into the shared buffer with no intermediate
/// per-value String allocations.
#[doc(hidden)]
pub fn write_group_key(binding: &Binding, group_vars: &[Var], key: &mut String) {
    use std::fmt::Write;
    for (i, var) in group_vars.iter().enumerate() {
        if i > 0 {
            key.push('|');
        }
        key.push_str(var.name());
        key.push('=');
        match binding.get(var) {
            None => key.push_str("NULL"),
            Some(Value::Null) => key.push_str("null"),
            Some(Value::String(s)) => key.push_str(s),
            Some(Value::Integer(n)) => {
                let _ = write!(key, "{n}");
            }
            Some(Value::Float(f)) => {
                let _ = write!(key, "{f}");
            }
            Some(Value::Boolean(b)) => {
                let _ = write!(key, "{b}");
            }
            Some(Value::Node(id)) => {
                key.push_str("node:");
                key.push_str(id);
            }
            Some(Value::Edge(id)) => {
                key.push_str("edge:");
                key.push_str(id);
            }
            Some(Value::Uri(u)) => key.push_str(u),
        }
    }
}

fn value_to_number(value: &Value) -> Option<f64> {
    match value {
        Value::Integer(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

// ============================================================================
// Aggregator Factory
// ============================================================================

/// Create an aggregator by name
pub fn create_aggregator(name: &str) -> Option<Box<dyn Aggregator>> {
    match name.to_uppercase().as_str() {
        "COUNT" => Some(Box::new(CountAggregator::count_all())),
        "COUNT_COLUMN" => Some(Box::new(CountAggregator::count_column())),
        "COUNT_DISTINCT" => Some(Box::new(CountDistinctAggregator::new())),
        "SUM" => Some(Box::new(SumAggregator::new())),
        "AVG" => Some(Box::new(AvgAggregator::new())),
        "MIN" => Some(Box::new(MinAggregator::new())),
        "MAX" => Some(Box::new(MaxAggregator::new())),
        "STDDEV" => Some(Box::new(StdDevAggregator::new())),
        "VARIANCE" => Some(Box::new(VarianceAggregator::new())),
        "MEDIAN" => Some(Box::new(PercentileAggregator::median())),
        "SAMPLE" => Some(Box::new(SampleAggregator::new())),
        "GROUP_CONCAT" => Some(Box::new(GroupConcatAggregator::new(None))),
        _ => None,
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn make_binding(pairs: &[(&str, Value)]) -> Binding {
        let Some((first, rest)) = pairs.split_first() else {
            return Binding::empty();
        };
        rest.iter().fold(
            Binding::one(Var::new(first.0), first.1.clone()),
            |acc, (k, v)| {
                let next = Binding::one(Var::new(k), v.clone());
                acc.merge(&next).unwrap_or(acc)
            },
        )
    }

    fn run_agg(mut agg: impl Aggregator, vals: &[Option<Value>]) -> Value {
        for v in vals {
            agg.accumulate(v.as_ref());
        }
        agg.finalize()
    }

    #[test]
    fn test_count() {
        let vals = [
            Some(Value::Integer(1)),
            Some(Value::Integer(2)),
            None,
            Some(Value::Null),
        ];
        assert_eq!(
            run_agg(CountAggregator::count_all(), &vals),
            Value::Integer(4)
        );
    }

    #[test]
    fn test_count_column() {
        let vals = [
            Some(Value::Integer(1)),
            None,
            Some(Value::Null),
            Some(Value::Integer(2)),
        ];
        assert_eq!(
            run_agg(CountAggregator::count_column(), &vals),
            Value::Integer(2)
        );
    }

    #[test]
    fn test_sum() {
        let vals = [
            Some(Value::Integer(10)),
            Some(Value::Float(5.5)),
            Some(Value::Integer(4)),
        ];
        assert_eq!(run_agg(SumAggregator::new(), &vals), Value::Float(19.5));
    }

    #[test]
    fn test_avg() {
        let vals = [
            Some(Value::Integer(10)),
            Some(Value::Integer(20)),
            Some(Value::Integer(30)),
        ];
        assert_eq!(run_agg(AvgAggregator::new(), &vals), Value::Float(20.0));
    }

    #[test]
    fn test_min_max() {
        let vals: Vec<_> = [5, 2, 8, 1, 9]
            .into_iter()
            .map(|v| Some(Value::Integer(v)))
            .collect();
        assert_eq!(run_agg(MinAggregator::new(), &vals), Value::Integer(1));
        assert_eq!(run_agg(MaxAggregator::new(), &vals), Value::Integer(9));
    }

    #[test]
    fn test_count_distinct() {
        let vals: Vec<_> = ["a", "b", "a", "c"]
            .into_iter()
            .map(|s| Some(Value::String(s.to_string())))
            .collect();
        assert_eq!(
            run_agg(CountDistinctAggregator::new(), &vals),
            Value::Integer(3)
        );
    }

    #[test]
    fn test_group_by() {
        let bindings: Vec<_> = [
            ("Sales", 50000),
            ("Sales", 60000),
            ("Engineering", 80000),
            ("Engineering", 90000),
        ]
        .into_iter()
        .map(|(d, s)| {
            make_binding(&[
                ("dept", Value::String(d.to_string())),
                ("salary", Value::Integer(s)),
            ])
        })
        .collect();
        let aggs = vec![
            AggregationDef {
                source_var: Var::new("salary"),
                result_var: Var::new("total"),
                aggregator: Box::new(SumAggregator::new()),
            },
            AggregationDef {
                source_var: Var::new("salary"),
                result_var: Var::new("count"),
                aggregator: Box::new(CountAggregator::count_all()),
            },
        ];
        let results = execute_group_by(bindings, &[Var::new("dept")], &aggs);
        assert_eq!(results.len(), 2);
        let sales = results
            .iter()
            .find(|b| b.get(&Var::new("dept")) == Some(&Value::String("Sales".to_string())))
            .expect("Sales group not found");
        assert_eq!(sales.get(&Var::new("total")), Some(&Value::Integer(110000)));
        assert_eq!(sales.get(&Var::new("count")), Some(&Value::Integer(2)));
    }

    #[test]
    fn test_percentile() {
        let vals: Vec<_> = (1..=9).map(|v| Some(Value::Integer(v))).collect();
        assert_eq!(
            run_agg(PercentileAggregator::median(), &vals),
            Value::Float(5.0)
        );
    }
}
