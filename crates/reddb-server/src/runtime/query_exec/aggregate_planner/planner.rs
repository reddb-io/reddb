//! [`AggregateQueryPlanner::plan`] entry point.
//!
//! Single-column hash GROUP BY. Per-row work is:
//!
//! 1. Fetch next [`super::ScanRow`] from the iterator.
//! 2. Count signed integer keys directly for a lone `COUNT(*)`.
//! 3. For other keys or aggregates, fold inputs into the accumulator
//!    indexed by the canonical key.
//!
//! The full per-row record is never materialised — only the
//! aggregate inputs the AST referenced. After the scan ends every
//! group is finalised (one [`Value::*`] per aggregate slot) and
//! returned as an [`super::AggregateRowStream`].

use std::collections::{hash_map::Entry, HashMap, HashSet};

use super::accumulator::GroupAccumulator;
use super::ast::{AggregateOp, AggregateQueryAst, PlanError};
use super::scan::{AggregateRow, AggregateRowStream, ScanIterator, ScanRow};
use reddb_types::{value_to_canonical_key, CanonicalKey, Value};

/// Push-down GROUP BY accumulator. Retains one state per group, not per input.
pub struct AggregateQueryPlanner<'a> {
    ast: &'a AggregateQueryAst,
    groups: HashMap<GroupKey, (Value, GroupAccumulator)>,
    /// Signed integer keys and their counts share a bucket for a lone `COUNT(*)`.
    integer_counts: Option<HashMap<i64, u64>>,
    partitioned: Option<PartitionedCounts>,
    groups_max: usize,
}

impl<'a> AggregateQueryPlanner<'a> {
    pub fn new(ast: &'a AggregateQueryAst, groups_max: usize) -> Result<Self, PlanError> {
        validate_ast(ast)?;
        let count_only =
            matches!(ast.aggregates.as_slice(), [agg] if agg.op == AggregateOp::CountStar);
        Ok(Self {
            ast,
            groups: HashMap::new(),
            integer_counts: count_only.then(HashMap::new),
            partitioned: (count_only && std::env::var_os("REDDB_BENCH_PARTITION_COUNT").is_some())
                .then(PartitionedCounts::new),
            groups_max,
        })
    }

    /// Fold an input immediately. Reject a new group before allocating its
    /// accumulator, so a cardinality ceiling stops the source scan itself.
    pub fn push(&mut self, row: ScanRow) -> Result<(), PlanError> {
        self.push_inputs(row.group_key, &row.agg_inputs)
    }

    /// Borrow reusable input slots; only a new group's key and accumulator are retained.
    pub fn push_inputs(&mut self, group_key: Value, inputs: &[Value]) -> Result<(), PlanError> {
        if let Some(partitioned) = &mut self.partitioned {
            if let Value::Integer(key) = group_key {
                return partitioned.push(key, self.groups.len(), self.groups_max);
            }
            partitioned.flush();
        }
        let count_next = self.group_count().saturating_add(1);
        if let (Some(counts), Value::Integer(key)) = (&mut self.integer_counts, &group_key) {
            *admit_group(counts.entry(*key), count_next, self.groups_max)?.or_default() += 1;
            return Ok(());
        }
        let entry = self.groups.entry(canonical_group_key(&group_key));
        let (_, state) = admit_group(entry, count_next, self.groups_max)?
            .or_insert_with(|| (group_key, GroupAccumulator::new(&self.ast.aggregates)));
        state.accumulate(&self.ast.aggregates, inputs);
        Ok(())
    }

    fn group_count(&self) -> usize {
        self.groups.len()
            + self.integer_counts.as_ref().map_or(0, HashMap::len)
            + self.partitioned.as_ref().map_or(0, |p| p.distinct)
    }

    pub fn finish(mut self) -> AggregateRowStream {
        if let Some(p) = &mut self.partitioned {
            p.flush();
        }
        let mut emitted = Vec::with_capacity(self.group_count());
        let partitions = self
            .partitioned
            .into_iter()
            .flat_map(|p| p.buckets)
            .map(|b| b.counts);
        for counts in self.integer_counts.into_iter().chain(partitions) {
            for (key, count) in counts {
                super::accumulator::note_materialized();
                emitted.push(AggregateRow {
                    group_key: Value::Integer(key),
                    aggregate_values: vec![Value::Integer(count as i64)],
                });
            }
        }
        for (_, (group_value, acc)) in self.groups {
            emitted.push(AggregateRow {
                group_key: group_value,
                aggregate_values: acc.finalize(),
            });
        }
        AggregateRowStream::from_rows(emitted)
    }

    /// Iterator adapter for callers whose source is already pull-based.
    pub fn plan<S: ScanIterator>(
        ast: &'a AggregateQueryAst,
        mut scan: S,
    ) -> Result<AggregateRowStream, PlanError> {
        let mut planner = Self::new(ast, usize::MAX)?;
        while let Some(row) = scan.next_row() {
            planner.push(row)?;
        }
        Ok(planner.finish())
    }
}

#[derive(Default)]
struct CountBucket {
    keys: Vec<i64>,
    counts: HashMap<i64, u64>,
}

struct PartitionedCounts {
    buckets: Vec<CountBucket>,
    pending: usize,
    distinct: usize,
}

impl PartitionedCounts {
    fn new() -> Self {
        Self {
            buckets: (0..256).map(|_| CountBucket::default()).collect(),
            pending: 0,
            distinct: 0,
        }
    }

    fn push(&mut self, key: i64, other_groups: usize, limit: usize) -> Result<(), PlanError> {
        let partition = ((key as u64).wrapping_mul(0x9e3779b97f4a7c15) >> 56) as usize;
        let bucket = &mut self.buckets[partition];
        let available = limit - other_groups - self.distinct;
        if available == 0 {
            let count = bucket
                .counts
                .get_mut(&key)
                .ok_or(PlanError::GroupLimitExceeded {
                    limit,
                    current: limit.saturating_add(1),
                })?;
            *count += 1;
            return Ok(());
        }
        bucket.keys.push(key);
        self.pending += 1;
        // Even if every pending key is new, the first inadmissible group
        // must be rejected on the same input row as the streaming operator.
        if self.pending == available.min(262_144) {
            self.flush();
        }
        Ok(())
    }

    fn flush(&mut self) {
        if self.pending == 0 {
            return;
        }
        for bucket in &mut self.buckets {
            let before = bucket.counts.len();
            for key in bucket.keys.drain(..) {
                *bucket.counts.entry(key).or_default() += 1;
            }
            self.distinct += bucket.counts.len() - before;
        }
        self.pending = 0;
    }
}

fn admit_group<K, V>(
    entry: Entry<'_, K, V>,
    current: usize,
    limit: usize,
) -> Result<Entry<'_, K, V>, PlanError> {
    if current > limit && matches!(entry, Entry::Vacant(_)) {
        return Err(PlanError::GroupLimitExceeded { limit, current });
    }
    Ok(entry)
}

/// Plan-time validation. Cheap, runs once before the scan.
fn validate_ast(ast: &AggregateQueryAst) -> Result<(), PlanError> {
    if ast.aggregates.is_empty() {
        return Err(PlanError::NoAggregates);
    }
    let mut seen = HashSet::with_capacity(ast.aggregates.len());
    for agg in &ast.aggregates {
        if !seen.insert(agg.output_name.as_str()) {
            return Err(PlanError::DuplicateOutputName(agg.output_name.clone()));
        }
    }
    Ok(())
}

/// Hashable group key. `CanonicalKey` covers most types; the
/// fallback for non-canonicalisable values (non-finite floats,
/// vectors) is a sentinel — they can still group, they just can't
/// be range-indexed. The fallback is mostly defensive: production
/// queries rarely group by floats.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum GroupKey {
    Canonical(CanonicalKey),
    /// Best-effort key for `Value`s that don't canonicalise. The
    /// `String` is the value's display rendering — collisions are
    /// possible but vanishingly unlikely for real data; this only
    /// fires for vector / non-finite-float groupings, which the
    /// scope notes flag as out-of-scope anyway.
    Fallback(String),
}

fn canonical_group_key(value: &Value) -> GroupKey {
    match value_to_canonical_key(value) {
        Some(k) => GroupKey::Canonical(k),
        None => GroupKey::Fallback(format!("{:?}", value)),
    }
}

/// Reachable from sibling files — the dispatcher needs to know
/// whether an [`AggregateOp`] is supported before lowering.
pub(crate) fn op_is_supported(op: AggregateOp) -> bool {
    matches!(
        op,
        AggregateOp::CountStar
            | AggregateOp::CountColumn
            | AggregateOp::Sum
            | AggregateOp::Avg
            | AggregateOp::Min
            | AggregateOp::Max
    )
}
