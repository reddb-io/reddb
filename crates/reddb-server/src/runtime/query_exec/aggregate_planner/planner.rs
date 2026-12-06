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
use super::integer_counts::IntegerCounts;
use super::scan::{AggregateRow, AggregateRowStream, ScanIterator, ScanRow};
use reddb_types::{value_to_canonical_key, CanonicalKey, Value};

/// Push-down GROUP BY accumulator. Retains one state per group, not per input.
pub struct AggregateQueryPlanner<'a> {
    ast: &'a AggregateQueryAst,
    groups: HashMap<GroupKey, (Value, GroupAccumulator)>,
    /// Signed integer keys and their counts share a bucket for a lone `COUNT(*)`.
    integer_counts: Option<IntegerCounts>,
    groups_max: usize,
}

impl<'a> AggregateQueryPlanner<'a> {
    pub fn new(ast: &'a AggregateQueryAst, groups_max: usize) -> Result<Self, PlanError> {
        validate_ast(ast)?;
        Ok(Self {
            ast,
            groups: HashMap::new(),
            integer_counts:
                matches!(ast.aggregates.as_slice(), [agg] if agg.op == AggregateOp::CountStar)
                    .then(IntegerCounts::new),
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
        if let Some(counts) = &mut self.integer_counts {
            if let Value::Integer(key) = group_key {
                return counts.push(key, self.groups.len(), self.groups_max);
            }
            counts.reserve_other_group(self.groups.len(), self.groups_max);
        }
        let count_next = self.group_count().saturating_add(1);
        let entry = self.groups.entry(canonical_group_key(&group_key));
        let (_, state) = admit_group(entry, count_next, self.groups_max)?
            .or_insert_with(|| (group_key, GroupAccumulator::new(&self.ast.aggregates)));
        state.accumulate(&self.ast.aggregates, inputs);
        Ok(())
    }

    fn group_count(&self) -> usize {
        self.groups.len() + self.integer_counts.as_ref().map_or(0, IntegerCounts::len)
    }

    pub fn finish(self) -> AggregateRowStream {
        AggregateRowStream::from_rows(self.finish_with(|group_key, values| AggregateRow {
            group_key,
            aggregate_values: values.collect(),
        }))
    }

    /// Project finalized groups into the caller's output layout as their state is consumed.
    pub(in crate::runtime::query_exec) fn finish_with<T>(
        mut self,
        mut project: impl FnMut(Value, &mut dyn ExactSizeIterator<Item = Value>) -> T,
    ) -> Vec<T> {
        if let Some(counts) = &mut self.integer_counts {
            counts.flush();
        }
        let mut emitted = Vec::with_capacity(self.group_count());
        if let Some(counts) = self.integer_counts {
            counts.for_each(|key, count| {
                super::accumulator::note_materialized();
                emitted.push(project(
                    Value::Integer(key),
                    &mut std::iter::once(Value::Integer(count as i64)),
                ));
            });
        }
        for (_, (group_value, acc)) in self.groups {
            emitted.push(project(group_value, &mut acc.finalize()));
        }
        emitted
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

pub(super) fn admit_group<K, V>(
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
