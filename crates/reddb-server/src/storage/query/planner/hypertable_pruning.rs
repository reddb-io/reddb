//! Hypertable chunk pruning for the SELECT planner.
//!
//! Phase 0 of PRD #850 — *activate* the dormant partition-pruning
//! primitive for hypertables. The machinery already exists
//! ([`super::partition_pruning`] + the per-chunk time bounds tracked by
//! [`HypertableRegistry`](crate::storage::timeseries::HypertableRegistry))
//! but nothing in the SELECT path consulted it, so every query against a
//! hypertable scanned every chunk.
//!
//! This module is the bridge: given a hypertable's spec, its chunk set,
//! and the SELECT `WHERE` clause, it returns only the chunks whose
//! declared `[start_ns, end_ns)` interval can contain a row the temporal
//! predicate admits. Chunks proven disjoint from the predicate window are
//! dropped; everything else is kept.
//!
//! **Soundness contract** — the pruner never drops a chunk that could
//! hold a matching row. A row in chunk `C` carries a timestamp inside
//! `[C.start_ns, C.end_ns_exclusive)`; if any timestamp in that interval
//! satisfies the predicate, `C` is kept. When the `WHERE` clause does not
//! constrain the time column (or uses a shape the lowering can't reason
//! about), the pruner is conservative and keeps every chunk — exactly the
//! Timescale / Postgres contract.

use crate::storage::timeseries::{ChunkMeta, HypertableSpec};
use reddb_engine::storage::metadata_codec::SealedTimeFilter;
use reddb_rql::ast::{CompareOp, FieldRef, Filter};
use reddb_types::Value;

use super::partition_pruning::{
    prune_range, PruneKind, PruneOp, PrunePartitioning, PrunePredicate, PruneValue, RangeChild,
};

/// Stable per-chunk name used to thread results through the generic
/// range pruner. `start_ns` is unique within a hypertable, so this is a
/// 1:1 key back to the originating [`ChunkMeta`].
fn chunk_name(chunk: &ChunkMeta) -> String {
    format!("{}:{}", chunk.id.hypertable, chunk.id.start_ns)
}

/// Column a `FieldRef` targets, when it is a plain column / property
/// reference. A hypertable time predicate lowers to a bare `TableColumn`.
fn field_column(field: &FieldRef) -> Option<&str> {
    match field {
        FieldRef::TableColumn { column, .. } => Some(column.as_str()),
        FieldRef::NodeProperty { property, .. } | FieldRef::EdgeProperty { property, .. } => {
            Some(property.as_str())
        }
        FieldRef::NodeId { .. } => None,
    }
}

/// Lower an integer-shaped time value. The time axis is unix-ns
/// `BIGINT`, so only integer variants are actionable; anything else
/// yields `None`, which makes the enclosing predicate `Opaque` (keep
/// every chunk) — conservative and correct.
fn int_value(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(n) | Value::Timestamp(n) | Value::Duration(n) => Some(*n),
        Value::UnsignedInteger(n) => i64::try_from(*n).ok(),
        _ => None,
    }
}

fn map_op(op: CompareOp) -> PruneOp {
    match op {
        CompareOp::Eq => PruneOp::Eq,
        CompareOp::Ne => PruneOp::NotEq,
        CompareOp::Lt => PruneOp::Lt,
        CompareOp::Le => PruneOp::LtEq,
        CompareOp::Gt => PruneOp::Gt,
        CompareOp::Ge => PruneOp::GtEq,
    }
}

/// Lower the runtime `Filter` AST to the pruner's [`PrunePredicate`],
/// keeping only the fragments that reference `time_column`. Any shape we
/// can't act on (a predicate on another column, a `LIKE`, a `NOT`, a
/// non-integer literal) collapses to `Opaque`, which the pruner reads as
/// "every chunk possibly matches".
fn lower_filter(filter: &Filter, time_column: &str) -> PrunePredicate {
    match filter {
        Filter::Compare { field, op, value } => match (field_column(field), int_value(value)) {
            (Some(col), Some(v)) if col == time_column => PrunePredicate::Compare {
                column: time_column.to_string(),
                op: map_op(*op),
                value: PruneValue::Int(v),
            },
            _ => PrunePredicate::Opaque,
        },
        Filter::Between { field, low, high } => {
            match (field_column(field), int_value(low), int_value(high)) {
                (Some(col), Some(lo), Some(hi)) if col == time_column => PrunePredicate::And(vec![
                    PrunePredicate::Compare {
                        column: time_column.to_string(),
                        op: PruneOp::GtEq,
                        value: PruneValue::Int(lo),
                    },
                    PrunePredicate::Compare {
                        column: time_column.to_string(),
                        op: PruneOp::LtEq,
                        value: PruneValue::Int(hi),
                    },
                ]),
                _ => PrunePredicate::Opaque,
            }
        }
        Filter::In { field, values } => match field_column(field) {
            Some(col) if col == time_column => {
                let lowered: Option<Vec<PruneValue>> = values
                    .iter()
                    .map(|v| int_value(v).map(PruneValue::Int))
                    .collect();
                match lowered {
                    Some(vs) if !vs.is_empty() => PrunePredicate::In {
                        column: time_column.to_string(),
                        values: vs,
                    },
                    // A non-integer member taints the set — keep all.
                    _ => PrunePredicate::Opaque,
                }
            }
            _ => PrunePredicate::Opaque,
        },
        Filter::And(a, b) => PrunePredicate::And(vec![
            lower_filter(a, time_column),
            lower_filter(b, time_column),
        ]),
        Filter::Or(a, b) => PrunePredicate::Or(vec![
            lower_filter(a, time_column),
            lower_filter(b, time_column),
        ]),
        // NOT / LIKE / IS NULL / field-to-field / opaque expressions all
        // stay conservative.
        _ => PrunePredicate::Opaque,
    }
}

/// Return the subset of `chunks` that may contain a row matching
/// `filter`'s temporal predicate.
///
/// * `filter == None` (no `WHERE`) → every chunk is kept.
/// * a `WHERE` that doesn't constrain the time column → every chunk is
///   kept (conservative).
/// * a temporal predicate → only chunks whose `[start_ns, end_ns)`
///   interval overlaps the predicate window survive.
///
/// Ordering mirrors the input `chunks` slice.
pub fn prune_hypertable_chunks(
    spec: &HypertableSpec,
    chunks: &[ChunkMeta],
    filter: Option<&Filter>,
) -> Vec<ChunkMeta> {
    let Some(filter) = filter else {
        return chunks.to_vec();
    };
    let predicate = lower_filter(filter, &spec.time_column);
    // No actionable temporal constraint → nothing to prune.
    if matches!(predicate, PrunePredicate::Opaque) {
        return chunks.to_vec();
    }

    let partitioning = PrunePartitioning {
        kind: PruneKind::Range,
        column: spec.time_column.clone(),
    };
    let children: Vec<RangeChild> = chunks
        .iter()
        .map(|c| RangeChild {
            name: chunk_name(c),
            low: Some(PruneValue::Int(c.id.start_ns as i64)),
            high_exclusive: Some(PruneValue::Int(c.end_ns_exclusive as i64)),
        })
        .collect();

    let kept: std::collections::HashSet<String> = prune_range(&partitioning, &children, &predicate)
        .into_iter()
        .collect();

    chunks
        .iter()
        .filter(|c| kept.contains(&chunk_name(c)))
        .cloned()
        .collect()
}

/// Smallest `[lo, hi)` nanosecond window that contains every kept
/// chunk's declared interval, or `None` when `kept` is empty.
///
/// A `None` return is the planner's signal that *no* chunk overlaps the
/// predicate, so the scan can be skipped entirely — there is provably no
/// matching row. A `Some((lo, hi))` window is a superset of every kept
/// chunk and therefore of every row the predicate admits, so a caller
/// may use it to bound the physical scan without dropping a match.
pub fn kept_scan_bounds(kept: &[ChunkMeta]) -> Option<(u64, u64)> {
    if kept.is_empty() {
        return None;
    }
    let mut lo = u64::MAX;
    let mut hi = 0u64;
    for c in kept {
        lo = lo.min(c.id.start_ns);
        hi = hi.max(c.end_ns_exclusive);
    }
    Some((lo, hi))
}

/// Necessary (sound superset) temporal bounds derived from a `WHERE` filter
/// strictly for chunk/block **pruning** (`B-79a`).
///
/// Unlike [`sealed_time_filter`] — which proves that every row inside the
/// returned `[start_ns, end_ns]` interval satisfies the entire `WHERE` clause
/// without row re-evaluation — [`NecessaryTimeBounds`] only proves that rows
/// *outside* `[low, high]` cannot satisfy `WHERE`.
///
/// Whenever `residual_required` is `true`, callers **MUST** re-evaluate the
/// full `WHERE` predicate on every surviving row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NecessaryTimeBounds {
    pub low: i128,
    pub high: i128,
    pub residual_required: bool,
}

/// Pruning-only native time window paired with its mandatory residual-check flag.
#[derive(Clone, Copy)]
pub struct PruningTimeFilter<'a> {
    pub filter: SealedTimeFilter<'a>,
    pub residual_required: bool,
}

/// Derive necessary temporal bounds for chunk/block pruning WITH explicit
/// residual-predicate tracking (`B-79a`).
///
/// - For `AND(lhs, rhs)`: intersects known time bounds whenever **either** side
///   yields a necessary time bound (so `device_id = d AND ts >= t` extracts
///   `ts >= t` with `residual_required = true`).
/// - For `OR(lhs, rhs)`: returns the union hull **only** when **both** branches
///   yield safe time bounds, and always marks `residual_required = true`.
/// - Never alters [`sealed_time_filter`] / [`integer_time_bounds`], which remain
///   strict exact-sufficiency proofs for sealed aggregate reductions.
pub fn necessary_time_bounds(
    filter: &Filter,
    column: &str,
    qualifier: &str,
) -> Option<NecessaryTimeBounds> {
    let is_time_column = |field: &FieldRef| match field {
        FieldRef::TableColumn {
            table,
            column: field,
        } => field == column && (table.is_empty() || table == qualifier),
        _ => false,
    };
    let integer = |value: &Value| match value {
        Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n) | Value::Duration(n) => {
            Some(i128::from(*n))
        }
        Value::UnsignedInteger(n) => Some(i128::from(*n)),
        _ => None,
    };
    necessary_bounds(filter, &is_time_column, &integer)
}

/// The times that whole numbers in `filter` leave possible for a point of a
/// time series. A moment of another type can have another unit, so it gives no
/// bounds.
pub(crate) fn point_time_bounds(filter: &Filter, qualifiers: &[&str]) -> Option<(i128, i128)> {
    let is_time = |field: &FieldRef| match field {
        FieldRef::TableColumn { table, column } => {
            matches!(column.as_str(), "timestamp" | "timestamp_ns" | "time")
                && (table.is_empty() || qualifiers.contains(&table.as_str()))
        }
        _ => false,
    };
    let integer = |value: &Value| match value {
        Value::Integer(n) | Value::BigInt(n) => Some(i128::from(*n)),
        Value::UnsignedInteger(n) => Some(i128::from(*n)),
        _ => None,
    };
    necessary_bounds(filter, &is_time, &integer).map(|bounds| (bounds.low, bounds.high))
}

fn necessary_bounds(
    filter: &Filter,
    is_time: &dyn Fn(&FieldRef) -> bool,
    integer: &dyn Fn(&Value) -> Option<i128>,
) -> Option<NecessaryTimeBounds> {
    match filter {
        Filter::Compare { field, op, value } => {
            if !is_time(field) {
                return None;
            }
            let value = integer(value)?;
            match op {
                CompareOp::Eq => Some(NecessaryTimeBounds {
                    low: value,
                    high: value,
                    residual_required: false,
                }),
                CompareOp::Ne => None,
                CompareOp::Lt => Some(NecessaryTimeBounds {
                    low: i128::MIN,
                    high: value - 1,
                    residual_required: false,
                }),
                CompareOp::Le => Some(NecessaryTimeBounds {
                    low: i128::MIN,
                    high: value,
                    residual_required: false,
                }),
                CompareOp::Gt => Some(NecessaryTimeBounds {
                    low: value + 1,
                    high: i128::MAX,
                    residual_required: false,
                }),
                CompareOp::Ge => Some(NecessaryTimeBounds {
                    low: value,
                    high: i128::MAX,
                    residual_required: false,
                }),
            }
        }
        Filter::Between { field, low, high } => {
            if !is_time(field) {
                return None;
            }
            Some(NecessaryTimeBounds {
                low: integer(low)?,
                high: integer(high)?,
                residual_required: false,
            })
        }
        Filter::In { field, values } => {
            if !is_time(field) || values.is_empty() {
                return None;
            }
            let mut min_v = i128::MAX;
            let mut max_v = i128::MIN;
            for value in values {
                let v = integer(value)?;
                min_v = min_v.min(v);
                max_v = max_v.max(v);
            }
            Some(NecessaryTimeBounds {
                low: min_v,
                high: max_v,
                residual_required: values.len() > 1,
            })
        }
        Filter::And(a, b) => {
            let lhs = necessary_bounds(a, is_time, integer);
            let rhs = necessary_bounds(b, is_time, integer);
            match (lhs, rhs) {
                (Some(ab), Some(bb)) => Some(NecessaryTimeBounds {
                    low: ab.low.max(bb.low),
                    high: ab.high.min(bb.high),
                    residual_required: ab.residual_required || bb.residual_required,
                }),
                (Some(ab), None) => Some(NecessaryTimeBounds {
                    low: ab.low,
                    high: ab.high,
                    residual_required: true,
                }),
                (None, Some(bb)) => Some(NecessaryTimeBounds {
                    low: bb.low,
                    high: bb.high,
                    residual_required: true,
                }),
                (None, None) => None,
            }
        }
        Filter::Or(a, b) => {
            let ab = necessary_bounds(a, is_time, integer)?;
            let bb = necessary_bounds(b, is_time, integer)?;
            Some(NecessaryTimeBounds {
                low: ab.low.min(bb.low),
                high: ab.high.max(bb.high),
                residual_required: true,
            })
        }
        _ => None,
    }
}

/// Derive a pruning-only native block window from [`necessary_time_bounds`].
///
/// Callers MUST NOT use this for predicate-free sealed aggregate reductions
/// whenever `residual_required` is `true` — use [`sealed_time_filter`] for
/// exact-sufficiency proofs.
pub fn pruning_time_filter<'a>(
    spec: &'a HypertableSpec,
    qualifier: &str,
    filter: &Filter,
) -> Option<PruningTimeFilter<'a>> {
    let bounds = necessary_time_bounds(filter, &spec.time_column, qualifier)?;
    if bounds.low <= 0 && bounds.high >= i128::from(u64::MAX) {
        return None;
    }
    let low = bounds.low.max(0);
    let high = bounds.high.min(i128::from(u64::MAX));
    let (start_ns, end_ns) = if low > high {
        (1, 0)
    } else {
        (u64::try_from(low).ok()?, u64::try_from(high).ok()?)
    };
    Some(PruningTimeFilter {
        filter: SealedTimeFilter {
            column: Some(&spec.time_column),
            start_ns,
            end_ns,
        },
        residual_required: bounds.residual_required,
    })
}

/// Derive a conservative native block window from exact integer comparisons.
/// Use the predicate itself so that an old or incomplete chunk registry
/// cannot exclude a row that actually satisfies WHERE.
pub(crate) fn sealed_time_filter<'a>(
    spec: &'a HypertableSpec,
    qualifier: &str,
    filter: &Filter,
) -> Option<SealedTimeFilter<'a>> {
    let (low, high) = integer_time_bounds(filter, &spec.time_column, qualifier)?;
    if low <= 0 && high >= i128::from(u64::MAX) {
        return None;
    }
    let low = low.max(0);
    let high = high.min(i128::from(u64::MAX));
    let (start_ns, end_ns) = if low > high {
        (1, 0)
    } else {
        (u64::try_from(low).ok()?, u64::try_from(high).ok()?)
    };
    Some(SealedTimeFilter {
        column: Some(&spec.time_column),
        start_ns,
        end_ns,
    })
}

fn integer_time_bounds(filter: &Filter, column: &str, qualifier: &str) -> Option<(i128, i128)> {
    let any = (i128::MIN, i128::MAX);
    let is_time_column = |field: &FieldRef| match field {
        FieldRef::TableColumn {
            table,
            column: field,
        } => field == column && (table.is_empty() || table == qualifier),
        _ => false,
    };
    // Only exact numeric variants here. The SQL evaluator can coerce other
    // things (including floats), so they cannot establish integer bounds.
    let integer = |value: &Value| match value {
        Value::Integer(n) | Value::BigInt(n) => Some(i128::from(*n)),
        Value::UnsignedInteger(n) => Some(i128::from(*n)),
        _ => None,
    };
    match filter {
        Filter::Compare { field, op, value } => {
            if !is_time_column(field) {
                return None;
            }
            let value = integer(value)?;
            Some(match op {
                CompareOp::Eq => (value, value),
                CompareOp::Ne => any,
                CompareOp::Lt => (any.0, value - 1),
                CompareOp::Le => (any.0, value),
                CompareOp::Gt => (value + 1, any.1),
                CompareOp::Ge => (value, any.1),
            })
        }
        Filter::Between { field, low, high } => {
            if !is_time_column(field) {
                return None;
            }
            Some((integer(low)?, integer(high)?))
        }
        Filter::And(a, b) | Filter::Or(a, b) => {
            let (a_low, a_high) = integer_time_bounds(a, column, qualifier)?;
            let (b_low, b_high) = integer_time_bounds(b, column, qualifier)?;
            if matches!(filter, Filter::And(..)) {
                Some((a_low.max(b_low), a_high.min(b_high)))
            } else {
                Some((a_low.min(b_low), a_high.max(b_high)))
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::timeseries::ChunkId;
    use proptest::prelude::*;

    /// Build a `ChunkMeta` covering `[start, end)`. Row stats are set to
    /// the interval bounds so the fixture is internally consistent.
    fn chunk(hypertable: &str, start: u64, end: u64) -> ChunkMeta {
        let mut meta = ChunkMeta::new(
            ChunkId {
                hypertable: hypertable.to_string(),
                start_ns: start,
            },
            end,
        );
        // Pretend a row lands at each boundary so min/max are sane.
        meta.observe(start);
        if end > start {
            meta.observe(end - 1);
        }
        meta
    }

    fn spec() -> HypertableSpec {
        HypertableSpec::new("metrics", "ts", 100)
    }

    fn ts_compare(op: CompareOp, v: i64) -> Filter {
        Filter::Compare {
            field: FieldRef::column("metrics", "ts"),
            op,
            value: Value::Integer(v),
        }
    }

    fn kept_starts(kept: &[ChunkMeta]) -> Vec<u64> {
        kept.iter().map(|c| c.id.start_ns).collect()
    }

    #[test]
    fn no_filter_keeps_every_chunk() {
        let chunks = vec![chunk("metrics", 0, 100), chunk("metrics", 100, 200)];
        let kept = prune_hypertable_chunks(&spec(), &chunks, None);
        assert_eq!(kept_starts(&kept), vec![0, 100]);
    }

    #[test]
    fn predicate_on_other_column_keeps_every_chunk() {
        let chunks = vec![chunk("metrics", 0, 100), chunk("metrics", 100, 200)];
        let filter = Filter::Compare {
            field: FieldRef::column("metrics", "host"),
            op: CompareOp::Eq,
            value: Value::Text("a".into()),
        };
        let kept = prune_hypertable_chunks(&spec(), &chunks, Some(&filter));
        assert_eq!(kept_starts(&kept), vec![0, 100]);
    }

    #[test]
    fn equality_keeps_only_the_owning_chunk() {
        let chunks = vec![
            chunk("metrics", 0, 100),
            chunk("metrics", 100, 200),
            chunk("metrics", 200, 300),
        ];
        let filter = ts_compare(CompareOp::Eq, 150);
        let kept = prune_hypertable_chunks(&spec(), &chunks, Some(&filter));
        assert_eq!(kept_starts(&kept), vec![100]);
    }

    #[test]
    fn between_keeps_overlapping_chunks_only() {
        let chunks = vec![
            chunk("metrics", 0, 100),
            chunk("metrics", 100, 200),
            chunk("metrics", 200, 300),
            chunk("metrics", 300, 400),
        ];
        let filter = Filter::Between {
            field: FieldRef::column("metrics", "ts"),
            low: Value::Integer(150),
            high: Value::Integer(250),
        };
        let kept = prune_hypertable_chunks(&spec(), &chunks, Some(&filter));
        assert_eq!(kept_starts(&kept), vec![100, 200]);
    }

    #[test]
    fn and_of_bounds_tightens_window() {
        let chunks = vec![
            chunk("metrics", 0, 100),
            chunk("metrics", 100, 200),
            chunk("metrics", 200, 300),
        ];
        let filter = Filter::And(
            Box::new(ts_compare(CompareOp::Ge, 120)),
            Box::new(ts_compare(CompareOp::Lt, 190)),
        );
        let kept = prune_hypertable_chunks(&spec(), &chunks, Some(&filter));
        assert_eq!(kept_starts(&kept), vec![100]);
    }

    #[test]
    fn disjoint_window_prunes_everything() {
        let chunks = vec![chunk("metrics", 0, 100), chunk("metrics", 100, 200)];
        let filter = ts_compare(CompareOp::Ge, 1_000);
        let kept = prune_hypertable_chunks(&spec(), &chunks, Some(&filter));
        assert!(kept.is_empty());
        assert_eq!(kept_scan_bounds(&kept), None);
    }

    #[test]
    fn scan_bounds_span_kept_chunks() {
        let kept = vec![chunk("metrics", 100, 200), chunk("metrics", 200, 300)];
        assert_eq!(kept_scan_bounds(&kept), Some((100, 300)));
    }

    fn device_eq(dev: &str) -> Filter {
        Filter::Compare {
            field: FieldRef::column("metrics", "device_id"),
            op: CompareOp::Eq,
            value: Value::text(dev),
        }
    }

    #[test]
    fn b79a_necessary_time_bounds_extracts_partial_and_keeps_sealed_strict() {
        let s = spec();
        // `device_id = 'd1' AND ts >= 100` MUST yield a pruning bound with
        // `residual_required = true`, while strict `sealed_time_filter` MUST
        // return `None` so sealed COUNT(*)/SUM never drops `device_id = 'd1'`!
        let filter_rhs = Filter::And(
            Box::new(device_eq("d1")),
            Box::new(ts_compare(CompareOp::Ge, 100)),
        );
        let bounds_rhs =
            necessary_time_bounds(&filter_rhs, "ts", "metrics").expect("pruning bounds");
        assert_eq!(
            bounds_rhs,
            NecessaryTimeBounds {
                low: 100,
                high: i128::MAX,
                residual_required: true,
            }
        );
        let pf = pruning_time_filter(&s, "metrics", &filter_rhs).expect("pruning filter");
        assert_eq!(pf.filter.start_ns, 100);
        assert_eq!(pf.filter.end_ns, u64::MAX);
        assert!(pf.residual_required);
        assert!(
            sealed_time_filter(&s, "metrics", &filter_rhs).is_none(),
            "strict sealed_time_filter must reject compound non-time predicate"
        );

        // Symmetric order (`ts BETWEEN 100 AND 250 AND device_id = 'd1'`).
        let filter_lhs = Filter::And(
            Box::new(Filter::Between {
                field: FieldRef::column("metrics", "ts"),
                low: Value::Integer(100),
                high: Value::Integer(250),
            }),
            Box::new(device_eq("d1")),
        );
        let bounds_lhs =
            necessary_time_bounds(&filter_lhs, "ts", "metrics").expect("lhs pruning bounds");
        assert_eq!(
            bounds_lhs,
            NecessaryTimeBounds {
                low: 100,
                high: 250,
                residual_required: true,
            }
        );
        assert!(sealed_time_filter(&s, "metrics", &filter_lhs).is_none());

        // Pure time conjunction keeps `residual_required = false` and still matches `sealed_time_filter`.
        let pure_time = Filter::And(
            Box::new(ts_compare(CompareOp::Ge, 100)),
            Box::new(ts_compare(CompareOp::Le, 250)),
        );
        let pure_bounds = necessary_time_bounds(&pure_time, "ts", "metrics").expect("pure bounds");
        assert_eq!(
            pure_bounds,
            NecessaryTimeBounds {
                low: 100,
                high: 250,
                residual_required: false,
            }
        );
        assert!(sealed_time_filter(&s, "metrics", &pure_time).is_some());
    }

    #[test]
    fn b79a_necessary_time_bounds_or_unpruned_unless_all_branches_bounded() {
        let s = spec();
        // Unknown OR branch (`ts >= 100 OR device_id = 'd1'`) MUST stay unpruned.
        let unsafe_or = Filter::Or(
            Box::new(ts_compare(CompareOp::Ge, 100)),
            Box::new(device_eq("d1")),
        );
        assert!(necessary_time_bounds(&unsafe_or, "ts", "metrics").is_none());
        assert!(pruning_time_filter(&s, "metrics", &unsafe_or).is_none());
        assert!(sealed_time_filter(&s, "metrics", &unsafe_or).is_none());

        // Both OR branches have time bounds -> union hull with mandatory residual re-check.
        let safe_or = Filter::Or(
            Box::new(Filter::And(
                Box::new(device_eq("d1")),
                Box::new(Filter::Between {
                    field: FieldRef::column("metrics", "ts"),
                    low: Value::Integer(100),
                    high: Value::Integer(200),
                }),
            )),
            Box::new(Filter::And(
                Box::new(device_eq("d2")),
                Box::new(Filter::Between {
                    field: FieldRef::column("metrics", "ts"),
                    low: Value::Integer(300),
                    high: Value::Integer(400),
                }),
            )),
        );
        let bounds = necessary_time_bounds(&safe_or, "ts", "metrics").expect("union hull");
        assert_eq!(
            bounds,
            NecessaryTimeBounds {
                low: 100,
                high: 400,
                residual_required: true,
            }
        );
        assert!(sealed_time_filter(&s, "metrics", &safe_or).is_none());
    }

    #[test]
    fn b79a_two_device_same_ts_sealed_safety_proof() {
        // Two devices share identical timestamps inside [100, 200).
        // A sealed reduction for `WHERE device_id = 'd1' AND ts >= 100 AND ts < 200`
        // MUST NOT treat the window as exact (otherwise it would count device 'd2' too),
        // while pruning CAN safely drop chunks outside [100, 199].
        let s = spec();
        let rows = [
            ("d1", 50i64),
            ("d2", 50i64),
            ("d1", 120i64),
            ("d2", 120i64),
            ("d1", 180i64),
            ("d2", 180i64),
            ("d1", 250i64),
            ("d2", 250i64),
        ];
        let filter = Filter::And(
            Box::new(device_eq("d1")),
            Box::new(Filter::And(
                Box::new(ts_compare(CompareOp::Ge, 100)),
                Box::new(ts_compare(CompareOp::Lt, 200)),
            )),
        );
        // 1. Sealed exact reduction must decline.
        assert!(sealed_time_filter(&s, "metrics", &filter).is_none());
        // 2. Pruning window keeps [100, 199] and demands residual re-evaluation.
        let pf = pruning_time_filter(&s, "metrics", &filter).expect("pruning window");
        assert_eq!((pf.filter.start_ns, pf.filter.end_ns), (100, 199));
        assert!(pf.residual_required);
        // 3. Applying pruning + mandatory residual check yields exact count = 2 (not 4!).
        let pruned_with_residual = rows
            .iter()
            .filter(|&&(_, ts)| {
                let ts_u = u64::try_from(ts).unwrap();
                ts_u >= pf.filter.start_ns && ts_u <= pf.filter.end_ns
            })
            .filter(|&&(dev, _)| dev == "d1")
            .count();
        assert_eq!(pruned_with_residual, 2);
    }

    // ---------------------------------------------------------------
    // Property: pruning is sound — it never drops a chunk that contains
    // a timestamp satisfying the predicate. Regardless of chunk layout
    // or predicate shape, every chunk holding a matching point survives.
    // ---------------------------------------------------------------

    /// Predicate shapes the property test exercises, with both an
    /// executable `Filter` and a reference SQL evaluator.
    #[derive(Debug, Clone)]
    enum Pred {
        Cmp(CompareOp, i64),
        Between(i64, i64),
        In(Vec<i64>),
        And(Box<Pred>, Box<Pred>),
        Or(Box<Pred>, Box<Pred>),
    }

    fn pred_to_filter(p: &Pred) -> Filter {
        match p {
            Pred::Cmp(op, v) => ts_compare(*op, *v),
            Pred::Between(lo, hi) => Filter::Between {
                field: FieldRef::column("metrics", "ts"),
                low: Value::Integer(*lo),
                high: Value::Integer(*hi),
            },
            Pred::In(vs) => Filter::In {
                field: FieldRef::column("metrics", "ts"),
                values: vs.iter().map(|v| Value::Integer(*v)).collect(),
            },
            Pred::And(a, b) => {
                Filter::And(Box::new(pred_to_filter(a)), Box::new(pred_to_filter(b)))
            }
            Pred::Or(a, b) => Filter::Or(Box::new(pred_to_filter(a)), Box::new(pred_to_filter(b))),
        }
    }

    /// Ground-truth SQL semantics for a single timestamp.
    fn eval(p: &Pred, ts: i64) -> bool {
        match p {
            Pred::Cmp(op, v) => match op {
                CompareOp::Eq => ts == *v,
                CompareOp::Ne => ts != *v,
                CompareOp::Lt => ts < *v,
                CompareOp::Le => ts <= *v,
                CompareOp::Gt => ts > *v,
                CompareOp::Ge => ts >= *v,
            },
            Pred::Between(lo, hi) => ts >= *lo && ts <= *hi,
            Pred::In(vs) => vs.contains(&ts),
            Pred::And(a, b) => eval(a, ts) && eval(b, ts),
            Pred::Or(a, b) => eval(a, ts) || eval(b, ts),
        }
    }

    fn leaf_pred() -> impl Strategy<Value = Pred> {
        prop_oneof![
            (
                prop_oneof![
                    Just(CompareOp::Eq),
                    Just(CompareOp::Ne),
                    Just(CompareOp::Lt),
                    Just(CompareOp::Le),
                    Just(CompareOp::Gt),
                    Just(CompareOp::Ge),
                ],
                0i64..60,
            )
                .prop_map(|(op, v)| Pred::Cmp(op, v)),
            (0i64..60, 0i64..60).prop_map(|(a, b)| Pred::Between(a.min(b), a.max(b))),
            prop::collection::vec(0i64..60, 1..4).prop_map(Pred::In),
        ]
    }

    fn pred_strategy() -> impl Strategy<Value = Pred> {
        leaf_pred().prop_recursive(3, 12, 2, |inner| {
            prop_oneof![
                (inner.clone(), inner.clone())
                    .prop_map(|(a, b)| Pred::And(Box::new(a), Box::new(b))),
                (inner.clone(), inner).prop_map(|(a, b)| Pred::Or(Box::new(a), Box::new(b))),
            ]
        })
    }

    /// A layout of small, contiguous chunks so every contained timestamp
    /// can be enumerated exhaustively in the soundness check.
    fn chunks_strategy() -> impl Strategy<Value = Vec<ChunkMeta>> {
        prop::collection::vec(1u64..8, 1..8).prop_map(|widths| {
            let mut out = Vec::with_capacity(widths.len());
            let mut start = 0u64;
            for w in widths {
                out.push(chunk("metrics", start, start + w));
                start += w;
            }
            out
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn pruning_never_drops_a_chunk_with_a_matching_point(
            chunks in chunks_strategy(),
            pred in pred_strategy(),
        ) {
            let filter = pred_to_filter(&pred);
            let kept = prune_hypertable_chunks(&spec(), &chunks, Some(&filter));
            let kept_keys: std::collections::HashSet<u64> =
                kept.iter().map(|c| c.id.start_ns).collect();

            for c in &chunks {
                // Enumerate every timestamp the chunk could hold.
                let contains_match = (c.id.start_ns..c.end_ns_exclusive)
                    .any(|ts| eval(&pred, ts as i64));
                if contains_match {
                    prop_assert!(
                        kept_keys.contains(&c.id.start_ns),
                        "dropped chunk [{}, {}) that contains a matching row for {:?}",
                        c.id.start_ns,
                        c.end_ns_exclusive,
                        pred,
                    );
                }
            }
        }
    }
}
