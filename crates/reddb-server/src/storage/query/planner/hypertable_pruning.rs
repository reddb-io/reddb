use crate::storage::timeseries::{ChunkMeta, HypertableSpec};
use reddb_engine::storage::metadata_codec::SealedTimeFilter;
use reddb_rql::ast::{CompareOp, FieldRef, Filter};
use reddb_types::Value;

use super::partition_pruning::{
    prune_range, PruneKind, PruneOp, PrunePartitioning, PrunePredicate, PruneValue, RangeChild,
};

fn chunk_name(chunk: &ChunkMeta) -> String {
    format!("{}:{}", chunk.id.hypertable, chunk.id.start_ns)
}

fn field_column(field: &FieldRef) -> Option<&str> {
    match field {
        FieldRef::TableColumn { column, .. } => Some(column.as_str()),
        FieldRef::NodeProperty { property, .. } | FieldRef::EdgeProperty { property, .. } => {
            Some(property.as_str())
        }
        FieldRef::NodeId { .. } => None,
    }
}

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
        _ => PrunePredicate::Opaque,
    }
}

pub fn prune_hypertable_chunks(
    spec: &HypertableSpec,
    chunks: &[ChunkMeta],
    filter: Option<&Filter>,
) -> Vec<ChunkMeta> {
    let Some(filter) = filter else {
        return chunks.to_vec();
    };
    let predicate = lower_filter(filter, &spec.time_column);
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NecessaryTimeBounds {
    pub low: i128,
    pub high: i128,
    pub residual_required: bool,
}

#[derive(Clone, Copy)]
pub struct PruningTimeFilter<'a> {
    pub filter: SealedTimeFilter<'a>,
    pub residual_required: bool,
}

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
    match filter {
        Filter::Compare { field, op, value } => {
            if !is_time_column(field) {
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
            if !is_time_column(field) {
                return None;
            }
            Some(NecessaryTimeBounds {
                low: integer(low)?,
                high: integer(high)?,
                residual_required: false,
            })
        }
        Filter::In { field, values } => {
            if !is_time_column(field) || values.is_empty() {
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
            let lhs = necessary_time_bounds(a, column, qualifier);
            let rhs = necessary_time_bounds(b, column, qualifier);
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
            let ab = necessary_time_bounds(a, column, qualifier)?;
            let bb = necessary_time_bounds(b, column, qualifier)?;
            Some(NecessaryTimeBounds {
                low: ab.low.min(bb.low),
                high: ab.high.max(bb.high),
                residual_required: true,
            })
        }
        _ => None,
    }
}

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

    fn chunk(hypertable: &str, start: u64, end: u64) -> ChunkMeta {
        let mut meta = ChunkMeta::new(
            ChunkId {
                hypertable: hypertable.to_string(),
                start_ns: start,
            },
            end,
        );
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
        let unsafe_or = Filter::Or(
            Box::new(ts_compare(CompareOp::Ge, 100)),
            Box::new(device_eq("d1")),
        );
        assert!(necessary_time_bounds(&unsafe_or, "ts", "metrics").is_none());
        assert!(pruning_time_filter(&s, "metrics", &unsafe_or).is_none());
        assert!(sealed_time_filter(&s, "metrics", &unsafe_or).is_none());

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
        assert!(sealed_time_filter(&s, "metrics", &filter).is_none());
        let pf = pruning_time_filter(&s, "metrics", &filter).expect("pruning window");
        assert_eq!((pf.filter.start_ns, pf.filter.end_ns), (100, 199));
        assert!(pf.residual_required);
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
