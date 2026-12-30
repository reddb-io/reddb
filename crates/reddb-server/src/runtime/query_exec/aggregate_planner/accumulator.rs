use super::ast::{AggregateExpr, AggregateOp};
use reddb_types::Value;

#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(test)]
pub(crate) static MATERIALIZED_COUNT: AtomicUsize = AtomicUsize::new(0);

#[cfg(test)]
pub(crate) fn note_materialized() {
    MATERIALIZED_COUNT.fetch_add(1, Ordering::Relaxed);
}

#[cfg(not(test))]
#[inline]
pub(crate) fn note_materialized() {}

enum Slot {
    CountStar {
        count: u64,
    },
    CountColumn {
        count: u64,
    },
    Sum {
        sum: f64,
        sum_int: i128,
        has_float: bool,
        seen_any: bool,
    },
    Avg {
        sum: f64,
        sum_int: i128,
        has_float: bool,
        count: u64,
    },
    Min {
        current: Option<Value>,
    },
    Max {
        current: Option<Value>,
    },
}

impl Slot {
    fn for_op(op: AggregateOp) -> Self {
        match op {
            AggregateOp::CountStar => Slot::CountStar { count: 0 },
            AggregateOp::CountColumn => Slot::CountColumn { count: 0 },
            AggregateOp::Sum => Slot::Sum {
                sum: 0.0,
                sum_int: 0,
                has_float: false,
                seen_any: false,
            },
            AggregateOp::Avg => Slot::Avg {
                sum: 0.0,
                sum_int: 0,
                has_float: false,
                count: 0,
            },
            AggregateOp::Min => Slot::Min { current: None },
            AggregateOp::Max => Slot::Max { current: None },
        }
    }
}

pub(super) struct GroupAccumulator {
    slots: Vec<Slot>,
}

impl GroupAccumulator {
    pub(super) fn new(aggregates: &[AggregateExpr]) -> Self {
        Self {
            slots: aggregates.iter().map(|a| Slot::for_op(a.op)).collect(),
        }
    }

    pub(super) fn accumulate(&mut self, aggregates: &[AggregateExpr], inputs: &[Value]) {
        for (slot, expr) in self.slots.iter_mut().zip(aggregates.iter()) {
            match slot {
                Slot::CountStar { count } => {
                    *count += 1;
                }
                Slot::CountColumn { count } => {
                    if let Some(v) = inputs.get(expr.input_index) {
                        if !matches!(v, Value::Null) {
                            *count += 1;
                        }
                    }
                }
                Slot::Sum {
                    sum,
                    sum_int,
                    has_float,
                    seen_any,
                } => {
                    if let Some(v) = inputs.get(expr.input_index) {
                        if reddb_engine::query::runtime::aggregation::add_exact_sum_value(
                            sum, sum_int, has_float, v,
                        )
                        .is_some()
                        {
                            *seen_any = true;
                        }
                    }
                }
                Slot::Avg {
                    sum,
                    sum_int,
                    has_float,
                    count,
                } => {
                    if let Some(v) = inputs.get(expr.input_index) {
                        if reddb_engine::query::runtime::aggregation::add_exact_sum_value(
                            sum, sum_int, has_float, v,
                        )
                        .is_some()
                        {
                            *count += 1;
                        }
                    }
                }
                Slot::Min { current } => {
                    if let Some(v) = inputs.get(expr.input_index) {
                        update_extreme(current, v, std::cmp::Ordering::Less);
                    }
                }
                Slot::Max { current } => {
                    if let Some(v) = inputs.get(expr.input_index) {
                        update_extreme(current, v, std::cmp::Ordering::Greater);
                    }
                }
            }
        }
    }

    pub(super) fn finalize(self) -> impl ExactSizeIterator<Item = Value> {
        note_materialized();
        self.slots.into_iter().map(|slot| match slot {
            Slot::CountStar { count } | Slot::CountColumn { count } => Value::Integer(count as i64),
            Slot::Sum {
                sum,
                sum_int,
                has_float,
                seen_any,
            } => {
                if seen_any {
                    reddb_engine::query::runtime::aggregation::exact_sum_to_value(
                        sum, sum_int, has_float,
                    )
                } else {
                    Value::Null
                }
            }
            Slot::Avg {
                sum,
                sum_int,
                has_float,
                count,
            } => {
                if count == 0 {
                    Value::Null
                } else {
                    let total = if has_float { sum } else { sum_int as f64 };
                    Value::Float(total / count as f64)
                }
            }
            Slot::Min { current } | Slot::Max { current } => current.unwrap_or(Value::Null),
        })
    }
}

fn update_extreme(current: &mut Option<Value>, candidate: &Value, target: std::cmp::Ordering) {
    if matches!(candidate, Value::Null) {
        return;
    }
    let Some(cand_key) = reddb_types::value_to_canonical_key(candidate) else {
        return;
    };
    match current {
        None => {
            *current = Some(candidate.clone());
        }
        Some(cur) => {
            let Some(cur_key) = reddb_types::value_to_canonical_key(cur) else {
                *current = Some(candidate.clone());
                return;
            };
            if cur_key.family() != cand_key.family() {
                return;
            }
            if cand_key.cmp(&cur_key) == target {
                *current = Some(candidate.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::aggregate_value_to_f64;
    use reddb_types::Value;

    #[test]
    fn decimal_sum_agrees_with_the_legacy_aggregate_path() {
        let cases = [
            (Value::Decimal(387_600), Some(38.76)),
            (Value::Decimal(-771_500), Some(-77.15)),
            (Value::Decimal(1_234_567), Some(123.4567)),
            (Value::Decimal(0), Some(0.0)),
            (
                Value::Decimal(i64::MAX),
                Some(reddb_types::types::decimal_to_f64(i64::MAX)),
            ),
            (
                Value::Decimal(i64::MIN),
                Some(reddb_types::types::decimal_to_f64(i64::MIN)),
            ),
            (Value::Integer(42), Some(42.0)),
            (Value::UnsignedInteger(7), Some(7.0)),
            (Value::Float(1.5), Some(1.5)),
            (Value::Null, None),
        ];
        for (value, expected) in cases {
            assert_eq!(
                aggregate_value_to_f64(&value),
                expected,
                "shared aggregate cast changed for {value:?}"
            );
        }
    }

    enum Expected {
        Number(Option<f64>),
        Nan,
    }

    #[test]
    fn planner_and_legacy_agree_on_the_complete_value_matrix() {
        let cases = [
            (Value::Integer(-3), Expected::Number(Some(-3.0))),
            (Value::UnsignedInteger(4), Expected::Number(Some(4.0))),
            (Value::BigInt(9), Expected::Number(Some(9.0))),
            (Value::Float(1.5), Expected::Number(Some(1.5))),
            (Value::Float(f64::NAN), Expected::Nan),
            (
                Value::Float(f64::INFINITY),
                Expected::Number(Some(f64::INFINITY)),
            ),
            (
                Value::Float(f64::NEG_INFINITY),
                Expected::Number(Some(f64::NEG_INFINITY)),
            ),
            (Value::Decimal(1_234_567), Expected::Number(Some(123.4567))),
            (Value::Boolean(true), Expected::Number(Some(1.0))),
            (Value::Boolean(false), Expected::Number(Some(0.0))),
            (Value::Text("not numeric".into()), Expected::Number(None)),
            (Value::Null, Expected::Number(None)),
        ];

        for (value, expected) in cases {
            let converted = aggregate_value_to_f64(&value);
            match expected {
                Expected::Number(expected) => {
                    assert_eq!(converted, expected, "unexpected cast for {value:?}")
                }
                Expected::Nan => assert!(converted.is_some_and(f64::is_nan)),
            }
        }
    }

    #[test]
    fn decimal_aggregation_matches_the_rendered_value() {
        assert_eq!(
            aggregate_value_to_f64(&Value::Decimal(1_234_567)),
            Some(123.4567)
        );
    }
}
