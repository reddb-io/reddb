//! Unit tests for [`super::AggregateQueryPlanner`].

use super::accumulator::MATERIALIZED_COUNT;
use super::ast::{AggregateExpr, AggregateOp, AggregateQueryAst, PlanError};
use super::planner::AggregateQueryPlanner;
use super::scan::{ScanIterator, ScanRow};
use reddb_types::Value;
use std::sync::atomic::Ordering;

struct VecScan(std::vec::IntoIter<ScanRow>);
impl ScanIterator for VecScan {
    fn next_row(&mut self) -> Option<ScanRow> {
        self.0.next()
    }
}

fn agg(op: AggregateOp, input_index: usize, name: &str) -> AggregateExpr {
    AggregateExpr {
        op,
        input_index,
        output_name: name.into(),
    }
}

fn ast(aggregates: Vec<AggregateExpr>) -> AggregateQueryAst {
    AggregateQueryAst { aggregates }
}

fn scan_row(group_key: Value, input: Value) -> ScanRow {
    ScanRow {
        group_key,
        agg_inputs: vec![input],
    }
}

fn run(plan: &AggregateQueryAst, rows: Vec<ScanRow>) -> super::scan::AggregateRowStream {
    AggregateQueryPlanner::plan(plan, VecScan(rows.into_iter())).unwrap()
}

#[test]
fn empty_aggregates_rejected() {
    assert_eq!(
        AggregateQueryPlanner::plan(&ast(vec![]), VecScan(vec![].into_iter())).unwrap_err(),
        PlanError::NoAggregates
    );
}

#[test]
fn duplicate_output_names_rejected() {
    let plan = ast(vec![
        agg(AggregateOp::CountStar, 0, "n"),
        agg(AggregateOp::Sum, 0, "n"),
    ]);
    assert!(
        matches!(AggregateQueryPlanner::plan(&plan, VecScan(vec![].into_iter())).unwrap_err(), PlanError::DuplicateOutputName(n) if n == "n")
    );
}

#[test]
fn count_star_per_group() {
    let plan = ast(vec![agg(AggregateOp::CountStar, 0, "n")]);
    let rows = ["eng", "eng", "ops"]
        .into_iter()
        .map(|g| scan_row(Value::Text(g.into()), Value::Null))
        .collect();
    let mut got: Vec<_> = run(&plan, rows)
        .into_iter()
        .map(
            |r| match (r.group_key, r.aggregate_values.into_iter().next()) {
                (Value::Text(k), Some(Value::Integer(n))) => (k.to_string(), n),
                other => panic!("unexpected row shape: {other:?}"),
            },
        )
        .collect();
    got.sort();
    assert_eq!(got, vec![("eng".into(), 2), ("ops".into(), 1)]);
}

#[test]
fn count_column_skips_nulls() {
    let plan = ast(vec![agg(AggregateOp::CountColumn, 0, "n")]);
    let rows = [Value::Integer(10), Value::Null, Value::Integer(20)]
        .into_iter()
        .map(|v| scan_row(Value::Integer(1), v))
        .collect();
    let out = run(&plan, rows).into_vec();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].aggregate_values, vec![Value::Integer(2)]);
}

#[test]
fn borrowed_inputs_keep_extrema_after_the_source_buffer_is_reused() {
    let plan = ast(vec![
        agg(AggregateOp::Min, 0, "lo"),
        agg(AggregateOp::Max, 0, "hi"),
    ]);
    let mut planner = AggregateQueryPlanner::new(&plan, 1).expect("plan");
    let mut inputs = vec![Value::text("middle")];
    for t in ["middle", "alpha", "zulu"] {
        inputs[0] = Value::text(t);
        planner
            .push_inputs(Value::Integer(1), &inputs)
            .expect("fold");
    }
    inputs.clear();
    assert_eq!(
        planner.finish().into_vec()[0].aggregate_values,
        vec![Value::text("alpha"), Value::text("zulu")]
    );
}

#[test]
fn integer_counts_and_other_keys_share_one_group_limit() {
    let plan = ast(vec![agg(AggregateOp::CountStar, 0, "n")]);
    for (first, second, third) in [
        (Value::Integer(-1), Value::Null, Value::Integer(2)),
        (Value::UnsignedInteger(1), Value::Integer(1), Value::Null),
    ] {
        let mut planner = AggregateQueryPlanner::new(&plan, 2).expect("count");
        for k in [&first, &second, &first] {
            planner.push_inputs(k.clone(), &[]).expect("admit");
        }
        assert_eq!(
            planner.push_inputs(third, &[]),
            Err(PlanError::GroupLimitExceeded {
                limit: 2,
                current: 3
            })
        );
        let rows = planner.finish().into_vec();
        assert_eq!(rows.len(), 2);
        for (k, c) in [(first, 2), (second, 1)] {
            assert_eq!(
                rows.iter()
                    .find(|r| r.group_key == k)
                    .expect("group")
                    .aggregate_values,
                [Value::Integer(c)]
            );
        }
    }
}

#[test]
fn partitioned_counts_preserve_mixed_keys_and_stop_at_the_global_limit() {
    let plan = ast(vec![agg(AggregateOp::CountStar, 0, "n")]);
    let mut planner = AggregateQueryPlanner::new(&plan, 10_001).expect("count");
    for key in -5000..5000 {
        planner.push_inputs(Value::Integer(key), &[]).expect("new");
        planner
            .push_inputs(Value::Integer(key), &[])
            .expect("repeat");
        if key == 4000 {
            planner.push_inputs(Value::Null, &[]).expect("mixed");
        }
    }
    planner
        .push_inputs(Value::Null, &[])
        .expect("existing null");
    assert_eq!(
        planner.push_inputs(Value::Integer(5000), &[]),
        Err(PlanError::GroupLimitExceeded {
            limit: 10_001,
            current: 10_002
        })
    );
    let rows = planner.finish().into_vec();
    assert_eq!(rows.len(), 10_001);
    assert!(rows
        .iter()
        .all(|r| r.aggregate_values == [Value::Integer(2)]));
}

#[test]
fn integer_count_does_not_allocate_an_accumulator_per_group() {
    use crate::storage::no_malloc_hot_paths::measure_allocations;
    let plan = ast(vec![agg(AggregateOp::CountStar, 0, "n")]);
    let mut planner = AggregateQueryPlanner::new(&plan, 1024).expect("count");
    let (_, allocs) = measure_allocations(|| {
        for key in 0..1024 {
            planner
                .push_inputs(Value::Integer(key), &[])
                .expect("admit");
        }
    });
    assert!(allocs.allocs < 32, "{allocs:?}");
    assert_eq!(planner.finish().len(), 1024);
}

#[test]
fn borrowed_numeric_inputs_do_not_allocate_per_row() {
    use crate::storage::no_malloc_hot_paths::measure_allocations;
    let plan = ast(vec![
        agg(AggregateOp::CountStar, 0, "n"),
        agg(AggregateOp::Sum, 0, "sum"),
    ]);
    let mut planner = AggregateQueryPlanner::new(&plan, 1).expect("plan");
    planner
        .push_inputs(Value::Integer(1), &[Value::Integer(0)])
        .expect("first");
    let (_, allocs) = measure_allocations(|| {
        for v in 1..=1000 {
            planner
                .push_inputs(Value::Integer(1), &[Value::Integer(v)])
                .expect("fold");
        }
    });
    assert_eq!(allocs.allocs, 0, "{allocs:?}");
    assert_eq!(
        planner.finish().into_vec()[0].aggregate_values,
        vec![Value::Integer(1001), Value::Integer(500500)]
    );
    assert!(matches!(
        AggregateQueryPlanner::new(&plan, 0)
            .expect("plan")
            .push_inputs(Value::Integer(1), &[]),
        Err(PlanError::GroupLimitExceeded {
            limit: 0,
            current: 1
        })
    ));
}

#[test]
fn sum_avg_min_max_basic() {
    let plan = ast(vec![
        agg(AggregateOp::Sum, 0, "s"),
        agg(AggregateOp::Avg, 0, "a"),
        agg(AggregateOp::Min, 0, "lo"),
        agg(AggregateOp::Max, 0, "hi"),
    ]);
    let rows = [2, 4, 6]
        .into_iter()
        .map(|n| scan_row(Value::Text("g".into()), Value::Integer(n)))
        .collect();
    let row = run(&plan, rows).into_vec().pop().unwrap();
    assert_eq!(
        row.aggregate_values,
        vec![
            Value::Integer(12),
            Value::Float(4.0),
            Value::Integer(2),
            Value::Integer(6)
        ]
    );
}

#[test]
fn all_null_group_returns_null_for_sum_avg() {
    let plan = ast(vec![
        agg(AggregateOp::Sum, 0, "s"),
        agg(AggregateOp::Avg, 0, "a"),
    ]);
    let rows = vec![
        scan_row(Value::Integer(1), Value::Null),
        scan_row(Value::Integer(1), Value::Null),
    ];
    assert_eq!(
        run(&plan, rows).into_vec().pop().unwrap().aggregate_values,
        vec![Value::Null, Value::Null]
    );
}

#[test]
fn empty_scan_yields_empty_stream() {
    assert!(run(&ast(vec![agg(AggregateOp::CountStar, 0, "n")]), vec![]).is_empty());
}

#[test]
fn single_row_group() {
    let row = run(
        &ast(vec![agg(AggregateOp::Sum, 0, "s")]),
        vec![scan_row(Value::Boolean(true), Value::Integer(42))],
    )
    .into_vec()
    .pop()
    .unwrap();
    assert_eq!(row.group_key, Value::Boolean(true));
    assert_eq!(row.aggregate_values[0], Value::Integer(42));
}

#[test]
fn null_grouping_key_collapses_into_one_group() {
    let rows = run(
        &ast(vec![agg(AggregateOp::CountStar, 0, "n")]),
        vec![
            scan_row(Value::Null, Value::Null),
            scan_row(Value::Null, Value::Null),
        ],
    )
    .into_vec();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (
            rows[0].group_key.clone(),
            rows[0].aggregate_values[0].clone()
        ),
        (Value::Null, Value::Integer(2))
    );
}

#[test]
fn hashable_keys_collide_across_int_text_bool() {
    let rows = [
        Value::Integer(1),
        Value::Text("1".into()),
        Value::Boolean(true),
    ]
    .into_iter()
    .map(|k| scan_row(k, Value::Null))
    .collect();
    assert_eq!(
        run(&ast(vec![agg(AggregateOp::CountStar, 0, "n")]), rows).len(),
        3
    );
}

#[test]
fn materializes_one_row_per_group_not_per_input() {
    let before = MATERIALIZED_COUNT.load(Ordering::Relaxed);
    let plan = ast(vec![
        agg(AggregateOp::CountStar, 0, "n"),
        agg(AggregateOp::Sum, 0, "s"),
    ]);
    let (groups, total_rows) = (50usize, 10_000usize);
    let rows = (0..total_rows)
        .map(|i| {
            scan_row(
                Value::Integer((i % groups) as i64),
                Value::Integer(i as i64),
            )
        })
        .collect();
    let stream = run(&plan, rows);
    assert_eq!(stream.len(), groups);
    let mut by_group: Vec<_> = stream
        .into_iter()
        .map(|r| match (r.group_key, &r.aggregate_values[..]) {
            (Value::Integer(k), [Value::Integer(n), Value::Integer(s)]) => (k, *n, *s as f64),
            (Value::Integer(k), [Value::Integer(n), Value::Float(s)]) => (k, *n, *s),
            other => panic!("unexpected row: {other:?}"),
        })
        .collect();
    by_group.sort_by_key(|(k, _, _)| *k);
    for (k, n, _) in &by_group {
        assert_eq!(*n, (total_rows / groups) as i64, "group {k}");
    }
    let delta = MATERIALIZED_COUNT.load(Ordering::Relaxed) - before;
    assert!(delta < total_rows / 2, "delta={delta}");
}
