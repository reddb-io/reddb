//! The docs fit a three-observation moving average using RedDB's physical AVG operator.
use reddb_engine::query::engine::binding::Value;
use reddb_engine::query::executors::aggregation::{Aggregator, AvgAggregator};

#[no_mangle]
pub extern "C" fn mean_of_three(first: f64, second: f64, third: f64) -> f64 {
    let mut avg = AvgAggregator::new();
    for quote in [first, second, third] {
        avg.accumulate(Some(&Value::Float(quote)));
    }
    match avg.finalize() {
        Value::Float(mean) => mean,
        _ => unreachable!("three numeric quotes produce a numeric average"),
    }
}
