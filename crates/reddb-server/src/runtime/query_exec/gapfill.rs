use super::*;
use crate::runtime::join_filter::{try_sort_records_by_order_by_with_db, ExistsEvaluator};
use crate::runtime::{function_budget, materialization_limit};
use reddb_engine::query::planning::aggregation::prepare_aggregate_group_bindings;
use reddb_engine::query::runtime::aggregation::build_aggregate_group_key;
use reddb_engine::query::runtime::temporal::bucket_start_ns;
use reddb_rql::ast::{CompareOp, FieldRef, Filter, TableSource};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

const MAX_ROWS: usize = 100_000;
const MAX_CELLS: usize = 1_000_000;

#[derive(Clone, Copy, PartialEq)]
enum Output {
    Bucket,
    Series,
    Raw,
    Locf,
    Interpolate,
}

fn error(reason: &str) -> RedDBError {
    crate::err!(Query, "time_bucket_gapfill {reason}")
}

pub(super) fn requested(query: &TableQuery) -> bool {
    let marker = |expr: &Expr| {
        matches!(expr, Expr::FunctionCall { name, .. }
        if name.eq_ignore_ascii_case("TIME_BUCKET_GAPFILL")
            || name.eq_ignore_ascii_case("LOCF")
            || name.eq_ignore_ascii_case("INTERPOLATE"))
    };
    query
        .select_items
        .iter()
        .any(|item| matches!(item, SelectItem::Expr { expr, .. } if marker(expr)))
        || query.group_by_exprs.iter().any(marker)
}

fn bound(filter: &Filter, qualifier: &str, comparison: CompareOp) -> Option<u64> {
    match filter {
        Filter::And(lhs, rhs) => match (
            bound(lhs, qualifier, comparison),
            bound(rhs, qualifier, comparison),
        ) {
            (Some(a), Some(b)) if comparison == CompareOp::Ge => Some(a.max(b)),
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        },
        Filter::Compare {
            field: FieldRef::TableColumn { table, column },
            op,
            value,
        } if *op == comparison
            && column == "timestamp"
            && (table.is_empty() || table == qualifier) =>
        {
            match value {
                Value::Integer(n) | Value::BigInt(n) => u64::try_from(*n).ok(),
                Value::UnsignedInteger(n) => Some(*n),
                _ => None,
            }
        }
        _ => None,
    }
}

struct Window {
    first: u64,
    width: u64,
    count: usize,
}

impl Window {
    fn new(query: &TableQuery, width: u64, limit: usize) -> RedDBResult<Self> {
        let qualifier = query.alias.as_deref().unwrap_or(&query.table);
        let bounds = || error("requires WHERE timestamp >= start_ns AND timestamp < end_ns");
        let filter = effective_table_filter(query).ok_or_else(bounds)?;
        let start = bound(&filter, qualifier, CompareOp::Ge).ok_or_else(bounds)?;
        let end = bound(&filter, qualifier, CompareOp::Lt).ok_or_else(bounds)?;
        crate::bail_if!(start >= end, bounds());
        let first = bucket_start_ns(width, start);
        let count = usize::try_from((end - 1 - first) / width + 1).unwrap_or(usize::MAX);
        materialization_limit::check("time_bucket_gapfill", count, limit)?;
        Ok(Self {
            first,
            width,
            count,
        })
    }
}

fn lower_bucket(expr: &mut Expr) -> RedDBResult<Option<u64>> {
    let Expr::FunctionCall { name, args, .. } = expr else {
        return Ok(None);
    };
    if !name.eq_ignore_ascii_case("TIME_BUCKET_GAPFILL") {
        return Ok(None);
    }
    let width = match args.as_slice() {
        [Expr::Literal {
            value: Value::Text(duration),
            ..
        }] => reddb_types::duration::parse_duration_ns(duration),
        _ => None,
    }
    .filter(|n| *n > 0)
    .ok_or_else(|| error("requires a positive duration"))?;
    *name = "TIME_BUCKET".into();
    Ok(Some(width))
}

fn lower_measure(expr: &mut Expr) -> RedDBResult<Output> {
    let invalid = || error("supports AVG, SUM, MIN or MAX of value and COUNT(*)");
    let mut output = Output::Raw;
    if let Expr::FunctionCall { name, args, .. } = expr {
        if name.eq_ignore_ascii_case("LOCF") || name.eq_ignore_ascii_case("INTERPOLATE") {
            output = if name.eq_ignore_ascii_case("LOCF") {
                Output::Locf
            } else {
                Output::Interpolate
            };
            let [aggregate] = args.as_slice() else {
                return Err(invalid());
            };
            *expr = aggregate.clone();
        }
    }
    let Expr::FunctionCall { name, args, .. } = expr else {
        return Err(invalid());
    };
    let [Expr::Column {
        field: FieldRef::TableColumn { table, column },
        ..
    }] = args.as_slice()
    else {
        return Err(invalid());
    };
    match (name.to_ascii_uppercase().as_str(), column.as_str()) {
        ("AVG" | "SUM" | "MIN" | "MAX", "value") | ("COUNT", "*") if table.is_empty() => Ok(output),
        _ => Err(invalid()),
    }
}

struct Plan {
    columns: Vec<String>,
    outputs: Vec<Output>,
    bucket: usize,
    window: Window,
    limit: usize,
}

impl Plan {
    fn lower(db: &RedDB, query: &mut TableQuery) -> RedDBResult<Self> {
        crate::bail_if!(
            !matches!(query.source, None | Some(TableSource::Name(_)))
                || !db.collection_contract(&query.table).is_some_and(
                    |c| c.declared_model == crate::catalog::CollectionModel::TIME_SERIES
                )
                || query.distinct
                || !query.distinct_on.is_empty()
                || !query.grouping_sets.is_empty()
                || query.having.is_some()
                || query.having_expr.is_some()
                || query.expand.is_some()
                || query.sessionize.is_some()
                || query.limit_param.is_some()
                || query.offset_param.is_some(),
            error("requires a simple grouped query on one time series")
        );
        let mut columns = Vec::<String>::new();
        let mut outputs = Vec::new();
        let mut bucket = None;
        for item in &mut query.select_items {
            let SelectItem::Expr {
                expr,
                alias: Some(label),
            } = item
            else {
                return Err(error("requires explicit output aliases"));
            };
            crate::bail_if!(
                label.is_empty()
                    || label.contains(':')
                    || columns.iter().any(|c| c.eq_ignore_ascii_case(label)),
                error("requires distinct output aliases")
            );
            let output = if let Some(width) = lower_bucket(expr)? {
                crate::bail_if!(
                    bucket.replace((columns.len(), width)).is_some(),
                    error("requires a single bucket")
                );
                Output::Bucket
            } else if matches!(expr, Expr::Column { field: FieldRef::TableColumn {table, column}, .. }
                if (table.is_empty() && column.as_str() == "metric") || (table.as_str() == "tags" && column.as_str() != "*"))
            {
                Output::Series
            } else {
                lower_measure(expr)?
            };
            columns.push(label.clone());
            outputs.push(output);
        }
        let (bucket, width) = bucket.ok_or_else(|| error("must appear in SELECT"))?;
        for group in &mut query.group_by_exprs {
            lower_bucket(group)?;
        }
        query.columns = effective_table_projections(query);
        let bindings = prepare_aggregate_group_bindings(query).map_err(error)?;
        let mut groups = outputs
            .iter()
            .enumerate()
            .filter(|(_, role)| matches!(role, Output::Bucket | Output::Series));
        crate::bail_if!(
            groups.clone().count() != bindings.len()
                || !groups.all(|(i, _)| {
                    bindings
                        .iter()
                        .filter(|b| b.output_label == columns[i])
                        .count()
                        == 1
                        && !bindings.iter().any(|b| {
                            b.output_label != columns[i]
                                && b.key
                                    .as_ref()
                                    .is_some_and(|k| k.eq_ignore_ascii_case(&columns[i]))
                        })
                }),
            error("must group by the selected bucket and all selected series keys only",)
        );
        query.group_by = bindings
            .into_iter()
            .map(|binding| binding.output_label)
            .collect();
        let limit = materialization_limit::max_materialized_rows(db)?
            .min(MAX_ROWS)
            .min(MAX_CELLS / columns.len().max(query.order_by.len()));
        let window = Window::new(query, width, limit)?;
        Ok(Self {
            columns,
            outputs,
            bucket,
            window,
            limit,
        })
    }
}

type Samples = BTreeMap<u64, Vec<Value>>;

type Point<'a> = (&'a u64, &'a Vec<Value>);

fn interpolate(
    left: Option<Point<'_>>,
    right: Option<Point<'_>>,
    index: usize,
    time: u64,
) -> Value {
    let (Some((&start, before)), Some((&end, after))) = (left, right) else {
        return Value::Null;
    };
    let (Some(a), Some(b)) = (
        aggregate_value_to_f64(&before[index]),
        aggregate_value_to_f64(&after[index]),
    ) else {
        return Value::Null;
    };
    let fraction = (time - start) as f64 / (end - start) as f64;
    Value::Float(if a.is_sign_positive() == b.is_sign_positive() {
        a + (b - a) * fraction
    } else {
        a * (1.0 - fraction) + b * fraction
    })
}

impl Plan {
    fn expand(self, result: &mut UnifiedResult) -> RedDBResult<()> {
        let mut partitions = HashMap::new();
        if !self.outputs.contains(&Output::Series) {
            partitions.insert(Vec::new(), Samples::new());
        }
        for record in result.records.drain(..) {
            function_budget::charge(1)?;
            let mut values = Vec::with_capacity(self.columns.len());
            let mut series = Vec::new();
            for (column, output) in self.columns.iter().zip(&self.outputs) {
                let value = record
                    .get(column)
                    .ok_or_else(|| error("missing aggregate output"))?;
                if *output == Output::Series {
                    crate::bail_if!(
                        !matches!(
                            value,
                            Value::Null
                                | Value::Text(_)
                                | Value::Boolean(_)
                                | Value::Integer(_)
                                | Value::BigInt(_)
                                | Value::UnsignedInteger(_)
                                | Value::Float(_)
                        ),
                        error("requires scalar series keys")
                    );
                    series.push(value.clone());
                } else if *output != Output::Bucket
                    && !matches!(value, Value::Null)
                    && !aggregate_value_to_f64(value).is_some_and(f64::is_finite)
                {
                    return Err(error("requires finite numeric measures"));
                }
                values.push(value.clone());
            }
            let Value::UnsignedInteger(time) = values[self.bucket] else {
                return Err(error("requires a visible numeric timestamp"));
            };
            crate::bail_if!(
                time < self.window.first
                    || time % self.window.width != 0
                    || (time - self.window.first) / self.window.width >= self.window.count as u64,
                error("received a bucket outside its window")
            );
            let samples = partitions
                .entry(build_aggregate_group_key(&series))
                .or_default();
            crate::bail_if!(
                samples.insert(time, values).is_some(),
                error("received duplicate buckets in a series")
            );
            materialization_limit::check(
                "time_bucket_gapfill",
                self.window.count.saturating_mul(partitions.len()),
                self.limit,
            )?;
        }

        result.columns = self.columns;
        result.pre_serialized_json = None;
        let schema: Arc<Vec<Arc<str>>> = Arc::new(
            result
                .columns
                .iter()
                .map(|c| Arc::from(c.as_str()))
                .collect(),
        );
        result.records.reserve(self.window.count * partitions.len());
        for samples in partitions.into_values() {
            let mut previous = None;
            let mut points = samples.iter().peekable();
            for position in 0..self.window.count {
                function_budget::charge(1)?;
                let time = self.window.first + position as u64 * self.window.width;
                let next = points.peek().copied();
                let values = if let Some((_, actual)) = next.filter(|(t, _)| **t == time) {
                    previous = points.next();
                    actual.clone()
                } else {
                    self.outputs
                        .iter()
                        .enumerate()
                        .map(|(i, output)| match output {
                            Output::Bucket => Value::UnsignedInteger(time),
                            Output::Series => {
                                previous.or(next).map_or(Value::Null, |(_, v)| v[i].clone())
                            }
                            Output::Raw => Value::Null,
                            Output::Locf => previous.map_or(Value::Null, |(_, v)| v[i].clone()),
                            Output::Interpolate => interpolate(previous, next, i, time),
                        })
                        .collect()
                };
                result
                    .records
                    .push(UnifiedRecord::with_schema(Arc::clone(&schema), values));
            }
        }
        Ok(())
    }
}

pub(super) fn execute(
    db: &RedDB,
    query: &TableQuery,
    exists: Option<&ExistsEvaluator<'_>>,
) -> RedDBResult<UnifiedResult> {
    let mut sparse = query.clone();
    let plan = Plan::lower(db, &mut sparse)?;
    let mut order = std::mem::take(&mut sparse.order_by);
    for key in &mut order {
        let invalid = || error("requires ORDER BY selected aliases");
        let FieldRef::TableColumn { table, column } = &mut key.field else {
            return Err(invalid());
        };
        if key.expr.is_some() || !table.is_empty() {
            return Err(invalid());
        }
        *column = plan
            .columns
            .iter()
            .find(|name| name.eq_ignore_ascii_case(column))
            .ok_or_else(invalid)?
            .clone();
    }
    sparse.limit = None;
    sparse.offset = None;
    let mut result = aggregate::aggregate_collection(
        db,
        &sparse,
        exists,
        Some(("time_bucket_gapfill", plan.limit)),
    )?;
    plan.expand(&mut result)?;
    try_sort_records_by_order_by_with_db(Some(db), &mut result.records, &order, None, None)?;
    let offset = query.offset.unwrap_or(0).min(result.records.len() as u64) as usize;
    result.records.drain(..offset);
    if let Some(limit) = query.limit {
        result
            .records
            .truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    }
    Ok(result)
}
