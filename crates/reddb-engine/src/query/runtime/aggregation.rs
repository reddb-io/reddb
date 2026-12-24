//! Canonical native slot-indexed aggregate kernels over admitted values.
//! Hosts retain scan/visibility, secret input/output policy, memory admission and spill I/O.
use super::sketches::{HyperLogLog, SpaceSavingTopK, TDigest};
use crate::query::runtime::projection::field_ref_name;
use reddb_rql::ast::{Expr, Projection};
use reddb_rql::projection_literal::literal_text;
use reddb_rql::sql_lowering::{aggregate_filter_projection, render_expr_label, sum_distinct_input};
use reddb_rql::sql_lowering::{array_agg_order, projection_to_expr, ARRAY_AGG_DISTINCT};
use reddb_types::types::DECIMAL_SCALE;
use reddb_types::{value_to_canonical_key, CanonicalKey, CanonicalKeyFamily, Value};
use std::collections::BTreeSet;

pub trait AggregateHost {
    fn compare_values(&self, left: &Value, right: &Value) -> Option<std::cmp::Ordering>;
    fn evaluate_static_projection(&self, projection: &Projection) -> Option<Value>;
}

pub fn has_aggregate_projections(projections: &[Projection]) -> bool {
    projections.iter().any(|p| {
        matches!(
            p,
            Projection::Function(name, _)
                if is_aggregate_function(base_function_name(name))
        ) || computed_aggregate_projection(p).is_some()
    })
}

pub fn computed_aggregate_projection(projection: &Projection) -> Option<(Expr, String)> {
    if !matches!(
        projection,
        Projection::Function(..) | Projection::Expression(..)
    ) {
        return None;
    }
    let (expression, alias) = projection_to_expr(projection)?;
    reddb_rql::parser::is_computed_array_aggregate(&expression).then(|| {
        let label =
            alias.unwrap_or_else(|| crate::query::runtime::projection::projection_name(projection));
        (expression, label)
    })
}

pub fn base_function_name(name: &str) -> &str {
    name.split(':').next().unwrap_or(name)
}

pub fn is_aggregate_function(name: &str) -> bool {
    matches!(
        name,
        "COUNT"
            | "AVG"
            | "SUM"
            | "MIN"
            | "MAX"
            | "STDDEV"
            | "VARIANCE"
            | "MEDIAN"
            | "PERCENTILE"
            | "GROUP_CONCAT"
            | "STRING_AGG"
            | "FIRST"
            | "LAST"
            | "ARRAY_AGG"
            | "COUNT_DISTINCT"
            | "SUM_DISTINCT"
            | "APPROX_COUNT_DISTINCT"
            | "APPROX_PERCENTILE"
            | "APPROX_TOP_K"
            | "HLL_STATE"
            | "HLL_MERGE"
            | "TDIGEST_STATE"
            | "TDIGEST_MERGE"
    )
}

pub fn aggregate_projection_result_with_host<H: AggregateHost>(
    host: &H,
    projection: &Projection,
    state: &SlottedAggState,
    plan: &CompiledAggPlan,
) -> Option<(String, Value)> {
    let Projection::Function(func, args) = projection else {
        return None;
    };
    let func_name = base_function_name(func);
    if !is_aggregate_function(func_name) {
        return None;
    }

    let col_name = aggregate_argument_key(args)?;
    let result_name = aggregate_output_name(projection, func_name, &col_name);
    let slot_key = aggregate_storage_key(args);
    let (inputs, filter) = aggregate_filter_projection(args)
        .map_or((args.as_slice(), None), |(inputs, filter)| {
            (inputs, Some(filter))
        });

    let result_value = match func_name {
        "COUNT" => {
            if col_name == "*" && filter.is_none() {
                Value::Integer(state.count as i64)
            } else {
                let idx = plan.slot_for(AggStorageGroup::Count, &slot_key)?;
                Value::Integer(state.count_only[idx] as i64)
            }
        }
        "SUM" => {
            let idx = plan.slot_for(AggStorageGroup::SumCount, &slot_key)?;
            if state.sum_agg_counts[idx] == 0 {
                Value::Null
            } else {
                exact_sum_to_value(
                    state.sums[idx],
                    state.sum_ints[idx],
                    state.sum_has_float[idx],
                )
            }
        }
        "SUM_DISTINCT" => {
            let idx = plan.slot_for(AggStorageGroup::SumDistinct, &slot_key)?;
            sum_distinct_values(&state.sum_distinct_values[idx])
        }
        "AVG" => {
            let idx = plan.slot_for(AggStorageGroup::SumCount, &slot_key)?;
            let count = state.sum_agg_counts[idx];
            if count > 0 {
                let sum = if state.sum_has_float[idx] {
                    state.sums[idx]
                } else {
                    state.sum_ints[idx] as f64
                };
                Value::Float(sum / count as f64)
            } else {
                Value::Null
            }
        }
        "MIN" => {
            let idx = plan.slot_for(AggStorageGroup::Min, &slot_key)?;
            state.mins[idx].clone().unwrap_or(Value::Null)
        }
        "MAX" => {
            let idx = plan.slot_for(AggStorageGroup::Max, &slot_key)?;
            state.maxs[idx].clone().unwrap_or(Value::Null)
        }
        "VARIANCE" => {
            let idx = plan.slot_for(AggStorageGroup::SumCount, &slot_key)?;
            let n = state.sum_agg_counts[idx] as f64;
            if n > 0.0 {
                let sum = state.sums[idx];
                let sum_sq = state.sum_squares[idx];
                Value::Float(sum_sq / n - (sum / n).powi(2))
            } else {
                Value::Null
            }
        }
        "STDDEV" => {
            let idx = plan.slot_for(AggStorageGroup::SumCount, &slot_key)?;
            let n = state.sum_agg_counts[idx] as f64;
            if n > 0.0 {
                let sum = state.sums[idx];
                let sum_sq = state.sum_squares[idx];
                let variance = sum_sq / n - (sum / n).powi(2);
                Value::Float(variance.max(0.0).sqrt())
            } else {
                Value::Null
            }
        }
        "MEDIAN" => {
            let idx = plan.slot_for(AggStorageGroup::AllValues, &slot_key)?;
            let mut values = state.all_values[idx].clone();
            if values.is_empty() {
                Value::Null
            } else {
                values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                let mid = values.len() / 2;
                if values.len().is_multiple_of(2) {
                    Value::Float((values[mid - 1] + values[mid]) / 2.0)
                } else {
                    Value::Float(values[mid])
                }
            }
        }
        "PERCENTILE" => {
            let pct = resolve_static_projection_number(host, inputs.get(1))
                .unwrap_or(0.5)
                .clamp(0.0, 1.0);
            let idx = plan.slot_for(AggStorageGroup::AllValues, &slot_key)?;
            let mut values = state.all_values[idx].clone();
            if values.is_empty() {
                Value::Null
            } else {
                values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
                let index =
                    ((pct * (values.len() as f64 - 1.0)).round() as usize).min(values.len() - 1);
                Value::Float(values[index])
            }
        }
        "GROUP_CONCAT" | "STRING_AGG" => {
            let idx = plan.slot_for(AggStorageGroup::Concat, &slot_key)?;
            let values = &state.concat_values[idx];
            if values.is_empty() {
                Value::Null
            } else {
                let separator = resolve_static_projection_text(host, inputs.get(1))
                    .unwrap_or_else(|| ", ".to_string());
                Value::text(values.join(separator.as_str()))
            }
        }
        "FIRST" => {
            let idx = plan.slot_for(AggStorageGroup::First, &slot_key)?;
            state.first_values[idx].clone().unwrap_or(Value::Null)
        }
        "LAST" => {
            let idx = plan.slot_for(AggStorageGroup::Last, &slot_key)?;
            state.last_values[idx].clone().unwrap_or(Value::Null)
        }
        "ARRAY_AGG" => {
            let idx = plan.slot_for(AggStorageGroup::Array, &slot_key)?;
            let mut values = state.array_values[idx].clone();
            let order = array_agg_order_keys(func_name, inputs).collect::<Vec<_>>();
            if !order.is_empty() {
                values.sort_by(|left, right| compare_array_agg_rows(host, &order, left, right));
                values = values
                    .into_iter()
                    .filter_map(|value| match value {
                        Value::Array(row) => row.into_iter().next(),
                        _ => None,
                    })
                    .collect();
            }
            if matches!(inputs.get(1), Some(Projection::Function(name, _)) if name == ARRAY_AGG_DISTINCT)
            {
                let mut seen = std::collections::HashSet::new();
                values.retain(|value| {
                    seen.insert(build_aggregate_group_key(std::slice::from_ref(value)))
                });
            }
            if values.is_empty() {
                Value::Null
            } else {
                Value::Array(values)
            }
        }
        "COUNT_DISTINCT" => {
            let idx = plan.slot_for(AggStorageGroup::Distinct, &slot_key)?;
            Value::Integer(
                state.distinct_sets[idx]
                    .as_ref()
                    .map(|s| s.len())
                    .unwrap_or(0) as i64,
            )
        }
        "APPROX_COUNT_DISTINCT" => {
            let idx = plan.slot_for(AggStorageGroup::ApproxHll, &slot_key)?;
            Value::Integer(
                state.approx_hlls[idx]
                    .as_ref()
                    .map(|hll| hll.count())
                    .unwrap_or(0) as i64,
            )
        }
        "HLL_STATE" => {
            let idx = plan.slot_for(AggStorageGroup::ApproxHll, &slot_key)?;
            match state.approx_hlls[idx].as_ref() {
                Some(hll) => Value::Blob(hll.as_bytes().to_vec()),
                None => Value::Null,
            }
        }
        "HLL_MERGE" => {
            let idx = plan.slot_for(AggStorageGroup::HllMerge, &slot_key)?;
            match state.merged_hlls[idx].as_ref() {
                Some(hll) => Value::Blob(hll.as_bytes().to_vec()),
                None => Value::Null,
            }
        }
        "APPROX_PERCENTILE" => {
            let pct = resolve_static_projection_number(host, inputs.get(1))
                .unwrap_or(0.5)
                .clamp(0.0, 1.0);
            let idx = plan.slot_for(AggStorageGroup::ApproxTDigest, &slot_key)?;
            state.approx_tdigests[idx]
                .as_ref()
                .and_then(|td| td.quantile(pct))
                .map(Value::Float)
                .unwrap_or(Value::Null)
        }
        "TDIGEST_STATE" => {
            let idx = plan.slot_for(AggStorageGroup::ApproxTDigest, &slot_key)?;
            match state.approx_tdigests[idx].as_ref() {
                Some(td) if !td.is_empty() => Value::Blob(td.to_bytes()),
                _ => Value::Null,
            }
        }
        "TDIGEST_MERGE" => {
            let idx = plan.slot_for(AggStorageGroup::TDigestMerge, &slot_key)?;
            match state.merged_tdigests[idx].as_ref() {
                Some(td) if !td.is_empty() => Value::Blob(td.to_bytes()),
                _ => Value::Null,
            }
        }
        "APPROX_TOP_K" => {
            let k = resolve_static_projection_number(host, inputs.get(1))
                .map(|v| v.max(1.0) as usize)
                .unwrap_or(10);
            let idx = plan.slot_for(AggStorageGroup::ApproxTopK, &slot_key)?;
            match state.approx_top_k[idx].as_ref() {
                Some(sketch) => Value::Array(
                    sketch
                        .top_k(k)
                        .into_iter()
                        .map(|(item, _)| Value::text(item))
                        .collect(),
                ),
                None => Value::Array(Vec::new()),
            }
        }
        _ => Value::Null,
    };

    Some((result_name, result_value))
}

pub fn aggregate_argument_key(args: &[Projection]) -> Option<String> {
    if !projection_depth_allowed(args) {
        return None;
    }
    args.first().map(render_aggregate_argument_key)
}

pub fn aggregate_output_name(
    projection: &Projection,
    func_name: &str,
    column_name: &str,
) -> String {
    if let Projection::Function(name, args) = projection {
        if let Some((_, alias)) = name.split_once(':') {
            return alias.to_string();
        }
        let inputs =
            aggregate_filter_projection(args).map_or(args.as_slice(), |(inputs, _)| inputs);
        if func_name == "ARRAY_AGG" && inputs.len() > 1 {
            if let Some((mut expression, _)) = projection_to_expr(projection) {
                if let Expr::FunctionCall { name, .. } = &mut expression {
                    name.make_ascii_lowercase();
                }
                return render_expr_label(&expression);
            }
        }
        let invocation = if func_name == "SUM_DISTINCT" {
            let input = args
                .first()
                .and_then(sum_distinct_input)
                .map(render_expr_label);
            format!("sum(DISTINCT {})", input.as_deref().unwrap_or(column_name))
        } else {
            format!("{}({column_name})", func_name.to_lowercase())
        };
        if let Some((_, predicate)) = aggregate_filter_projection(args) {
            return format!(
                "{invocation} FILTER (WHERE {})",
                render_expr_label(predicate)
            );
        }
        return invocation;
    }

    if column_name == "*" {
        format!("{}(*)", func_name.to_lowercase())
    } else {
        format!("{}({})", func_name.to_lowercase(), column_name)
    }
}

// Compiler metadata only: retain the complete typed argument (including spans)
// instead of its display label. Derived Debug distinguishes literals/fields and
// remains reflexive for NaN; it is never persisted or exposed as an output name.
fn aggregate_storage_key(arguments: &[Projection]) -> String {
    let (inputs, filter) = aggregate_filter_projection(arguments)
        .map_or((arguments, None), |(inputs, predicate)| {
            (inputs, Some(predicate))
        });
    let array_modifier = inputs.iter().skip(1).any(|arg| {
        matches!(arg, Projection::Function(name, _)
            if name == ARRAY_AGG_DISTINCT || array_agg_order(name).is_some())
    });
    if array_modifier {
        return format!("{inputs:?} FILTER {filter:?}");
    }
    if let Some(predicate) = filter {
        return format!("{:?} FILTER {predicate:?}", inputs.first());
    }
    format!("{:?}", inputs.first())
}

fn render_aggregate_argument_key(arg: &Projection) -> String {
    match arg {
        Projection::Column(column) => literal_text(column)
            .map(str::to_string)
            .unwrap_or_else(|| column.clone()),
        Projection::All => "*".to_string(),
        Projection::Alias(_, alias) => alias.clone(),
        Projection::Field(field, alias) => alias.clone().unwrap_or_else(|| field_ref_name(field)),
        Projection::Function(name, args) => {
            let rendered = args
                .iter()
                .map(render_aggregate_argument_key)
                .collect::<Vec<_>>()
                .join(",");
            format!("{}({rendered})", base_function_name(name))
        }
        Projection::Expression(_, alias) => alias.clone().unwrap_or_else(|| "expr".to_string()),
        Projection::Window { name, alias, .. } => alias.clone().unwrap_or_else(|| name.clone()),
    }
}

fn resolve_static_projection_number<H: AggregateHost>(
    host: &H,
    arg: Option<&Projection>,
) -> Option<f64> {
    let value = host.evaluate_static_projection(arg?)?;
    aggregate_value_to_f64(&value)
}

fn resolve_static_projection_text<H: AggregateHost>(
    host: &H,
    arg: Option<&Projection>,
) -> Option<String> {
    let value = host.evaluate_static_projection(arg?)?;
    Some(match value {
        Value::Null => String::new(),
        Value::Text(text) => text.to_string(),
        other => other.display_string(),
    })
}

pub fn array_agg_order_keys<'a>(
    name: &str,
    arguments: &'a [Projection],
) -> impl Iterator<Item = (bool, bool, &'a Projection)> + 'a {
    let ordered = name == "ARRAY_AGG";
    arguments
        .iter()
        .skip(1)
        .filter_map(move |argument| match argument {
            Projection::Function(name, keys) if ordered => {
                let (ascending, nulls_first) = array_agg_order(name)?;
                Some((ascending, nulls_first, keys.first()?))
            }
            _ => None,
        })
}

fn compare_array_agg_rows<H: AggregateHost>(
    host: &H,
    order: &[(bool, bool, &Projection)],
    left: &Value,
    right: &Value,
) -> std::cmp::Ordering {
    use std::cmp::Ordering::{Equal, Greater, Less};
    let (Value::Array(left), Value::Array(right)) = (left, right) else {
        return Equal;
    };
    for ((ascending, nulls_first, _), (left, right)) in order
        .iter()
        .zip(left.iter().skip(1).zip(right.iter().skip(1)))
    {
        let comparison = match (left.is_null(), right.is_null()) {
            (true, true) => Equal,
            (true, false) if *nulls_first => Less,
            (false, true) if *nulls_first => Greater,
            (true, false) => Greater,
            (false, true) => Less,
            (false, false) => {
                let comparison = host.compare_values(left, right).unwrap_or(Equal);
                if *ascending {
                    comparison
                } else {
                    comparison.reverse()
                }
            }
        };
        if comparison != Equal {
            return comparison;
        }
    }
    Equal
}

pub fn build_aggregate_group_key(values: &[Value]) -> AggregateGroupKey {
    values
        .iter()
        .map(|value| {
            value_to_canonical_key(value)
                .map(GroupKeyPart::Canonical)
                .unwrap_or_else(|| GroupKeyPart::Rendered(group_value_key(value)))
        })
        .collect()
}

fn group_value_key(value: &Value) -> String {
    use std::fmt::Write;
    let mut buf = String::with_capacity(32);
    match value {
        Value::Null => buf.push_str("null"),
        Value::Boolean(v) => {
            buf.push_str("b:");
            let _ = write!(buf, "{v}");
        }
        Value::Integer(v) => {
            buf.push_str("i:");
            let _ = write!(buf, "{v}");
        }
        Value::UnsignedInteger(v) => {
            buf.push_str("u:");
            let _ = write!(buf, "{v}");
        }
        Value::Float(v) => {
            buf.push_str("f:");
            let _ = write!(buf, "{:016x}", v.to_bits());
        }
        Value::Text(v) => {
            buf.push_str("t:");
            buf.push_str(v);
        }
        other => {
            buf.push_str("o:");
            let _ = write!(buf, "{other:?}");
        }
    }
    buf
}

pub type AggregateGroupKey = Vec<GroupKeyPart>;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum GroupKeyPart {
    Canonical(CanonicalKey),
    Rendered(String),
}

// ── Slot-indexed aggregate state ─────────────────────────────────────────────
//
// Replaces the HashMap<String, T> fields in the old AggState with Vec<T>
// indexed by pre-assigned compile-time slot indices. The "plan" is compiled
// once from `all_aggregate_projections` before the hot loop; thereafter every
// accumulation step is a single array write — zero String allocation,
// zero hash lookup.
//
// Slot assignment is deduplicated by storage group and admitted argument: SUM(age) and
// AVG(age) share the same SumCount slot; MIN(price) and MAX(price) get
// separate Min and Max slots for the same column.

/// Which backing Vec within `SlottedAggState` stores a given function's data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(usize)]
enum AggStorageGroup {
    SumCount = 0, // sums + sum_agg_counts (+sum_squares for STDDEV/VARIANCE)
    Count = 1,    // count_only (COUNT(col))
    Min = 2,
    Max = 3,
    AllValues = 4, // MEDIAN, PERCENTILE
    Concat = 5,    // GROUP_CONCAT, STRING_AGG
    First = 6,
    Last = 7,
    Array = 8,    // ARRAY_AGG
    Distinct = 9, // COUNT_DISTINCT
    SumDistinct = 10,
    ApproxHll = 11,     // APPROX_COUNT_DISTINCT, HLL_STATE
    HllMerge = 12,      // HLL_MERGE
    ApproxTDigest = 13, // APPROX_PERCENTILE, TDIGEST_STATE
    TDigestMerge = 14,  // TDIGEST_MERGE
    ApproxTopK = 15,    // APPROX_TOP_K
}

fn func_storage_group(func_name: &str) -> Option<AggStorageGroup> {
    match func_name {
        "SUM" | "AVG" | "STDDEV" | "VARIANCE" => Some(AggStorageGroup::SumCount),
        "COUNT" => Some(AggStorageGroup::Count),
        "MIN" => Some(AggStorageGroup::Min),
        "MAX" => Some(AggStorageGroup::Max),
        "MEDIAN" | "PERCENTILE" => Some(AggStorageGroup::AllValues),
        "GROUP_CONCAT" | "STRING_AGG" => Some(AggStorageGroup::Concat),
        "FIRST" => Some(AggStorageGroup::First),
        "LAST" => Some(AggStorageGroup::Last),
        "ARRAY_AGG" => Some(AggStorageGroup::Array),
        "COUNT_DISTINCT" => Some(AggStorageGroup::Distinct),
        "SUM_DISTINCT" => Some(AggStorageGroup::SumDistinct),
        "APPROX_COUNT_DISTINCT" | "HLL_STATE" => Some(AggStorageGroup::ApproxHll),
        "HLL_MERGE" => Some(AggStorageGroup::HllMerge),
        "APPROX_PERCENTILE" | "TDIGEST_STATE" => Some(AggStorageGroup::ApproxTDigest),
        "TDIGEST_MERGE" => Some(AggStorageGroup::TDigestMerge),
        "APPROX_TOP_K" => Some(AggStorageGroup::ApproxTopK),
        _ => None,
    }
}

/// Per-projection slot reference: tells the hot loop exactly which Vec index
/// to write for each aggregate projection.
#[derive(Debug, Clone, Copy)]
pub enum ProjSlot {
    /// COUNT(*) — just increment the global `state.count`.
    CountStar,
    /// Another projection owns this slot's single per-row update.
    Shared,
    /// sums[idx] + sum_agg_counts[idx] — SUM, AVG.
    SumCount(usize),
    /// SumCount + sum_squares[idx] — STDDEV, VARIANCE.
    SumCountSq(usize),
    /// count_only[idx] — COUNT(col).
    CountOnly(usize),
    Min(usize),
    Max(usize),
    AllValues(usize),
    Concat(usize),
    First(usize),
    Last(usize),
    Array(usize),
    Distinct(usize),
    SumDistinct(usize),
    ApproxHll(usize),
    HllMerge(usize),
    ApproxTDigest(usize),
    TDigestMerge(usize),
    ApproxTopK(usize),
}

/// Compiled per-query aggregation plan: slot assignments for all projections.
pub struct CompiledAggPlan {
    /// One slot per entry in `all_aggregate_projections`.
    pub proj_slots: Vec<ProjSlot>,
    /// Vec sizes for `SlottedAggState` allocation.
    n_sum_count: usize,
    n_count: usize,
    n_min: usize,
    n_max: usize,
    n_all_values: usize,
    n_concat: usize,
    n_first: usize,
    n_last: usize,
    n_array: usize,
    n_distinct: usize,
    n_sum_distinct: usize,
    n_approx_hll: usize,
    n_hll_merge: usize,
    n_approx_tdigest: usize,
    n_tdigest_merge: usize,
    n_approx_top_k: usize,
    /// Reverse lookup for result building: (group, typed argument key) → slot_idx.
    result_slot_map: std::collections::HashMap<(AggStorageGroup, String), usize>,
}

impl CompiledAggPlan {
    pub fn compile(projections: &[Projection]) -> Option<Self> {
        if !projection_depth_allowed(projections) {
            return None;
        }
        use std::collections::HashMap;
        let mut slot_key_to_idx: HashMap<(AggStorageGroup, String), usize> = HashMap::new();
        let mut counters = [0usize; 16];
        let mut proj_slots = Vec::with_capacity(projections.len());
        // Tracks whether each SumCount slot needs sum_squares.
        let mut sum_count_needs_sq: Vec<bool> = Vec::new();

        for proj in projections {
            let Projection::Function(func, args) = proj else {
                proj_slots.push(ProjSlot::CountStar);
                continue;
            };
            let func_name = base_function_name(func);
            let col_name = aggregate_argument_key(args).unwrap_or_default();

            if func_name == "COUNT"
                && col_name == "*"
                && aggregate_filter_projection(args).is_none()
            {
                proj_slots.push(ProjSlot::CountStar);
                continue;
            }

            let Some(group) = func_storage_group(func_name) else {
                proj_slots.push(ProjSlot::CountStar);
                continue;
            };

            let key = (group, aggregate_storage_key(args));
            let mut fresh = false;
            let idx = *slot_key_to_idx.entry(key).or_insert_with(|| {
                fresh = true;
                let index = counters[group as usize];
                counters[group as usize] += 1;
                if group == AggStorageGroup::SumCount {
                    sum_count_needs_sq.push(false);
                }
                index
            });

            // STDDEV/VARIANCE need sum_squares for this slot.
            if group == AggStorageGroup::SumCount
                && (func_name == "STDDEV" || func_name == "VARIANCE")
                && idx < sum_count_needs_sq.len()
            {
                sum_count_needs_sq[idx] = true;
            }

            if !fresh {
                proj_slots.push(ProjSlot::Shared);
                continue;
            }

            let ps = match group {
                AggStorageGroup::SumCount => {
                    if func_name == "STDDEV" || func_name == "VARIANCE" {
                        ProjSlot::SumCountSq(idx)
                    } else {
                        ProjSlot::SumCount(idx)
                    }
                }
                AggStorageGroup::Count => ProjSlot::CountOnly(idx),
                AggStorageGroup::Min => ProjSlot::Min(idx),
                AggStorageGroup::Max => ProjSlot::Max(idx),
                AggStorageGroup::AllValues => ProjSlot::AllValues(idx),
                AggStorageGroup::Concat => ProjSlot::Concat(idx),
                AggStorageGroup::First => ProjSlot::First(idx),
                AggStorageGroup::Last => ProjSlot::Last(idx),
                AggStorageGroup::Array => ProjSlot::Array(idx),
                AggStorageGroup::Distinct => ProjSlot::Distinct(idx),
                AggStorageGroup::SumDistinct => ProjSlot::SumDistinct(idx),
                AggStorageGroup::ApproxHll => ProjSlot::ApproxHll(idx),
                AggStorageGroup::HllMerge => ProjSlot::HllMerge(idx),
                AggStorageGroup::ApproxTDigest => ProjSlot::ApproxTDigest(idx),
                AggStorageGroup::TDigestMerge => ProjSlot::TDigestMerge(idx),
                AggStorageGroup::ApproxTopK => ProjSlot::ApproxTopK(idx),
            };
            proj_slots.push(ps);
        }

        // The first projection owns the shared update, even when a later
        // VARIANCE/STDDEV projection introduces the need for squared values.
        for slot in &mut proj_slots {
            if let ProjSlot::SumCount(index) = slot {
                if sum_count_needs_sq[*index] {
                    *slot = ProjSlot::SumCountSq(*index);
                }
            }
        }

        Some(CompiledAggPlan {
            proj_slots,
            n_sum_count: counters[0],
            n_count: counters[1],
            n_min: counters[2],
            n_max: counters[3],
            n_all_values: counters[4],
            n_concat: counters[5],
            n_first: counters[6],
            n_last: counters[7],
            n_array: counters[8],
            n_distinct: counters[9],
            n_sum_distinct: counters[10],
            n_approx_hll: counters[11],
            n_hll_merge: counters[12],
            n_approx_tdigest: counters[13],
            n_tdigest_merge: counters[14],
            n_approx_top_k: counters[15],
            result_slot_map: slot_key_to_idx,
        })
    }

    /// Look up the slot index for a result-building call.
    fn slot_for(&self, group: AggStorageGroup, argument_key: &str) -> Option<usize> {
        self.result_slot_map
            .get(&(group, argument_key.to_string()))
            .copied()
    }

    /// Resolve the shared accumulator for a SUM or AVG argument.
    pub fn sum_count_slot(&self, arguments: &[Projection]) -> Option<usize> {
        self.slot_for(AggStorageGroup::SumCount, &aggregate_storage_key(arguments))
    }

    /// Resolve the count slot for COUNT(expr) or a filtered COUNT(*).
    pub fn count_slot(&self, arguments: &[Projection]) -> Option<usize> {
        self.slot_for(AggStorageGroup::Count, &aggregate_storage_key(arguments))
    }

    pub fn sum_distinct_slot(&self, arguments: &[Projection]) -> Option<usize> {
        self.slot_for(
            AggStorageGroup::SumDistinct,
            &aggregate_storage_key(arguments),
        )
    }

    pub fn min_slot(&self, arguments: &[Projection]) -> Option<usize> {
        self.slot_for(AggStorageGroup::Min, &aggregate_storage_key(arguments))
    }

    pub fn max_slot(&self, arguments: &[Projection]) -> Option<usize> {
        self.slot_for(AggStorageGroup::Max, &aggregate_storage_key(arguments))
    }
}

/// Vec-indexed replacement for the old HashMap-based `AggState`.
/// Allocated once per group; hot-path writes are direct array assignments.
#[derive(Clone)]
// Public fields are retained for the native spill codec.
// Hosts must reconstruct this state from the same compiled plan before use.
#[doc(hidden)]
pub struct SlottedAggState {
    pub count: u64,
    sums: Vec<f64>,
    sum_ints: Vec<i128>,
    sum_has_float: Vec<bool>,
    pub sum_agg_counts: Vec<u64>,
    pub sum_squares: Vec<f64>,
    pub count_only: Vec<u64>,
    pub mins: Vec<Option<Value>>,
    pub maxs: Vec<Option<Value>>,
    pub all_values: Vec<Vec<f64>>,
    pub concat_values: Vec<Vec<String>>,
    pub first_values: Vec<Option<Value>>,
    pub last_values: Vec<Option<Value>>,
    pub array_values: Vec<Vec<Value>>,
    pub distinct_sets: Vec<Option<std::collections::HashSet<String>>>,
    pub sum_distinct_values: Vec<BTreeSet<CanonicalKey>>,
    pub approx_hlls: Vec<Option<HyperLogLog>>,
    pub merged_hlls: Vec<Option<HyperLogLog>>,
    pub approx_tdigests: Vec<Option<TDigest>>,
    pub merged_tdigests: Vec<Option<TDigest>>,
    pub approx_top_k: Vec<Option<SpaceSavingTopK>>,
}

impl SlottedAggState {
    pub fn new(plan: &CompiledAggPlan) -> Self {
        Self {
            count: 0,
            sums: vec![0.0; plan.n_sum_count],
            sum_ints: vec![0; plan.n_sum_count],
            sum_has_float: vec![false; plan.n_sum_count],
            sum_agg_counts: vec![0; plan.n_sum_count],
            sum_squares: vec![0.0; plan.n_sum_count],
            count_only: vec![0; plan.n_count],
            mins: vec![None; plan.n_min],
            maxs: vec![None; plan.n_max],
            all_values: vec![Vec::new(); plan.n_all_values],
            concat_values: vec![Vec::new(); plan.n_concat],
            first_values: vec![None; plan.n_first],
            last_values: vec![None; plan.n_last],
            array_values: vec![Vec::new(); plan.n_array],
            distinct_sets: vec![None; plan.n_distinct],
            sum_distinct_values: vec![BTreeSet::new(); plan.n_sum_distinct],
            approx_hlls: vec![None; plan.n_approx_hll],
            merged_hlls: vec![None; plan.n_hll_merge],
            approx_tdigests: vec![None; plan.n_approx_tdigest],
            merged_tdigests: vec![None; plan.n_tdigest_merge],
            approx_top_k: vec![None; plan.n_approx_top_k],
        }
    }

    #[inline]
    pub fn sum_slot_count(&self) -> usize {
        self.sums.len()
    }

    /// Accumulate one exact integer sample into `slot`, keeping `sums`,
    /// `sum_ints`, `sum_has_float`, and `sum_agg_counts` synchronized.
    #[inline]
    pub fn add_sum_int_sample(&mut self, slot: usize, value: i128) {
        add_exact_sum_int(
            &mut self.sums[slot],
            &mut self.sum_ints[slot],
            &mut self.sum_has_float[slot],
            value,
        );
        self.sum_agg_counts[slot] += 1;
    }

    /// Accumulate one floating-point sample into `slot`, keeping `sums`,
    /// `sum_ints`, `sum_has_float`, and `sum_agg_counts` synchronized.
    #[inline]
    pub fn add_sum_float_sample(&mut self, slot: usize, value: f64) {
        add_exact_sum_float(
            &mut self.sums[slot],
            self.sum_ints[slot],
            &mut self.sum_has_float[slot],
            value,
        );
        self.sum_agg_counts[slot] += 1;
    }

    /// Accumulate a pre-summed batch of `count` exact integers into `slot`.
    #[inline]
    pub fn add_sum_int_batch(&mut self, slot: usize, sum: i128, count: u64) {
        if count == 0 {
            return;
        }
        add_exact_sum_int(
            &mut self.sums[slot],
            &mut self.sum_ints[slot],
            &mut self.sum_has_float[slot],
            sum,
        );
        self.sum_agg_counts[slot] += count;
    }

    /// Replace `slot` with a precomputed exact integer sum of `count` values.
    #[inline]
    pub fn set_sum_int(&mut self, slot: usize, sum: i128, count: u64) {
        if count == 0 {
            self.sums[slot] = 0.0;
            self.sum_ints[slot] = 0;
            self.sum_has_float[slot] = false;
            self.sum_agg_counts[slot] = 0;
        } else {
            self.sums[slot] = sum as f64;
            self.sum_ints[slot] = sum;
            self.sum_has_float[slot] = false;
            self.sum_agg_counts[slot] = count;
        }
    }

    /// Replace `slot` with a precomputed floating-point sum of `count` values.
    #[inline]
    pub fn set_sum_float(&mut self, slot: usize, sum: f64, count: u64) {
        if count == 0 {
            self.sums[slot] = 0.0;
            self.sum_ints[slot] = 0;
            self.sum_has_float[slot] = false;
            self.sum_agg_counts[slot] = 0;
        } else {
            self.sums[slot] = sum;
            self.sum_ints[slot] = 0;
            self.sum_has_float[slot] = true;
            self.sum_agg_counts[slot] = count;
        }
    }

    /// Fill every sum slot with a precomputed exact integer sum of `count` values.
    #[inline]
    pub fn fill_sum_int(&mut self, sum: i128, count: u64) {
        for slot in 0..self.sums.len() {
            self.set_sum_int(slot, sum, count);
        }
    }

    /// Fill every sum slot with a precomputed floating-point sum of `count` values.
    #[inline]
    pub fn fill_sum_float(&mut self, sum: f64, count: u64) {
        if count == 0 {
            self.sums.fill(0.0);
            self.sum_ints.fill(0);
            self.sum_has_float.fill(false);
            self.sum_agg_counts.fill(0);
        } else {
            self.sums.fill(sum);
            self.sum_ints.fill(0);
            self.sum_has_float.fill(true);
            self.sum_agg_counts.fill(count);
        }
    }

    /// Borrow the synchronized sum vectors for native spill encoding.
    #[inline]
    pub fn spill_sums(&self) -> (&[f64], &[i128], &[bool]) {
        (&self.sums, &self.sum_ints, &self.sum_has_float)
    }

    /// Reconstruct the sum portion of a spilled `SlottedAggState`, validating
    /// that all three parallel sum vectors have identical length.
    pub fn with_spilled_sums(
        count: u64,
        sums: Vec<f64>,
        sum_ints: Vec<i128>,
        sum_has_float: Vec<bool>,
    ) -> Result<Self, &'static str> {
        if sums.len() != sum_ints.len() || sums.len() != sum_has_float.len() {
            return Err("spilled aggregate sum slot length mismatch");
        }
        Ok(Self {
            count,
            sums,
            sum_ints,
            sum_has_float,
            sum_agg_counts: Vec::new(),
            sum_squares: Vec::new(),
            count_only: Vec::new(),
            mins: Vec::new(),
            maxs: Vec::new(),
            all_values: Vec::new(),
            concat_values: Vec::new(),
            first_values: Vec::new(),
            last_values: Vec::new(),
            array_values: Vec::new(),
            distinct_sets: Vec::new(),
            sum_distinct_values: Vec::new(),
            approx_hlls: Vec::new(),
            merged_hlls: Vec::new(),
            approx_tdigests: Vec::new(),
            merged_tdigests: Vec::new(),
            approx_top_k: Vec::new(),
        })
    }
}

fn update_extreme_value_slot<H: AggregateHost>(
    host: &H,
    slot: &mut Option<Value>,
    candidate: &Value,
    ordering: std::cmp::Ordering,
) {
    if matches!(candidate, Value::Null) {
        return;
    }
    match slot {
        Some(current) => {
            if host
                .compare_values(candidate, current)
                .is_some_and(|ord| ord == ordering)
            {
                *current = candidate.clone();
            }
        }
        None => {
            *slot = Some(candidate.clone());
        }
    }
}

pub fn sum_f64_to_value(f: f64) -> Value {
    if f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64 {
        Value::Integer(f as i64)
    } else {
        Value::Float(f)
    }
}

/// Accumulate a single numeric `Value` into exact integer (`i128`) + floating (`f64`)
/// `SUM`/`AVG` state, returning the `f64` value when numeric.
///
/// Pure integer inputs stay exact in `sum_int` (preventing IEEE-754 `2^53` rounding),
/// while any floating-point input (`Float`, `Decimal`, or `i128` overflow) latches
/// `has_float = true` so `SUM(1.5 + 2.5)` remains `Value::Float(4.0)`.
#[inline]
pub fn add_exact_sum_value(
    sum_f64: &mut f64,
    sum_int: &mut i128,
    has_float: &mut bool,
    value: &Value,
) -> Option<f64> {
    match value {
        Value::Integer(v) | Value::BigInt(v) => {
            add_exact_sum_int(sum_f64, sum_int, has_float, i128::from(*v));
            Some(*v as f64)
        }
        Value::UnsignedInteger(v) => {
            add_exact_sum_int(sum_f64, sum_int, has_float, i128::from(*v));
            Some(*v as f64)
        }
        Value::Boolean(v) => {
            let n = i128::from(*v);
            add_exact_sum_int(sum_f64, sum_int, has_float, n);
            Some(n as f64)
        }
        Value::Float(v) => {
            add_exact_sum_float(sum_f64, *sum_int, has_float, *v);
            Some(*v)
        }
        Value::Decimal(v) => {
            let f = reddb_types::types::decimal_to_f64(*v);
            add_exact_sum_float(sum_f64, *sum_int, has_float, f);
            Some(f)
        }
        _ => None,
    }
}

#[inline]
pub fn add_exact_sum_int(sum_f64: &mut f64, sum_int: &mut i128, has_float: &mut bool, value: i128) {
    *sum_f64 += value as f64;
    if !*has_float {
        if let Some(next) = sum_int.checked_add(value) {
            *sum_int = next;
        } else {
            *sum_f64 = (*sum_int as f64) + (value as f64);
            *has_float = true;
        }
    }
}

#[inline]
pub fn add_exact_sum_float(sum_f64: &mut f64, sum_int: i128, has_float: &mut bool, value: f64) {
    if !*has_float {
        *sum_f64 = (sum_int as f64) + value;
        *has_float = true;
    } else {
        *sum_f64 += value;
    }
}

#[inline]
pub fn merge_exact_sum(
    dst_f64: &mut f64,
    dst_int: &mut i128,
    dst_has_float: &mut bool,
    src_f64: f64,
    src_int: i128,
    src_has_float: bool,
) {
    let combined_f64 = if !*dst_has_float && !src_has_float {
        *dst_f64 + src_f64
    } else if !*dst_has_float {
        (*dst_int as f64) + src_f64
    } else if !src_has_float {
        *dst_f64 + (src_int as f64)
    } else {
        *dst_f64 + src_f64
    };
    *dst_f64 = combined_f64;
    if *dst_has_float || src_has_float {
        *dst_has_float = true;
    } else if let Some(next) = dst_int.checked_add(src_int) {
        *dst_int = next;
    } else {
        *dst_f64 = (*dst_int as f64) + (src_int as f64);
        *dst_has_float = true;
    }
}

#[inline]
pub fn exact_sum_to_value(sum_f64: f64, sum_int: i128, has_float: bool) -> Value {
    if has_float {
        Value::Float(sum_f64)
    } else if let Ok(n) = i64::try_from(sum_int) {
        Value::Integer(n)
    } else {
        Value::Float(sum_int as f64)
    }
}

const DECIMAL_FACTOR: i64 = 10_i64.pow(DECIMAL_SCALE as u32);

fn sum_distinct_key(value: &Value) -> Option<CanonicalKey> {
    use CanonicalKeyFamily::Integer;
    match value {
        Value::Integer(n) | Value::BigInt(n) => Some(CanonicalKey::Signed(Integer, *n)),
        Value::UnsignedInteger(n) => i64::try_from(*n)
            .ok()
            .map(|n| CanonicalKey::Signed(Integer, n))
            .or_else(|| value_to_canonical_key(value)),
        Value::Decimal(n) if n % DECIMAL_FACTOR == 0 => {
            Some(CanonicalKey::Signed(Integer, n / DECIMAL_FACTOR))
        }
        Value::Decimal(_) => value_to_canonical_key(value),
        Value::Float(n) => {
            let n = if *n == 0.0 {
                0.0
            } else if n.is_nan() {
                f64::NAN
            } else {
                *n
            };
            Some(CanonicalKey::Float(n.to_bits()))
        }
        _ => None,
    }
}

fn sum_distinct_values(values: &BTreeSet<CanonicalKey>) -> Value {
    use CanonicalKeyFamily::{Decimal, Integer, UnsignedInteger};
    if values.is_empty() {
        return Value::Null;
    }
    let mut integers = 0_i128;
    let mut decimals = 0_i128;
    let mut floats = None;
    let mut has_decimal = false;
    for key in values {
        match key {
            CanonicalKey::Signed(Integer, value) => integers += i128::from(*value),
            CanonicalKey::Unsigned(UnsignedInteger, value) => integers += i128::from(*value),
            CanonicalKey::Signed(Decimal, value) => {
                has_decimal = true;
                decimals += i128::from(*value);
            }
            CanonicalKey::Float(bits) => *floats.get_or_insert(0.0) += f64::from_bits(*bits),
            _ => unreachable!("SUM DISTINCT stores numeric keys"),
        }
    }
    if let Some(floats) = floats {
        return Value::Float(floats + integers as f64 + decimals as f64 / DECIMAL_FACTOR as f64);
    }
    if !has_decimal {
        return i64::try_from(integers)
            .map(Value::Integer)
            .unwrap_or_else(|_| Value::DecimalText(integers.to_string()));
    }

    let scale = i128::from(DECIMAL_FACTOR);
    let whole = integers + decimals.div_euclid(scale);
    let fraction = decimals.rem_euclid(scale);
    if let Some(scaled) = whole
        .checked_mul(scale)
        .and_then(|n| n.checked_add(fraction))
        .and_then(|n| i64::try_from(n).ok())
    {
        return Value::Decimal(scaled);
    }
    let (sign, whole, fraction) = match (whole, fraction) {
        (whole, fraction) if whole < 0 && fraction != 0 => {
            ("-", (whole + 1).unsigned_abs(), scale - fraction)
        }
        (whole, fraction) if whole < 0 => ("-", whole.unsigned_abs(), fraction),
        (whole, fraction) => ("", whole.unsigned_abs(), fraction),
    };
    let digits = usize::from(DECIMAL_SCALE);
    Value::DecimalText(format!("{sign}{whole}.{fraction:0digits$}"))
}

/// Convert values accepted by `SUM` and `AVG` into their accumulator form.
///
/// Both aggregate execution routes use this function so their accepted types
/// and IEEE 754 behavior cannot drift apart.
pub fn aggregate_value_to_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Integer(value) => Some(*value as f64),
        Value::UnsignedInteger(value) => Some(*value as f64),
        Value::BigInt(value) => Some(*value as f64),
        Value::Float(value) => Some(*value),
        Value::Decimal(value) => Some(reddb_types::types::decimal_to_f64(*value)),
        Value::Boolean(value) => Some(if *value { 1.0 } else { 0.0 }),
        _ => None,
    }
}

// Expr/Filter trees remain subject to the host's existing parser/AST admission.
fn projection_depth_allowed(projections: &[Projection]) -> bool {
    let mut pending: Vec<_> = projections
        .iter()
        .map(|projection| (projection, 0))
        .collect();
    while let Some((projection, depth)) = pending.pop() {
        if depth > reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
            return false;
        }
        if let Projection::Function(_, arguments)
        | Projection::Window {
            args: arguments, ..
        } = projection
        {
            pending.extend(arguments.iter().map(|argument| (argument, depth + 1)));
        }
    }
    true
}

impl SlottedAggState {
    /// The slot must come from the plan that allocated this state; values must
    /// already have passed the host's secret input policy.
    pub fn accumulate<H: AggregateHost>(&mut self, host: &H, slot: &ProjSlot, val: Value) {
        let state = self;

        match slot {
            ProjSlot::CountStar | ProjSlot::Shared => {}
            ProjSlot::CountOnly(idx) => {
                if !matches!(val, Value::Null) {
                    state.count_only[*idx] += 1;
                }
            }
            ProjSlot::SumCount(idx) => {
                if add_exact_sum_value(
                    &mut state.sums[*idx],
                    &mut state.sum_ints[*idx],
                    &mut state.sum_has_float[*idx],
                    &val,
                )
                .is_some()
                {
                    state.sum_agg_counts[*idx] += 1;
                }
            }
            ProjSlot::SumCountSq(idx) => {
                if let Some(n) = add_exact_sum_value(
                    &mut state.sums[*idx],
                    &mut state.sum_ints[*idx],
                    &mut state.sum_has_float[*idx],
                    &val,
                ) {
                    state.sum_agg_counts[*idx] += 1;
                    state.sum_squares[*idx] += n * n;
                }
            }
            ProjSlot::Min(idx) => {
                update_extreme_value_slot(
                    host,
                    &mut state.mins[*idx],
                    &val,
                    std::cmp::Ordering::Less,
                );
            }
            ProjSlot::Max(idx) => {
                update_extreme_value_slot(
                    host,
                    &mut state.maxs[*idx],
                    &val,
                    std::cmp::Ordering::Greater,
                );
            }
            ProjSlot::AllValues(idx) => {
                if let Some(n) = aggregate_value_to_f64(&val) {
                    state.all_values[*idx].push(n);
                }
            }
            ProjSlot::Concat(idx) => {
                if !matches!(val, Value::Null) {
                    let text: String = match &val {
                        Value::Text(s) => s.to_string(),
                        other => other.display_string(),
                    };
                    state.concat_values[*idx].push(text);
                }
            }
            ProjSlot::First(idx) => {
                if state.first_values[*idx].is_none() {
                    state.first_values[*idx] = Some(val);
                }
            }
            ProjSlot::Last(idx) => {
                state.last_values[*idx] = Some(val);
            }
            ProjSlot::Array(idx) => {
                state.array_values[*idx].push(val);
            }
            ProjSlot::Distinct(idx) => {
                if !matches!(val, Value::Null) {
                    state.distinct_sets[*idx]
                        .get_or_insert_with(std::collections::HashSet::new)
                        .insert(group_value_key(&val));
                }
            }
            ProjSlot::SumDistinct(idx) => {
                if let Some(key) = sum_distinct_key(&val) {
                    state.sum_distinct_values[*idx].insert(key);
                }
            }
            ProjSlot::ApproxHll(idx) => {
                if !matches!(val, Value::Null) {
                    let key = group_value_key(&val);
                    state.approx_hlls[*idx]
                        .get_or_insert_with(HyperLogLog::new)
                        .add(key.as_bytes());
                }
            }
            ProjSlot::HllMerge(idx) => {
                if let Value::Blob(bytes) = val {
                    if let Some(incoming) = HyperLogLog::from_bytes(bytes) {
                        match &mut state.merged_hlls[*idx] {
                            Some(existing) => existing.merge(&incoming),
                            None => state.merged_hlls[*idx] = Some(incoming),
                        }
                    }
                }
            }
            ProjSlot::ApproxTDigest(idx) => {
                if let Some(n) = aggregate_value_to_f64(&val) {
                    state.approx_tdigests[*idx]
                        .get_or_insert_with(TDigest::new)
                        .add(n);
                }
            }
            ProjSlot::TDigestMerge(idx) => {
                if let Value::Blob(bytes) = val {
                    if let Some(incoming) = TDigest::from_bytes(&bytes) {
                        match &mut state.merged_tdigests[*idx] {
                            Some(existing) => existing.merge(&incoming),
                            None => state.merged_tdigests[*idx] = Some(incoming),
                        }
                    }
                }
            }
            ProjSlot::ApproxTopK(idx) => {
                if !matches!(val, Value::Null) {
                    let text = match &val {
                        Value::Text(s) => s.to_string(),
                        other => other.display_string(),
                    };
                    state.approx_top_k[*idx]
                        .get_or_insert_with(SpaceSavingTopK::new)
                        .add(text, 1);
                }
            }
        }
    }
    /// Merge states from the same plan in batch order, retaining native FIRST/LAST rules.
    pub fn merge_with_host<H: AggregateHost>(&mut self, host: &H, other: Self) {
        let s = self;
        let o = other;
        s.count += o.count;
        for i in 0..s.sums.len().min(o.sums.len()) {
            let src_int = o.sum_ints.get(i).copied().unwrap_or(0);
            let src_has_float = o.sum_has_float.get(i).copied().unwrap_or(true);
            if i < s.sum_ints.len() && i < s.sum_has_float.len() {
                merge_exact_sum(
                    &mut s.sums[i],
                    &mut s.sum_ints[i],
                    &mut s.sum_has_float[i],
                    o.sums[i],
                    src_int,
                    src_has_float,
                );
            } else {
                s.sums[i] += o.sums[i];
            }
        }
        for (i, v) in o.sum_agg_counts.into_iter().enumerate() {
            if i < s.sum_agg_counts.len() {
                s.sum_agg_counts[i] += v;
            }
        }
        for (i, v) in o.sum_squares.into_iter().enumerate() {
            if i < s.sum_squares.len() {
                s.sum_squares[i] += v;
            }
        }
        for (i, v) in o.count_only.into_iter().enumerate() {
            if i < s.count_only.len() {
                s.count_only[i] += v;
            }
        }
        for (i, candidate) in o.mins.into_iter().enumerate() {
            if i < s.mins.len() {
                if let Some(c) = candidate {
                    update_extreme_value_slot(host, &mut s.mins[i], &c, std::cmp::Ordering::Less);
                }
            }
        }
        for (i, candidate) in o.maxs.into_iter().enumerate() {
            if i < s.maxs.len() {
                if let Some(c) = candidate {
                    update_extreme_value_slot(
                        host,
                        &mut s.maxs[i],
                        &c,
                        std::cmp::Ordering::Greater,
                    );
                }
            }
        }
        for (i, v) in o.all_values.into_iter().enumerate() {
            if i < s.all_values.len() {
                s.all_values[i].extend(v);
            }
        }
        for (i, v) in o.concat_values.into_iter().enumerate() {
            if i < s.concat_values.len() {
                s.concat_values[i].extend(v);
            }
        }
        // FIRST: keep self (first batch wins)
        for (i, v) in o.first_values.into_iter().enumerate() {
            if i < s.first_values.len() && s.first_values[i].is_none() {
                s.first_values[i] = v;
            }
        }
        // LAST: overwrite with other (later batch)
        for (i, v) in o.last_values.into_iter().enumerate() {
            if i < s.last_values.len() && v.is_some() {
                s.last_values[i] = v;
            }
        }
        for (i, v) in o.array_values.into_iter().enumerate() {
            if i < s.array_values.len() {
                s.array_values[i].extend(v);
            }
        }
        for (i, set_opt) in o.distinct_sets.into_iter().enumerate() {
            if i < s.distinct_sets.len() {
                if let Some(set) = set_opt {
                    s.distinct_sets[i]
                        .get_or_insert_with(std::collections::HashSet::new)
                        .extend(set);
                }
            }
        }
        for (left, mut right) in s.sum_distinct_values.iter_mut().zip(o.sum_distinct_values) {
            left.append(&mut right);
        }
        for (left, right) in s.approx_hlls.iter_mut().zip(o.approx_hlls) {
            if let Some(incoming) = right {
                match left {
                    Some(existing) => existing.merge(&incoming),
                    None => *left = Some(incoming),
                }
            }
        }
        for (left, right) in s.merged_hlls.iter_mut().zip(o.merged_hlls) {
            if let Some(incoming) = right {
                match left {
                    Some(existing) => existing.merge(&incoming),
                    None => *left = Some(incoming),
                }
            }
        }
        for (left, right) in s.approx_tdigests.iter_mut().zip(o.approx_tdigests) {
            if let Some(incoming) = right {
                match left {
                    Some(existing) => existing.merge(&incoming),
                    None => *left = Some(incoming),
                }
            }
        }
        for (left, right) in s.merged_tdigests.iter_mut().zip(o.merged_tdigests) {
            if let Some(incoming) = right {
                match left {
                    Some(existing) => existing.merge(&incoming),
                    None => *left = Some(incoming),
                }
            }
        }
        for (left, right) in s.approx_top_k.iter_mut().zip(o.approx_top_k) {
            if let Some(incoming) = right {
                match left {
                    Some(existing) => existing.merge(&incoming),
                    None => *left = Some(incoming),
                }
            }
        }
    }
}
