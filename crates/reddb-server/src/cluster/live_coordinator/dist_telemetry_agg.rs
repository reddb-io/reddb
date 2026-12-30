#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use reddb_engine::query::runtime::histogram::{ExplicitBucketHistogram, HISTOGRAM_BUCKETS_MAX};
use reddb_engine::query::runtime::sketches::HyperLogLog;
use reddb_engine::query::runtime::temporal::{
    bucket_start_ns, time_bucket_duration, value_to_bucket_timestamp_ns,
};
use reddb_rql::ast::{Expr, FieldRef, UnaryOp};
use reddb_rql::limits::JSON_LITERAL_MAX_DEPTH;
use reddb_types::encoding::base64::Base64;
use reddb_types::encoding::base64_encode;
use reddb_types::types::decimal_to_f64;
use reddb_types::Value;

use crate::api::{RedDBError, RedDBResult};

const DEFAULT_TIME_BUCKET_COLUMNS: [&str; 3] = ["timestamp_ns", "timestamp_ms", "timestamp"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DistGroupExpr {
    Column(String),
    TimeBucket {
        bucket_ns: u64,
        ts_col: Option<String>,
        canonical: String,
    },
}

impl DistGroupExpr {
    pub fn contract_key(&self) -> String {
        match self {
            Self::Column(name) => {
                let lower = name.to_ascii_lowercase();
                format!("col:{}:{lower}", lower.len())
            }
            Self::TimeBucket {
                bucket_ns, ts_col, ..
            } => match ts_col {
                Some(col) => {
                    let lower = col.to_ascii_lowercase();
                    format!("tb:{bucket_ns}:col:{}:{lower}", lower.len())
                }
                None => format!("tb:{bucket_ns}:default"),
            },
        }
    }

    pub fn matches_group_expr(&self, other: &Self) -> bool {
        self.contract_key() == other.contract_key()
    }

    pub fn default_output_name(&self) -> &str {
        match self {
            Self::Column(name) => name.as_str(),
            Self::TimeBucket { canonical, .. } => canonical.as_str(),
        }
    }
}

pub fn parse_dist_group_expr(expr: &Expr) -> Option<DistGroupExpr> {
    match expr {
        Expr::Column { field, .. } => {
            let column = field_ref_column_name(field)?;
            if column.is_empty() || column == "*" {
                return None;
            }
            Some(DistGroupExpr::Column(column))
        }
        Expr::FunctionCall { name, args, .. } if name.eq_ignore_ascii_case("TIME_BUCKET") => {
            parse_time_bucket_group_expr(args)
        }
        _ => None,
    }
}

fn parse_time_bucket_group_expr(args: &[Expr]) -> Option<DistGroupExpr> {
    if args.is_empty() || args.len() > 2 {
        return None;
    }
    let Expr::Literal { value, .. } = &args[0] else {
        return None;
    };
    let bucket_ns = time_bucket_duration(value)?;
    let ts_col = match args.get(1) {
        None => None,
        Some(Expr::Column { field, .. }) => {
            let col = field_ref_column_name(field)?;
            if col.is_empty() || col == "*" {
                return None;
            }
            Some(col)
        }
        Some(_) => return None,
    };
    let canonical = match &ts_col {
        Some(col) => format!("time_bucket({bucket_ns}ns,{})", col.to_ascii_lowercase()),
        None => format!("time_bucket({bucket_ns}ns)"),
    };
    Some(DistGroupExpr::TimeBucket {
        bucket_ns,
        ts_col,
        canonical,
    })
}

pub fn eval_dist_group_expr(
    expr: &DistGroupExpr,
    row: &BTreeMap<String, Value>,
) -> RedDBResult<Value> {
    match expr {
        DistGroupExpr::Column(column) => {
            Ok(lookup_row_ci(row, column).cloned().unwrap_or(Value::Null))
        }
        DistGroupExpr::TimeBucket {
            bucket_ns, ts_col, ..
        } => eval_time_bucket_group_expr(*bucket_ns, ts_col.as_deref(), row),
    }
}

fn eval_time_bucket_group_expr(
    bucket_ns: u64,
    ts_col: Option<&str>,
    row: &BTreeMap<String, Value>,
) -> RedDBResult<Value> {
    if let Some(column) = ts_col {
        let Some(value) = lookup_row_ci(row, column) else {
            return Ok(Value::Null);
        };
        if matches!(value, Value::Null) {
            return Ok(Value::Null);
        }
        let timestamp_ns = value_to_bucket_timestamp_ns(value).ok_or_else(|| {
            RedDBError::Query(format!(
                "TIME_BUCKET: invalid timestamp value of type {:?} in column `{column}`",
                value.data_type()
            ))
        })?;
        return Ok(Value::UnsignedInteger(bucket_start_ns(
            bucket_ns,
            timestamp_ns,
        )));
    }

    let mut first_invalid: Option<(&str, reddb_types::DataType)> = None;
    for candidate in DEFAULT_TIME_BUCKET_COLUMNS {
        let Some(value) = lookup_row_ci(row, candidate) else {
            continue;
        };
        if matches!(value, Value::Null) {
            continue;
        }
        if let Some(timestamp_ns) = value_to_bucket_timestamp_ns(value) {
            return Ok(Value::UnsignedInteger(bucket_start_ns(
                bucket_ns,
                timestamp_ns,
            )));
        }
        if first_invalid.is_none() {
            first_invalid = Some((candidate, value.data_type()));
        }
    }

    if let Some((column, data_type)) = first_invalid {
        return Err(RedDBError::Query(format!(
            "TIME_BUCKET: invalid timestamp value of type {data_type:?} in column `{column}`"
        )));
    }
    Ok(Value::Null)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum OrdGroupValueV2 {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    FloatBits(u64),
    Text(String),
}

impl OrdGroupValueV2 {
    pub fn from_value(value: Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Boolean(flag) => Self::Bool(flag),
            Value::Integer(signed) | Value::BigInt(signed) | Value::Timestamp(signed) => {
                Self::Int(signed)
            }
            Value::UnsignedInteger(unsigned) => Self::Uint(unsigned),
            Value::Float(float_value) => Self::FloatBits(float_value.to_bits()),
            Value::Text(text) => Self::Text(text.to_string()),
            other => Self::Text(format!("{other:?}")),
        }
    }

    pub fn to_value(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Bool(flag) => Value::Boolean(*flag),
            Self::Int(signed) => Value::Integer(*signed),
            Self::Uint(unsigned) => Value::UnsignedInteger(*unsigned),
            Self::FloatBits(bits) => Value::Float(f64::from_bits(*bits)),
            Self::Text(text) => Value::text(text.clone()),
        }
    }

    pub fn type_tag(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Bool(_) => 1,
            Self::Int(_) => 2,
            Self::Uint(_) => 3,
            Self::FloatBits(_) => 4,
            Self::Text(_) => 5,
        }
    }
}

impl Ord for OrdGroupValueV2 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.type_tag()
            .cmp(&other.type_tag())
            .then_with(|| match (self, other) {
                (Self::Null, Self::Null) => Ordering::Equal,
                (Self::Bool(lhs), Self::Bool(rhs)) => lhs.cmp(rhs),
                (Self::Int(lhs), Self::Int(rhs)) => lhs.cmp(rhs),
                (Self::Uint(lhs), Self::Uint(rhs)) => lhs.cmp(rhs),
                (Self::FloatBits(lhs), Self::FloatBits(rhs)) => {
                    f64::from_bits(*lhs).total_cmp(&f64::from_bits(*rhs))
                }
                (Self::Text(lhs), Self::Text(rhs)) => lhs.cmp(rhs),
                _ => unreachable!("invariant: type_tag uniquely identifies OrdGroupValueV2"),
            })
    }
}

impl PartialOrd for OrdGroupValueV2 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct HistogramPartialSlot {
    expected_bounds: Option<Arc<[f64]>>,
    histogram: Option<ExplicitBucketHistogram>,
}

impl HistogramPartialSlot {
    pub fn new_state(bounds: Arc<[f64]>) -> RedDBResult<Self> {
        let validated = ExplicitBucketHistogram::new(bounds.to_vec())
            .map_err(|err| RedDBError::Query(format!("HISTOGRAM_STATE: {err}")))?;
        let normalized_bounds: Arc<[f64]> = Arc::from(validated.bounds());
        assert!(
            !normalized_bounds.is_empty() && normalized_bounds.len() <= HISTOGRAM_BUCKETS_MAX,
            "invariant: validated histogram bounds length is within 1..=HISTOGRAM_BUCKETS_MAX"
        );
        Ok(Self {
            expected_bounds: Some(normalized_bounds),
            histogram: None,
        })
    }

    pub fn new_merge() -> Self {
        Self {
            expected_bounds: None,
            histogram: None,
        }
    }

    pub fn expected_bounds(&self) -> Option<&[f64]> {
        self.expected_bounds.as_deref()
    }

    pub fn histogram(&self) -> Option<&ExplicitBucketHistogram> {
        self.histogram.as_ref()
    }

    pub fn observe_value(&mut self, value: &Value) -> RedDBResult<()> {
        if matches!(value, Value::Null) {
            return Ok(());
        }
        let observation = histogram_observation_f64(value).ok_or_else(|| {
            RedDBError::Query(format!(
                "HISTOGRAM_STATE: observation must be numeric, got {:?}",
                value.data_type()
            ))
        })?;
        if let Some(hist) = &mut self.histogram {
            hist.observe(observation)
                .map_err(|err| RedDBError::Query(format!("HISTOGRAM_STATE: {err}")))?;
            return Ok(());
        }
        let expected = self.expected_bounds.as_ref().ok_or_else(|| {
            RedDBError::Query("HISTOGRAM_STATE: slot has no configured bucket bounds".to_string())
        })?;
        let mut hist = ExplicitBucketHistogram::new(expected.to_vec())
            .map_err(|err| RedDBError::Query(format!("HISTOGRAM_STATE: {err}")))?;
        hist.observe(observation)
            .map_err(|err| RedDBError::Query(format!("HISTOGRAM_STATE: {err}")))?;
        assert_eq!(
            hist.bounds().len(),
            expected.len(),
            "invariant: initialized histogram bounds match configured schema"
        );
        self.histogram = Some(hist);
        Ok(())
    }

    pub fn merge_value(&mut self, value: &Value) -> RedDBResult<()> {
        let Some(incoming) = Self::decode_wire_value(value)? else {
            return Ok(());
        };
        self.merge_histogram(&incoming)
    }

    pub fn merge_histogram(&mut self, incoming: &ExplicitBucketHistogram) -> RedDBResult<()> {
        if let Some(expected) = self.expected_bounds.as_deref() {
            check_bounds_compatible(expected, incoming.bounds())?;
        }
        match &mut self.histogram {
            Some(existing) => existing
                .merge(incoming)
                .map_err(|err| RedDBError::Query(format!("HISTOGRAM_MERGE: {err}"))),
            None => {
                self.histogram = Some(incoming.clone());
                Ok(())
            }
        }
    }

    pub fn merge_slot(&mut self, other: &Self) -> RedDBResult<()> {
        match (
            self.expected_bounds.as_deref(),
            other.expected_bounds.as_deref(),
        ) {
            (Some(lhs), Some(rhs)) => check_bounds_compatible(lhs, rhs)?,
            (None, Some(rhs)) => {
                if let Some(existing) = &self.histogram {
                    check_bounds_compatible(rhs, existing.bounds())?;
                }
                self.expected_bounds = other.expected_bounds.clone();
            }
            (Some(_), None) | (None, None) => {}
        }
        if let Some(incoming) = &other.histogram {
            self.merge_histogram(incoming)?;
        }
        Ok(())
    }

    pub fn encode_wire_value(&self) -> Value {
        match &self.histogram {
            Some(hist) => Value::text(base64_encode(&hist.encode_binary())),
            None => Value::Null,
        }
    }

    pub fn decode_wire_value(val: &Value) -> RedDBResult<Option<ExplicitBucketHistogram>> {
        if matches!(val, Value::Null) {
            return Ok(None);
        }
        let bytes = decode_blob_or_base64(val, "HISTOGRAM_MERGE")?;
        let histogram = ExplicitBucketHistogram::decode_binary(&bytes)
            .map_err(|err| RedDBError::Query(format!("HISTOGRAM_MERGE: {err}")))?;
        Ok(Some(histogram))
    }

    pub fn decode_wire_value_with_bounds(
        val: &Value,
        expected_bounds: &[f64],
    ) -> RedDBResult<Option<ExplicitBucketHistogram>> {
        let Some(histogram) = Self::decode_wire_value(val)? else {
            return Ok(None);
        };
        check_bounds_compatible(expected_bounds, histogram.bounds())?;
        Ok(Some(histogram))
    }

    pub fn finalize_value(&self) -> Value {
        match &self.histogram {
            Some(hist) => Value::Blob(hist.encode_binary()),
            None => Value::Null,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PostAggScalar {
    HistogramQuantile(f64),
    HistogramMean,
    HistogramCount,
}

impl PostAggScalar {
    pub fn contract_tag(&self) -> String {
        match self {
            Self::HistogramQuantile(quantile) => {
                format!("hist_q:{:016x}", normalize_zero(*quantile).to_bits())
            }
            Self::HistogramMean => "hist_mean".to_string(),
            Self::HistogramCount => "hist_count".to_string(),
        }
    }
}

pub fn apply_post_agg_scalar(scalar: &PostAggScalar, histogram_value: Value) -> RedDBResult<Value> {
    if let PostAggScalar::HistogramQuantile(quantile) = scalar {
        if !quantile.is_finite() || !(0.0..=1.0).contains(quantile) {
            return Err(RedDBError::Query(format!(
                "HISTOGRAM_QUANTILE: histogram quantile {quantile} must be finite and within 0.0..=1.0"
            )));
        }
    }

    let function_name = match scalar {
        PostAggScalar::HistogramQuantile(_) => "HISTOGRAM_QUANTILE",
        PostAggScalar::HistogramMean => "HISTOGRAM_MEAN",
        PostAggScalar::HistogramCount => "HISTOGRAM_COUNT",
    };

    let bytes = match histogram_value {
        Value::Null => return Ok(Value::Null),
        Value::Blob(bytes) => bytes,
        other => {
            return Err(RedDBError::Query(format!(
                "{function_name}: requires a BLOB RHB1 histogram state, got {:?}",
                other.data_type()
            )));
        }
    };

    let histogram = ExplicitBucketHistogram::decode_binary(&bytes)
        .map_err(|err| RedDBError::Query(format!("{function_name}: {err}")))?;

    match scalar {
        PostAggScalar::HistogramQuantile(quantile) => histogram
            .quantile(*quantile)
            .map(|value| value.map_or(Value::Null, Value::Float))
            .map_err(|err| RedDBError::Query(format!("HISTOGRAM_QUANTILE: {err}"))),
        PostAggScalar::HistogramMean => Ok(histogram.mean().map_or(Value::Null, Value::Float)),
        PostAggScalar::HistogramCount => {
            let count = i64::try_from(histogram.total_count()).map_err(|_| {
                RedDBError::Query("HISTOGRAM_COUNT: observation count exceeds i64::MAX".to_string())
            })?;
            Ok(Value::Integer(count))
        }
    }
}

pub fn parse_histogram_bounds_from_args(args: &[Expr]) -> RedDBResult<(String, Arc<[f64]>)> {
    let Some(first_arg) = args.first() else {
        return Err(RedDBError::Query(
            "HISTOGRAM_STATE requires a column argument and at least one finite bucket bound"
                .to_string(),
        ));
    };
    let Expr::Column { field, .. } = first_arg else {
        return Err(RedDBError::Query(
            "HISTOGRAM_STATE requires a column argument as its first parameter".to_string(),
        ));
    };
    let column = field_ref_column_name(field)
        .filter(|name| !name.is_empty() && name != "*")
        .ok_or_else(|| {
            RedDBError::Query("HISTOGRAM_STATE requires a valid column reference".to_string())
        })?;

    let bound_args = &args[1..];
    if bound_args.is_empty() {
        return Err(RedDBError::Query(
            "HISTOGRAM_STATE requires at least one finite bucket bound".to_string(),
        ));
    }
    if bound_args.len() > HISTOGRAM_BUCKETS_MAX {
        return Err(RedDBError::Query(format!(
            "HISTOGRAM_STATE: bucket bound count {} exceeds maximum {HISTOGRAM_BUCKETS_MAX}",
            bound_args.len()
        )));
    }

    let mut raw_bounds = Vec::with_capacity(bound_args.len());
    for (index, arg) in bound_args.iter().enumerate() {
        let bound = static_expr_numeric_f64(arg, 0).ok_or_else(|| {
            RedDBError::Query(format!(
                "HISTOGRAM_STATE: bucket bound at index {index} must be a finite numeric literal"
            ))
        })?;
        raw_bounds.push(bound);
    }

    let validated = ExplicitBucketHistogram::new(raw_bounds)
        .map_err(|err| RedDBError::Query(format!("HISTOGRAM_STATE: {err}")))?;
    Ok((column, Arc::from(validated.bounds())))
}

pub fn bounds_contract_tag(bounds: &[f64]) -> String {
    let mut out = String::with_capacity(12 + bounds.len() * 17);
    let _ = write!(out, "b{}:", bounds.len());
    for (index, &bound) in bounds.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        let bits = normalize_zero(bound).to_bits();
        let _ = write!(out, "{bits:016x}");
    }
    out
}

pub fn try_merge_hll_slot(
    slot: &mut Option<HyperLogLog>,
    incoming_value: &Value,
) -> RedDBResult<()> {
    if matches!(incoming_value, Value::Null) {
        return Ok(());
    }
    let bytes = decode_blob_or_base64(incoming_value, "HLL_MERGE")?;
    let incoming = HyperLogLog::from_bytes(bytes).ok_or_else(|| {
        RedDBError::Query("HLL_MERGE: corrupt or invalid-precision HyperLogLog state".to_string())
    })?;
    try_merge_hll_states(slot, Some(&incoming))
}

pub fn try_merge_hll_states(
    dst: &mut Option<HyperLogLog>,
    src: Option<&HyperLogLog>,
) -> RedDBResult<()> {
    let Some(incoming) = src else {
        return Ok(());
    };
    match dst {
        Some(existing) => existing
            .try_merge(incoming)
            .map_err(|err| RedDBError::Query(format!("HLL_MERGE: {err}"))),
        None => {
            *dst = Some(incoming.clone());
            Ok(())
        }
    }
}

fn field_ref_column_name(field: &FieldRef) -> Option<String> {
    match field {
        FieldRef::TableColumn { column, .. } => Some(column.clone()),
        FieldRef::NodeProperty { property, .. } | FieldRef::EdgeProperty { property, .. } => {
            Some(property.clone())
        }
        FieldRef::NodeId { .. } => Some("id".to_string()),
    }
}

fn lookup_row_ci<'a>(row: &'a BTreeMap<String, Value>, column: &str) -> Option<&'a Value> {
    if let Some(value) = row.get(column) {
        return Some(value);
    }
    row.iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(column))
        .map(|(_, value)| value)
}

fn normalize_zero(value: f64) -> f64 {
    if value == 0.0 {
        0.0
    } else {
        value
    }
}

fn histogram_observation_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Integer(signed) | Value::BigInt(signed) => Some(*signed as f64),
        Value::UnsignedInteger(unsigned) => Some(*unsigned as f64),
        Value::Float(float_value) => Some(*float_value),
        Value::Decimal(scaled) => Some(decimal_to_f64(*scaled)),
        _ => None,
    }
}

fn static_expr_numeric_f64(expr: &Expr, depth: u32) -> Option<f64> {
    if depth > JSON_LITERAL_MAX_DEPTH {
        return None;
    }
    match expr {
        Expr::Literal { value, .. } => histogram_observation_f64(value),
        Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand,
            ..
        } => static_expr_numeric_f64(operand, depth + 1).map(|value| -value),
        _ => None,
    }
}

fn decode_blob_or_base64(value: &Value, context: &str) -> RedDBResult<Vec<u8>> {
    match value {
        Value::Blob(bytes) => Ok(bytes.clone()),
        Value::Text(encoded) => Base64::Standard.decode(encoded.as_ref()).ok_or_else(|| {
            RedDBError::Query(format!("{context}: invalid base64-encoded binary payload"))
        }),
        other => Err(RedDBError::Query(format!(
            "{context}: expected BLOB or base64 TEXT payload, got {:?}",
            other.data_type()
        ))),
    }
}

fn check_bounds_compatible(expected: &[f64], actual: &[f64]) -> RedDBResult<()> {
    if expected.len() != actual.len() {
        return Err(RedDBError::Query(format!(
            "HISTOGRAM_MERGE: incompatible histogram bound count (expected={}, actual={})",
            expected.len(),
            actual.len()
        )));
    }
    for (index, (&lhs, &rhs)) in expected.iter().zip(actual.iter()).enumerate() {
        if normalize_zero(lhs).to_bits() != normalize_zero(rhs).to_bits() {
            return Err(RedDBError::Query(format!(
                "HISTOGRAM_MERGE: incompatible histogram bound at index {index} (expected={lhs}, actual={rhs})"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::ast::Span;

    const FIVE_MIN_NS: u64 = 300_000_000_000;
    const BASE_TS_NS: u64 = 1_700_000_000_000_000_000;

    fn make_time_bucket_expr(duration: Value, ts_col: Option<&str>) -> Expr {
        let mut args = vec![Expr::lit(duration)];
        if let Some(col) = ts_col {
            args.push(Expr::col(FieldRef::column("", col)));
        }
        Expr::FunctionCall {
            name: "time_bucket".to_string(),
            args,
            span: Span::synthetic(),
        }
    }

    fn make_telemetry_row(index: u32) -> BTreeMap<String, Value> {
        let bucket_offset = u64::from(index % 6);
        let intra_bucket_ns = match index % 5 {
            0 => 0,
            1 => 1,
            2 => FIVE_MIN_NS / 2,
            3 => FIVE_MIN_NS - 1,
            _ => u64::from(index) * 1_000_000,
        };
        let ts_ns = (BASE_TS_NS / FIVE_MIN_NS) * FIVE_MIN_NS
            + bucket_offset * FIVE_MIN_NS
            + intra_bucket_ns;
        let latency = if index % 41 == 0 {
            Value::Null
        } else {
            let steps = (index * 37 + 13) % 1200;
            Value::Float(f64::from(steps) * 0.25)
        };
        let user_id = if index % 53 == 0 {
            Value::Null
        } else {
            Value::text(format!("user-{}", index % 197))
        };

        let mut row = BTreeMap::new();
        row.insert("ts".to_string(), Value::UnsignedInteger(ts_ns));
        row.insert("latency_ms".to_string(), latency);
        row.insert("user_id".to_string(), user_id);
        row
    }

    fn assert_value_bit_exact(lhs: &Value, rhs: &Value, context: &str) {
        match (lhs, rhs) {
            (Value::Float(a), Value::Float(b)) => {
                assert_eq!(a.to_bits(), b.to_bits(), "{context}: lhs={a}, rhs={b}");
            }
            _ => assert_eq!(lhs, rhs, "{context}"),
        }
    }

    type TelemetryGroupMap = BTreeMap<OrdGroupValueV2, (HistogramPartialSlot, Option<HyperLogLog>)>;

    fn aggregate_rows_locally(
        rows: &[BTreeMap<String, Value>],
        group_expr: &DistGroupExpr,
        latency_col: &str,
        bounds: &Arc<[f64]>,
    ) -> TelemetryGroupMap {
        let mut groups: TelemetryGroupMap = BTreeMap::new();
        for row in rows {
            let bucket_val = eval_dist_group_expr(group_expr, row).expect("eval time_bucket");
            assert!(
                matches!(bucket_val, Value::UnsignedInteger(_)),
                "time_bucket must emit UnsignedInteger"
            );
            let group_key = OrdGroupValueV2::from_value(bucket_val);
            let (hist_slot, hll_slot) = groups.entry(group_key).or_insert_with(|| {
                (
                    HistogramPartialSlot::new_state(Arc::clone(bounds)).expect("valid state slot"),
                    None,
                )
            });
            if let Some(val) = row.get(latency_col) {
                hist_slot.observe_value(val).expect("observe latency");
            }
            if let Some(Value::Text(uid)) = row.get("user_id") {
                hll_slot
                    .get_or_insert_with(HyperLogLog::new)
                    .add(uid.as_bytes());
            }
        }
        groups
    }

    #[test]
    fn differential_parity_four_regions_1000_rows_time_bucket_histogram_and_hll() {
        let group_ast = make_time_bucket_expr(Value::text("5m"), Some("ts"));
        let group_expr =
            parse_dist_group_expr(&group_ast).expect("valid time_bucket expression parses");
        let hist_args = vec![
            Expr::col(FieldRef::column("", "latency_ms")),
            Expr::lit(Value::Integer(10)),
            Expr::lit(Value::Integer(50)),
            Expr::lit(Value::Integer(200)),
        ];
        let (latency_col, bounds) =
            parse_histogram_bounds_from_args(&hist_args).expect("valid histogram bounds parse");
        assert_eq!(latency_col, "latency_ms");

        let all_rows: Vec<BTreeMap<String, Value>> =
            (0u32..1_000u32).map(make_telemetry_row).collect();
        let single_groups = aggregate_rows_locally(&all_rows, &group_expr, &latency_col, &bounds);

        // Four uneven simulated regional ranges -> wire encode -> coordinator merge.
        let region_slices: [&[BTreeMap<String, Value>]; 4] = [
            &all_rows[0..173],
            &all_rows[173..511],
            &all_rows[511..829],
            &all_rows[829..1_000],
        ];
        let mut merged_groups: TelemetryGroupMap = BTreeMap::new();
        for slice in region_slices {
            let local_groups = aggregate_rows_locally(slice, &group_expr, &latency_col, &bounds);
            for (group_key, (local_hist, local_hll)) in local_groups {
                let wire_key = OrdGroupValueV2::from_value(group_key.to_value());
                let wire_hist = local_hist.encode_wire_value();
                let wire_hll = local_hll.as_ref().map_or(Value::Null, |hll| {
                    Value::text(base64_encode(hll.as_bytes()))
                });

                let (coord_hist, coord_hll) = merged_groups.entry(wire_key).or_insert_with(|| {
                    (
                        HistogramPartialSlot::new_state(Arc::clone(&bounds))
                            .expect("valid coord state slot"),
                        None,
                    )
                });
                coord_hist
                    .merge_value(&wire_hist)
                    .expect("coordinator histogram merge succeeds");
                try_merge_hll_slot(coord_hll, &wire_hll).expect("coordinator HLL merge succeeds");
            }
        }

        assert_eq!(merged_groups.len(), 6);
        assert_eq!(merged_groups.len(), single_groups.len());

        let scalars = [
            PostAggScalar::HistogramQuantile(0.5),
            PostAggScalar::HistogramQuantile(0.95),
            PostAggScalar::HistogramMean,
            PostAggScalar::HistogramCount,
        ];
        for ((single_key, (single_hist, single_hll)), (dist_key, (dist_hist, dist_hll))) in
            single_groups.iter().zip(merged_groups.iter())
        {
            assert_eq!(single_key, dist_key);
            assert!(
                matches!(dist_key.to_value(), Value::UnsignedInteger(_)),
                "round-tripped time_bucket key must stay UnsignedInteger"
            );

            let single_blob = single_hist.finalize_value();
            let dist_blob = dist_hist.finalize_value();
            assert_eq!(
                dist_blob, single_blob,
                "RHB1 binary bytes must match bit-for-bit"
            );

            for scalar in &scalars {
                let expected = apply_post_agg_scalar(scalar, single_blob.clone())
                    .expect("single-node scalar ok");
                let actual = apply_post_agg_scalar(scalar, dist_blob.clone())
                    .expect("distributed scalar ok");
                assert_value_bit_exact(&actual, &expected, &scalar.contract_tag());
            }

            assert_eq!(dist_hll, single_hll, "HLL registers must match exactly");
            let single_count = single_hll.as_ref().map_or(0, HyperLogLog::count);
            let dist_count = dist_hll.as_ref().map_or(0, HyperLogLog::count);
            assert_eq!(dist_count, single_count);
            assert!(dist_count > 0);
        }
    }

    #[test]
    fn dist_group_expr_parses_evaluates_and_builds_injective_contract_keys() {
        let col_expr = parse_dist_group_expr(&Expr::col(FieldRef::column("m", "Region")))
            .expect("column parses");
        assert_eq!(col_expr, DistGroupExpr::Column("Region".to_string()));
        assert_eq!(col_expr.contract_key(), "col:6:region");

        let tb_default = parse_dist_group_expr(&make_time_bucket_expr(Value::text("5m"), None))
            .expect("1-arg time_bucket parses");
        let tb_explicit =
            parse_dist_group_expr(&make_time_bucket_expr(Value::text("300s"), Some("TS")))
                .expect("2-arg time_bucket parses");
        let tb_explicit_alt =
            parse_dist_group_expr(&make_time_bucket_expr(Value::text("5m"), Some("ts")))
                .expect("equivalent duration parses");

        assert_eq!(tb_default.contract_key(), "tb:300000000000:default");
        assert_eq!(tb_explicit.contract_key(), "tb:300000000000:col:2:ts");
        assert!(tb_explicit.matches_group_expr(&tb_explicit_alt));
        assert_ne!(tb_default.contract_key(), tb_explicit.contract_key());

        // Column literally named like a time-bucket tag cannot collide with TimeBucket.
        let tricky_col = DistGroupExpr::Column("tb:300000000000:default".to_string());
        assert_ne!(tricky_col.contract_key(), tb_default.contract_key());

        // Invalid time_bucket expressions return None.
        assert!(
            parse_dist_group_expr(&make_time_bucket_expr(Value::text("not-a-dur"), None)).is_none()
        );
        assert!(
            parse_dist_group_expr(&make_time_bucket_expr(Value::Integer(-5), Some("ts"))).is_none()
        );
        assert!(parse_dist_group_expr(&Expr::FunctionCall {
            name: "time_bucket".to_string(),
            args: vec![],
            span: Span::synthetic(),
        })
        .is_none());
        assert!(parse_dist_group_expr(&Expr::FunctionCall {
            name: "time_bucket".to_string(),
            args: vec![Expr::lit(Value::text("5m")), Expr::lit(Value::Integer(123))],
            span: Span::synthetic(),
        })
        .is_none());

        // Evaluate 1-arg fallback and 2-arg explicit timestamp + error on invalid type.
        let mut row = BTreeMap::new();
        row.insert("region".to_string(), Value::text("us-east-1"));
        row.insert(
            "timestamp_ns".to_string(),
            Value::UnsignedInteger(FIVE_MIN_NS * 10 + 42),
        );
        row.insert("ts".to_string(), Value::TimestampMs(600_005));

        assert_eq!(
            eval_dist_group_expr(&col_expr, &row).expect("ci column lookup"),
            Value::text("us-east-1")
        );
        assert_eq!(
            eval_dist_group_expr(&tb_default, &row).expect("default timestamp_ns bucket"),
            Value::UnsignedInteger(FIVE_MIN_NS * 10)
        );
        assert_eq!(
            eval_dist_group_expr(&tb_explicit, &row).expect("TimestampMs bucket"),
            Value::UnsignedInteger(600_000_000_000)
        );

        let mut bad_row = BTreeMap::new();
        bad_row.insert("ts".to_string(), Value::text("not-a-timestamp"));
        assert!(eval_dist_group_expr(&tb_explicit, &bad_row).is_err());

        let empty_row = BTreeMap::new();
        assert_eq!(
            eval_dist_group_expr(&tb_default, &empty_row).expect("missing ts -> Null"),
            Value::Null
        );
    }

    #[test]
    fn ord_group_value_v2_preserves_unsigned_integer_parity_and_ordering() {
        let high_u64 = u64::try_from(i64::MAX).expect("i64::MAX fits u64") + 1;
        for sample in [0u64, 42, BASE_TS_NS, high_u64, u64::MAX] {
            let key = OrdGroupValueV2::from_value(Value::UnsignedInteger(sample));
            assert_eq!(key, OrdGroupValueV2::Uint(sample));
            assert_eq!(key.to_value(), Value::UnsignedInteger(sample));
        }

        let signed = OrdGroupValueV2::from_value(Value::Integer(42));
        let unsigned = OrdGroupValueV2::from_value(Value::UnsignedInteger(42));
        assert_ne!(signed, unsigned);
        assert!(signed < unsigned);
        assert_eq!(signed.to_value(), Value::Integer(42));
        assert_eq!(unsigned.to_value(), Value::UnsignedInteger(42));

        let ordered = [
            OrdGroupValueV2::from_value(Value::Null),
            OrdGroupValueV2::from_value(Value::Boolean(false)),
            OrdGroupValueV2::from_value(Value::Boolean(true)),
            OrdGroupValueV2::from_value(Value::Integer(-5)),
            OrdGroupValueV2::from_value(Value::Integer(5)),
            OrdGroupValueV2::from_value(Value::UnsignedInteger(0)),
            OrdGroupValueV2::from_value(Value::UnsignedInteger(u64::MAX)),
            OrdGroupValueV2::from_value(Value::Float(-1.5)),
            OrdGroupValueV2::from_value(Value::Float(1.5)),
            OrdGroupValueV2::from_value(Value::text("alpha")),
            OrdGroupValueV2::from_value(Value::text("zeta")),
        ];
        for pair in ordered.windows(2) {
            assert!(pair[0] < pair[1], "expected {:?} < {:?}", pair[0], pair[1]);
        }
    }

    #[test]
    fn histogram_partial_slot_rejects_incompatible_bounds_and_corrupt_rhb1() {
        let bounds_a: Arc<[f64]> = Arc::from([10.0, 50.0, 200.0].as_slice());
        let bounds_b: Arc<[f64]> = Arc::from([10.0, 60.0, 200.0].as_slice());

        let mut slot_a = HistogramPartialSlot::new_state(Arc::clone(&bounds_a)).expect("slot_a");
        slot_a.observe_value(&Value::Float(25.0)).expect("obs a");

        let mut slot_b = HistogramPartialSlot::new_state(Arc::clone(&bounds_b)).expect("slot_b");
        slot_b.observe_value(&Value::Float(25.0)).expect("obs b");

        // Mismatched bounds rejected on merge_slot, merge_value, and decode_wire_value_with_bounds.
        let snapshot_a = slot_a.clone();
        assert!(slot_a.merge_slot(&slot_b).is_err());
        assert_eq!(slot_a, snapshot_a);

        let wire_b = slot_b.encode_wire_value();
        assert!(slot_a.merge_value(&wire_b).is_err());
        assert_eq!(slot_a, snapshot_a);
        assert!(HistogramPartialSlot::decode_wire_value_with_bounds(&wire_b, &bounds_a).is_err());

        // Even an initially empty state slot rejects mismatched-bounds wire payloads.
        let mut empty_a = HistogramPartialSlot::new_state(Arc::clone(&bounds_a)).expect("empty_a");
        assert!(empty_a.merge_value(&wire_b).is_err());
        assert!(empty_a.histogram().is_none());

        // HISTOGRAM_MERGE slot fails closed on incompatible incoming blobs.
        let mut merge_slot = HistogramPartialSlot::new_merge();
        merge_slot
            .merge_value(&slot_a.finalize_value())
            .expect("first blob sets schema");
        assert!(merge_slot.merge_value(&slot_b.finalize_value()).is_err());

        // Corrupt RHB1 payloads and invalid wire encodings fail closed.
        for bad_val in [
            Value::Blob(b"RHB1_CORRUPT".to_vec()),
            Value::Blob(b"NOPE_MAGIC_BYTES".to_vec()),
            Value::Blob(Vec::new()),
            Value::text("!!!not-valid-base64!!!"),
            Value::text(base64_encode(b"RHB1\x01\x00")),
            Value::Integer(42),
        ] {
            assert!(
                HistogramPartialSlot::decode_wire_value(&bad_val).is_err(),
                "expected decode error for {bad_val:?}"
            );
            assert!(
                merge_slot.merge_value(&bad_val).is_err(),
                "expected merge error for {bad_val:?}"
            );
        }

        // Non-finite and non-numeric observations fail closed.
        assert!(slot_a.observe_value(&Value::Float(f64::NAN)).is_err());
        assert!(slot_a.observe_value(&Value::Float(f64::INFINITY)).is_err());
        assert!(slot_a.observe_value(&Value::text("invalid")).is_err());

        // PostAggScalar fails closed on invalid quantiles and non-blob inputs, returns Null on Null.
        assert_eq!(
            apply_post_agg_scalar(&PostAggScalar::HistogramMean, Value::Null).expect("null mean"),
            Value::Null
        );
        assert_eq!(
            apply_post_agg_scalar(&PostAggScalar::HistogramCount, Value::Null).expect("null count"),
            Value::Null
        );
        assert_eq!(
            apply_post_agg_scalar(&PostAggScalar::HistogramQuantile(0.99), Value::Null)
                .expect("null quantile"),
            Value::Null
        );
        assert!(
            apply_post_agg_scalar(&PostAggScalar::HistogramQuantile(1.5), Value::Null).is_err()
        );
        assert!(
            apply_post_agg_scalar(&PostAggScalar::HistogramQuantile(f64::NAN), Value::Null)
                .is_err()
        );
        assert!(apply_post_agg_scalar(
            &PostAggScalar::HistogramMean,
            Value::Blob(b"RHB1_BAD".to_vec())
        )
        .is_err());
        assert!(
            apply_post_agg_scalar(&PostAggScalar::HistogramCount, Value::text("not-blob")).is_err()
        );
    }

    #[test]
    fn parse_histogram_bounds_from_args_validates_and_tags_ieee754_bits() {
        let neg_ten = Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand: Box::new(Expr::lit(Value::Integer(10))),
            span: Span::synthetic(),
        };
        let valid_args = vec![
            Expr::col(FieldRef::column("", "latency_ms")),
            neg_ten,
            Expr::lit(Value::Float(-0.0)),
            Expr::lit(Value::Float(50.5)),
        ];
        let (col, bounds) =
            parse_histogram_bounds_from_args(&valid_args).expect("valid bounds parse");
        assert_eq!(col, "latency_ms");
        assert_eq!(bounds.as_ref(), &[-10.0, 0.0, 50.5]);
        assert_eq!(bounds[1].to_bits(), 0.0f64.to_bits());

        assert_eq!(
            bounds_contract_tag(&[-10.0, -0.0, 50.5]),
            bounds_contract_tag(&[-10.0, 0.0, 50.5])
        );
        assert_ne!(
            bounds_contract_tag(&[10.0, 50.0]),
            bounds_contract_tag(&[10.0, f64::from_bits(50.0f64.to_bits() + 1)])
        );

        // Fail closed on empty, missing bounds, unsorted, duplicate, non-finite, or > max bounds.
        assert!(parse_histogram_bounds_from_args(&[]).is_err());
        assert!(parse_histogram_bounds_from_args(&[Expr::lit(Value::Integer(1))]).is_err());
        assert!(parse_histogram_bounds_from_args(&[Expr::col(FieldRef::column("", "x"))]).is_err());
        assert!(parse_histogram_bounds_from_args(&[
            Expr::col(FieldRef::column("", "x")),
            Expr::lit(Value::Integer(50)),
            Expr::lit(Value::Integer(10)),
        ])
        .is_err());
        assert!(parse_histogram_bounds_from_args(&[
            Expr::col(FieldRef::column("", "x")),
            Expr::lit(Value::Integer(10)),
            Expr::lit(Value::Integer(10)),
        ])
        .is_err());
        assert!(parse_histogram_bounds_from_args(&[
            Expr::col(FieldRef::column("", "x")),
            Expr::lit(Value::Float(f64::NAN)),
        ])
        .is_err());

        let mut too_many = Vec::with_capacity(HISTOGRAM_BUCKETS_MAX + 2);
        too_many.push(Expr::col(FieldRef::column("", "x")));
        for i in 1..=(HISTOGRAM_BUCKETS_MAX + 1) {
            let val = i64::try_from(i).expect("bound index fits i64");
            too_many.push(Expr::lit(Value::Integer(val)));
        }
        assert!(parse_histogram_bounds_from_args(&too_many).is_err());
    }

    #[test]
    fn hll_merge_fails_closed_on_precision_mismatch_and_corrupt_blobs() {
        let mut hll_p14_a = HyperLogLog::with_precision(14).expect("p14 valid");
        let mut hll_p14_b = HyperLogLog::with_precision(14).expect("p14 valid");
        for i in 0u32..100u32 {
            hll_p14_a.add(format!("a-{i}").as_bytes());
        }
        for i in 50u32..150u32 {
            hll_p14_b.add(format!("a-{i}").as_bytes());
        }

        let mut slot: Option<HyperLogLog> = None;
        try_merge_hll_slot(&mut slot, &Value::Null).expect("null is a no-op");
        assert!(slot.is_none());

        try_merge_hll_slot(&mut slot, &Value::Blob(hll_p14_a.as_bytes().to_vec()))
            .expect("raw blob merge ok");
        try_merge_hll_slot(&mut slot, &Value::text(base64_encode(hll_p14_b.as_bytes())))
            .expect("base64 blob merge ok");

        let mut expected = hll_p14_a.clone();
        expected
            .try_merge(&hll_p14_b)
            .expect("compatible direct merge");
        assert_eq!(slot.as_ref(), Some(&expected));

        // Precision mismatch must fail closed without mutating the destination slot.
        let mut hll_p12 = HyperLogLog::with_precision(12).expect("p12 valid");
        hll_p12.add(b"other-precision");
        let before_mismatch = slot.clone();
        assert!(try_merge_hll_states(&mut slot, Some(&hll_p12)).is_err());
        assert_eq!(slot, before_mismatch);
        assert!(try_merge_hll_slot(&mut slot, &Value::Blob(hll_p12.as_bytes().to_vec())).is_err());
        assert_eq!(slot, before_mismatch);

        // Corrupt blobs, invalid base64, and wrong types fail closed.
        for bad_val in [
            Value::Blob(Vec::new()),
            Value::Blob(vec![0u8; 8]),
            Value::Blob(vec![0u8; 100]),
            Value::text("not-valid-base64!!!"),
            Value::text(base64_encode(&[0u8; 100])),
            Value::Integer(99),
        ] {
            assert!(
                try_merge_hll_slot(&mut slot, &bad_val).is_err(),
                "expected HLL merge error for {bad_val:?}"
            );
            assert_eq!(slot, before_mismatch);
        }
    }
}
