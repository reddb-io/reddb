//! Native time-bucket conversion and query-clock helpers.
use crate::query::unified::UnifiedRecord;
use reddb_rql::ast::Projection;
use reddb_types::Value;

pub use crate::clock::current_unix_ms;

pub(in crate::query) fn sql_temporal_function(name: &str, arguments: &[Value]) -> Option<Value> {
    if arguments.iter().any(Value::is_null) {
        return Some(Value::Null);
    }
    match (name, arguments) {
        ("__SQL_LOCAL_TIMESTAMP", [Value::Text(input)]) => {
            reddb_types::coerce::parse_sql_local_timestamp(input).map(Value::TimestampMs)
        }
        ("__SQL_LOCAL_TIMESTAMP_TEXT", [input]) => {
            reddb_types::coerce::sql_local_timestamp_text(input).map(Value::text)
        }
        ("DATE_TRUNC", [Value::Text(field), input]) => {
            reddb_types::coerce::truncate_sql_timestamp(field, timestamp_millis(input)?)
                .map(Value::TimestampMs)
        }
        ("DATE_BIN", [Value::Duration(stride), source, origin]) if *stride > 0 => {
            let origin = i128::from(timestamp_millis(origin)?);
            let source = i128::from(timestamp_millis(source)?);
            let stride = i128::from(*stride);
            i64::try_from(source - (source - origin).rem_euclid(stride))
                .ok()
                .map(Value::TimestampMs)
        }
        ("__SQL_LOCAL_TO_ZONED" | "__SQL_ZONED_TO_LOCAL", [source, Value::Text(zone)]) => {
            reddb_types::coerce::sql_timestamp_at_time_zone(
                timestamp_millis(source)?,
                zone,
                name == "__SQL_LOCAL_TO_ZONED",
            )
            .map(Value::TimestampMs)
        }
        ("__SQL_FIXED_INTERVAL", [Value::Text(input)]) => {
            let (negative, magnitude) = match input.trim().strip_prefix('-') {
                Some(magnitude) => (true, magnitude),
                None => (false, input.trim()),
            };
            let millis =
                i64::try_from(reddb_types::duration::parse_duration_ns(magnitude)? / 1_000_000)
                    .ok()?;
            Some(Value::Duration(if negative { -millis } else { millis }))
        }
        ("EXTRACT", [Value::Text(field), input]) if field.eq_ignore_ascii_case("epoch") => {
            extract_epoch(input)
        }
        ("EXTRACT", [Value::Text(field), input]) => extract_calendar(field, input),
        ("MAKE_INTERVAL_SECS", [seconds]) => interval_seconds(seconds),
        _ => None,
    }
}

fn timestamp_millis(value: &Value) -> Option<i64> {
    match value {
        Value::Timestamp(seconds) => seconds.checked_mul(1000),
        Value::TimestampMs(millis) => Some(*millis),
        Value::Date(days) => i64::from(*days).checked_mul(86_400_000),
        _ => None,
    }
}

fn extract_calendar(field: &str, value: &Value) -> Option<Value> {
    let seconds = match value {
        Value::Timestamp(seconds) => *seconds,
        Value::TimestampMs(millis) => millis.div_euclid(1000),
        Value::Date(days) => i64::from(*days) * 86_400,
        _ => return None,
    };
    let (year, month, day) = reddb_types::types::unix_seconds_to_civil_date(seconds);
    let part = match field.to_ascii_lowercase().as_str() {
        "year" if year <= 0 => year - 1,
        "year" => year,
        "month" => i64::from(month),
        "day" => i64::from(day),
        "quarter" => i64::from((month - 1) / 3 + 1),
        "dow" => (seconds.div_euclid(86_400) + 4).rem_euclid(7),
        "isodow" => (seconds.div_euclid(86_400) + 3).rem_euclid(7) + 1,
        _ => return None,
    };
    Some(Value::DecimalText(part.to_string()))
}

fn extract_epoch(value: &Value) -> Option<Value> {
    let millis = match value {
        Value::Date(days) => {
            let seconds = i64::from(*days) * 86_400;
            return Some(Value::DecimalText(seconds.to_string()));
        }
        Value::Duration(millis) => i128::from(*millis),
        Value::Time(millis) => i128::from(*millis),
        Value::Timestamp(seconds) => i128::from(*seconds) * 1000,
        Value::TimestampMs(millis) => i128::from(*millis),
        _ => return None,
    };
    let sign = if millis < 0 { "-" } else { "" };
    let magnitude = millis.abs();
    Some(Value::DecimalText(format!(
        "{sign}{}.{:06}",
        magnitude / 1000,
        magnitude % 1000 * 1000,
    )))
}

/// Fixed elapsed seconds projected into the native millisecond duration.
pub(super) fn interval_seconds(value: &Value) -> Option<Value> {
    let millis = match value {
        Value::Null => return Some(Value::Null),
        Value::Integer(n) | Value::BigInt(n) => n.checked_mul(1000)?,
        Value::UnsignedInteger(n) => i64::try_from(*n).ok()?.checked_mul(1000)?,
        Value::Float(seconds) => {
            let millis = (seconds * 1000.0).round();
            if !((i64::MIN as f64)..-(i64::MIN as f64)).contains(&millis) {
                return None;
            }
            millis as i64
        }
        _ => return None,
    };
    Some(Value::Duration(millis))
}

pub fn time_ms_since_midnight(unix_ms: i64) -> u32 {
    unix_ms.rem_euclid(86_400_000) as u32
}

/// Zero-width buckets preserve the input timestamp, as in the native runtime.
pub fn bucket_start_ns(bucket_ns: u64, timestamp_ns: u64) -> u64 {
    timestamp_ns
        .checked_div(bucket_ns)
        .map(|bucket| bucket * bucket_ns)
        .unwrap_or(timestamp_ns)
}

/// Typed calls accept numeric nanoseconds; legacy projection calls require a literal duration.
pub fn time_bucket_duration(value: &Value) -> Option<u64> {
    match value {
        Value::Text(text) => reddb_types::duration::parse_duration_ns(text),
        Value::UnsignedInteger(value) => Some(*value),
        Value::Integer(value) if *value >= 0 => Some(*value as u64),
        Value::BigInt(value) if *value >= 0 => Some(*value as u64),
        _ => None,
    }
}

pub fn resolve_time_bucket_duration(args: &[Projection], index: usize) -> Option<u64> {
    let Projection::Column(column) = args.get(index)? else {
        return None;
    };
    let literal = reddb_rql::projection_literal::literal_text(column)?;
    reddb_types::duration::parse_duration_ns(literal)
}

/// Preserve legacy raw-field fallback for an unresolved explicit argument.
/// A resolved NULL/invalid value stops resolution. Callers admit source records;
/// timestamp field names do not infer units or apply another input policy.
pub fn resolve_time_bucket_timestamp(
    args: &[Projection],
    source: &UnifiedRecord,
    resolve: &impl Fn(&Projection) -> Option<Value>,
) -> Option<u64> {
    if let Some(value) = args.get(1).and_then(resolve) {
        return value_to_bucket_timestamp_ns(&value);
    }

    source
        .get("timestamp_ns")
        .and_then(value_to_bucket_timestamp_ns)
        .or_else(|| {
            source
                .get("timestamp_ms")
                .and_then(value_to_bucket_timestamp_ns)
        })
        .or_else(|| {
            source
                .get("timestamp")
                .and_then(value_to_bucket_timestamp_ns)
        })
}

pub fn value_to_bucket_timestamp_ns(value: &Value) -> Option<u64> {
    match value {
        Value::UnsignedInteger(v) => Some(*v),
        Value::Integer(v) if *v >= 0 => Some(*v as u64),
        Value::BigInt(v) if *v >= 0 => Some(*v as u64),
        Value::Float(v) if *v >= 0.0 => Some(*v as u64),
        Value::Timestamp(v) if *v >= 0 => (*v as u64).checked_mul(1_000_000_000),
        Value::TimestampMs(v) if *v >= 0 => (*v as u64).checked_mul(1_000_000),
        _ => None,
    }
}
