//! Native value-argument scalar dispatch shared by server and WASM hosts.
use super::json_functions::*;
use super::temporal::{
    bucket_start_ns, time_bucket_duration, time_ms_since_midnight, value_to_bucket_timestamp_ns,
};
use super::text::{
    position_text, quote_literal_text, slice_left_text, slice_right_text, substring_pattern_text,
    substring_text, trim_text,
};
use super::values::value_as_i64;
use reddb_types::Value;

/// Arguments are already resolved/admitted by the caller. The host supplies
/// time and retains identity, advisory locks, H3/password and unknown functions.
pub trait ValueFunctionHost {
    fn current_unix_ms(&self) -> i64;
    fn fallback_function(&self, name: &str, arguments: &[Value]) -> Option<Value>;
}

pub fn evaluate_value_function_with_host<H: ValueFunctionHost>(
    host: &H,
    name: &str,
    args: &[Value],
) -> Option<Value> {
    match name {
        name if reddb_types::sql_array::is_array_function(name) => {
            reddb_types::sql_array::evaluate_array_function(name, args).ok()
        }
        "UPPER" => match args.first()? {
            Value::Text(s) => Some(Value::text(s.to_uppercase())),
            other => Some(other.clone()),
        },
        "LOWER" => match args.first()? {
            Value::Text(s) => Some(Value::text(s.to_lowercase())),
            other => Some(other.clone()),
        },
        "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" => match args.first()? {
            Value::Text(s) => Some(Value::Integer(s.chars().count() as i64)),
            Value::Blob(b) => Some(Value::Integer(b.len() as i64)),
            Value::Array(a) => Some(Value::Integer(a.len() as i64)),
            _ => Some(Value::Null),
        },
        "CONTAINS" => {
            let haystack = args.first()?;
            let needle = match args.get(1)? {
                Value::Text(text) => text.as_ref(),
                _ => return Some(Value::Null),
            };
            Some(Value::Boolean(value_contains(haystack, needle)))
        }
        "OCTET_LENGTH" => match args.first()? {
            Value::Text(s) => Some(Value::Integer(s.len() as i64)),
            Value::Blob(b) => Some(Value::Integer(b.len() as i64)),
            _ => Some(Value::Null),
        },
        "HLL_COUNT" => match args.first()? {
            Value::Null => Some(Value::Null),
            Value::Blob(bytes) => Some(
                super::sketches::HyperLogLog::from_bytes(bytes.clone())
                    .map(|hll| Value::Integer(hll.count() as i64))
                    .unwrap_or(Value::Null),
            ),
            _ => Some(Value::Null),
        },
        "TDIGEST_QUANTILE" => match args.first()? {
            Value::Null => Some(Value::Null),
            Value::Blob(bytes) => {
                let q = args
                    .get(1)
                    .and_then(super::aggregation::aggregate_value_to_f64)
                    .unwrap_or(0.5)
                    .clamp(0.0, 1.0);
                Some(
                    super::sketches::TDigest::from_bytes(bytes)
                        .and_then(|td| td.quantile(q))
                        .map(Value::Float)
                        .unwrap_or(Value::Null),
                )
            }
            _ => Some(Value::Null),
        },
        "HISTOGRAM_QUANTILE" | "HISTOGRAM_MEAN" | "HISTOGRAM_COUNT" => {
            evaluate_histogram_function(name, args).ok()
        }
        "BIT_LENGTH" => match args.first()? {
            Value::Text(s) => i64::try_from(s.len())
                .ok()?
                .checked_mul(8)
                .map(Value::Integer),
            Value::Blob(b) => i64::try_from(b.len())
                .ok()?
                .checked_mul(8)
                .map(Value::Integer),
            _ => Some(Value::Null),
        },
        "SUBSTRING" | "SUBSTR" => {
            let text = match args.first()? {
                Value::Text(text) => text,
                _ => return Some(Value::Null),
            };
            match args.get(1)? {
                Value::Text(pattern) if name == "SUBSTRING" && args.len() == 2 => {
                    Some(match substring_pattern_text(text, pattern) {
                        Some(matched) => Value::text(matched),
                        None => Value::Null,
                    })
                }
                start_value => {
                    let start = value_as_i64(start_value)?;
                    let count = args.get(2).and_then(value_as_i64);
                    Some(Value::text(substring_text(text, start, count)?))
                }
            }
        }
        "STRPOS" => super::text::postgres_text_search(name, args),
        "ASCII" | "CHR" | "TRANSLATE" | "SPLIT_PART" => {
            super::text::postgres_text_function(name, args)
                .ok()
                .flatten()
        }
        "POSITION" => {
            let needle = match args.first()? {
                Value::Text(text) => text,
                _ => return Some(Value::Null),
            };
            let haystack = match args.get(1)? {
                Value::Text(text) => text,
                _ => return Some(Value::Null),
            };
            Some(Value::Integer(position_text(needle, haystack)))
        }
        "TRIM" | "BTRIM" => {
            let text = match args.first()? {
                Value::Text(text) => text,
                _ => return Some(Value::Null),
            };
            let chars = match args.get(1) {
                None => None,
                Some(Value::Text(chars)) => Some(chars.as_ref()),
                Some(_) => return Some(Value::Null),
            };
            Some(Value::text(trim_text(text, chars, true, true)))
        }
        "LTRIM" => {
            let text = match args.first()? {
                Value::Text(text) => text,
                _ => return Some(Value::Null),
            };
            let chars = match args.get(1) {
                None => None,
                Some(Value::Text(chars)) => Some(chars.as_ref()),
                Some(_) => return Some(Value::Null),
            };
            Some(Value::text(trim_text(text, chars, true, false)))
        }
        "RTRIM" => {
            let text = match args.first()? {
                Value::Text(text) => text,
                _ => return Some(Value::Null),
            };
            let chars = match args.get(1) {
                None => None,
                Some(Value::Text(chars)) => Some(chars.as_ref()),
                Some(_) => return Some(Value::Null),
            };
            Some(Value::text(trim_text(text, chars, false, true)))
        }
        "||" if args.iter().any(Value::is_null) => Some(Value::Null),
        "||" | "CONCAT" => Some(Value::text(
            args.iter()
                .filter(|value| !matches!(value, Value::Null))
                .map(Value::plain_text)
                .collect::<String>(),
        )),
        "CONCAT_WS" => {
            let separator = match args.first()? {
                Value::Null => return Some(Value::Null),
                Value::Text(text) => text.as_ref(),
                other => {
                    return Some(Value::text(
                        args.iter()
                            .skip(1)
                            .filter(|value| !matches!(value, Value::Null))
                            .map(Value::plain_text)
                            .collect::<Vec<_>>()
                            .join(&other.display_string()),
                    ))
                }
            };
            Some(Value::text(
                args.iter()
                    .skip(1)
                    .filter(|value| !matches!(value, Value::Null))
                    .map(Value::plain_text)
                    .collect::<Vec<_>>()
                    .join(separator),
            ))
        }
        "REVERSE" => match args.first()? {
            Value::Text(text) => Some(Value::text(text.chars().rev().collect::<String>())),
            _ => Some(Value::Null),
        },
        "LEFT" => {
            let text = match args.first()? {
                Value::Text(text) => text,
                _ => return Some(Value::Null),
            };
            let count = value_as_i64(args.get(1)?)?;
            Some(Value::text(slice_left_text(text, count)))
        }
        "RIGHT" => {
            let text = match args.first()? {
                Value::Text(text) => text,
                _ => return Some(Value::Null),
            };
            let count = value_as_i64(args.get(1)?)?;
            Some(Value::text(slice_right_text(text, count)))
        }
        "QUOTE_LITERAL" => match args.first()? {
            Value::Null => Some(Value::Null),
            Value::Text(text) => Some(Value::text(quote_literal_text(text))),
            other => Some(Value::text(quote_literal_text(&other.display_string()))),
        },
        "ABS" => match args.first()? {
            Value::Integer(n) => n.checked_abs().map(Value::Integer),
            Value::Float(f) => Some(Value::Float(f.abs())),
            _ => Some(Value::Null),
        },
        "ROUND" | "FLOOR" | "CEIL" => round_value(name, args),
        "COALESCE" => args
            .iter()
            .find(|v| !matches!(v, Value::Null))
            .cloned()
            .or(Some(Value::Null)),
        "NULLIF" | "GREATEST" | "LEAST" => {
            reddb_types::conditional::ConditionalFunction::from_name(name)?.evaluate(args)
        }
        "LIKE" | "ILIKE" | "STARTS_WITH" | "ENDS_WITH" => {
            super::filter::evaluate_text_predicate(name, args)
        }
        "REGEXP_LIKE" => super::text::regexp_like(args).ok().flatten(),
        "__COLLATE_C" => match args {
            [value @ (Value::Text(_) | Value::Null)] => Some(value.clone()),
            _ => None,
        },
        name if reddb_rql::sql_lowering::is_sql_json_function(name) => {
            super::sql_json::evaluate(name, args)
        }
        name if reddb_rql::sql_lowering::is_sql_temporal_function(name) => {
            super::temporal::sql_temporal_function(name, args)
        }
        "NOW" | "CURRENT_TIMESTAMP" => Some(Value::TimestampMs(host.current_unix_ms())),
        "CURRENT_DATE" => Some(Value::Date((host.current_unix_ms() / 86_400_000) as i32)),
        "CURRENT_TIME" => Some(Value::Time(time_ms_since_midnight(host.current_unix_ms()))),
        "UUIDV7" | "UUID_V7" => Some(Value::Uuid(super::uuid_gen::generate_uuid_v7(
            host.current_unix_ms().max(0) as u64,
        ))),
        "GEN_RANDOM_UUID" => Some(Value::Uuid(super::uuid_gen::generate_uuid_v4())),
        "TIME_BUCKET" => {
            let bucket_ns = time_bucket_duration(args.first()?)?;
            let timestamp_ns = args.get(1).and_then(value_to_bucket_timestamp_ns)?;
            Some(Value::UnsignedInteger(bucket_start_ns(
                bucket_ns,
                timestamp_ns,
            )))
        }
        "GEO_DISTANCE" | "HAVERSINE" => {
            let (lat1, lon1, lat2, lon2) = geo_args(args)?;
            Some(Value::Float(crate::geo::haversine_km(
                lat1, lon1, lat2, lon2,
            )))
        }
        "VINCENTY" => {
            let (lat1, lon1, lat2, lon2) = geo_args(args)?;
            Some(Value::Float(crate::geo::vincenty_km(
                lat1, lon1, lat2, lon2,
            )))
        }
        "GEO_BEARING" => {
            let (lat1, lon1, lat2, lon2) = geo_args(args)?;
            Some(Value::Float(crate::geo::bearing(lat1, lon1, lat2, lon2)))
        }
        // `POLYGON((lat lon), …)` — a flat `[lat0, lon0, lat1, lon1, …]`
        // array. The parser guarantees an even argument count of at least
        // three pairs; a coordinate that does not evaluate to a number
        // collapses the whole polygon to NULL.
        "POLYGON" => {
            let coords = args
                .iter()
                .map(|value| value_as_f64(value).map(Value::Float))
                .collect::<Option<Vec<_>>>()?;
            Some(Value::Array(coords))
        }
        // `GEO_WITHIN(col, POLYGON(...))` — the composable form of the
        // `SEARCH SPATIAL WITHIN POLYGON` verb, sharing its exact even-odd
        // inside-test. A row whose column holds no recognizable geo value
        // is outside every polygon, exactly as the verb skips it.
        "GEO_WITHIN" => {
            let vertices = polygon_vertices(args.get(1)?)?;
            let Some((lat, lon)) = geo_point(args.first()?) else {
                return Some(Value::Boolean(false));
            };
            Some(Value::Boolean(crate::geo::point_in_polygon_even_odd(
                lat, lon, &vertices,
            )))
        }
        "POWER" => {
            let base = value_as_f64(args.first()?)?;
            let exp = value_as_f64(args.get(1)?)?;
            Some(Value::Float(base.powf(exp)))
        }
        "CRON" | "CRON_NEXT" | "CRON_OVERLAPS" => evaluate_cron_function(name, args).ok(),
        "TEMPERATURE" | "TEMPERATURE_UNIT" | "TEMPERATURE_VALUE" => {
            temperature_function(name, args)
        }
        "MONEY" => money_from_args(args),
        "MONEY_ASSET" => match args.first()? {
            Value::Money(money) => Some(Value::AssetCode(money.asset_code.clone())),
            _ => Some(Value::Null),
        },
        "MONEY_MINOR" => match args.first()? {
            Value::Money(money) => Some(Value::BigInt(money.minor_units)),
            _ => Some(Value::Null),
        },
        "MONEY_SCALE" => match args.first()? {
            Value::Money(money) => Some(Value::Integer(i64::from(money.scale))),
            _ => Some(Value::Null),
        },
        // ─────────────────────────────────────────────────────────────
        // JSON functions (Phase 1.4 PG parity).
        //
        // Accepts Value::Json, Value::Text (parsed as JSON), or returns
        // Value::Null when the input is not valid JSON.
        // ─────────────────────────────────────────────────────────────
        "JSON_EXTRACT" => json_extract_impl(args.first()?, args.get(1)?, /*as_text=*/ false),
        "JSON_EXTRACT_TEXT" => {
            json_extract_impl(args.first()?, args.get(1)?, /*as_text=*/ true)
        }
        "JSON_PARSE" => json_parse_impl(args.first()?),
        "JSON_SET" => json_set_impl(args.first()?, args.get(1)?, args.get(2)?),
        "JSON_ARRAY_LENGTH" => json_array_length_impl(args.first()?, args.get(1)),
        "JSON_TYPE" => json_type_impl(args.first()?, args.get(1)),
        "JSON_TYPEOF" => super::sql_json::json_typeof(args.first()?),
        "JSON_VALID" => json_valid_impl(args.first()?),
        "JSON_ARRAY" => {
            let arr: Vec<crate::json::Value> = args.iter().map(value_as_json).collect();
            let json = crate::json::Value::Array(arr);
            Some(Value::Json(json.to_string_compact().into_bytes()))
        }
        "JSON_OBJECT" => {
            // Args come as interleaved (key, value, key, value, ...).
            if !args.len().is_multiple_of(2) {
                return Some(Value::Null);
            }
            let mut map = crate::json::Map::new();
            for pair in args.chunks_exact(2) {
                let key: String = match &pair[0] {
                    Value::Text(s) => s.to_string(),
                    other => other.display_string(),
                };
                map.insert(key, value_as_json(&pair[1]));
            }
            let json = crate::json::Value::Object(map);
            Some(Value::Json(json.to_string_compact().into_bytes()))
        }
        _ => host.fallback_function(name, args),
    }
}

/// `None` also for an invalid call. A caller that can report an error asks
/// `reddb_types::rounding` first.
pub(super) fn round_value(name: &str, args: &[Value]) -> Option<Value> {
    if let Some(result) = reddb_types::rounding::evaluate(name, args) {
        return result.ok();
    }
    Some(match (name, args.first()?) {
        ("ROUND", Value::Float(f)) => Value::Float(f.round()),
        ("FLOOR", Value::Float(f)) => Value::Float(f.floor()),
        ("CEIL", Value::Float(f)) => Value::Float(f.ceil()),
        (_, other) => other.clone(),
    })
}

fn money_from_args(args: &[Value]) -> Option<Value> {
    let input = match args {
        [single] => money_arg_text(single)?,
        [left, right] => format!("{} {}", money_arg_text(left)?, money_arg_text(right)?),
        _ => return Some(Value::Null),
    };
    match reddb_types::coerce::coerce(&input, reddb_types::DataType::Money, None) {
        Ok(value) => Some(value),
        Err(_) if args.len() == 2 => {
            let reversed = format!(
                "{} {}",
                money_arg_text(&args[1])?,
                money_arg_text(&args[0])?
            );
            reddb_types::coerce::coerce(&reversed, reddb_types::DataType::Money, None).ok()
        }
        Err(_) => Some(Value::Null),
    }
}

fn money_arg_text(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::Text(text) => Some(text.to_string()),
        Value::AssetCode(code) => Some(code.clone()),
        Value::Currency(code) => Some(String::from_utf8_lossy(code).to_string()),
        other => Some(other.display_string()),
    }
}

fn geo_args(args: &[Value]) -> Option<(f64, f64, f64, f64)> {
    match args {
        [left, right] => {
            let (lat1, lon1) = geo_point(left)?;
            let (lat2, lon2) = geo_point(right)?;
            Some((lat1, lon1, lat2, lon2))
        }
        [left, lat2, lon2] => {
            let (lat1, lon1) = geo_point(left)?;
            Some((lat1, lon1, value_as_f64(lat2)?, value_as_f64(lon2)?))
        }
        [lat1, lon1, lat2, lon2] => Some((
            value_as_f64(lat1)?,
            value_as_f64(lon1)?,
            value_as_f64(lat2)?,
            value_as_f64(lon2)?,
        )),
        _ => None,
    }
}

pub fn geo_point(value: &Value) -> Option<(f64, f64)> {
    crate::geo::recognize_geo_value(value)
}

fn polygon_vertices(value: &Value) -> Option<Vec<(f64, f64)>> {
    let Value::Array(coords) = value else {
        return None;
    };
    if coords.len() < 6 || coords.len() % 2 != 0 {
        return None;
    }
    coords
        .chunks_exact(2)
        .map(|pair| Some((value_as_f64(&pair[0])?, value_as_f64(&pair[1])?)))
        .collect()
}

pub fn value_as_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Float(value) => Some(*value),
        Value::Integer(value) => Some(*value as f64),
        Value::UnsignedInteger(value) => Some(*value as f64),
        Value::BigInt(value) => Some(*value as f64),
        _ => None,
    }
}

fn histogram_numeric_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Float(value) => Some(*value),
        Value::Integer(value) | Value::BigInt(value) => Some(*value as f64),
        Value::UnsignedInteger(value) => Some(*value as f64),
        Value::Decimal(value) => Some(reddb_types::types::decimal_to_f64(*value)),
        _ => None,
    }
}

/// Fail-closed evaluator for `HISTOGRAM_QUANTILE`, `HISTOGRAM_MEAN`, and `HISTOGRAM_COUNT`
/// over deterministic `RHB1` binary histogram payloads.
pub fn evaluate_histogram_function(name: &str, args: &[Value]) -> Result<Value, String> {
    use super::histogram::ExplicitBucketHistogram;
    match (name, args) {
        ("HISTOGRAM_QUANTILE", [state, q_val]) => {
            let q = match q_val {
                Value::Null => None,
                other => {
                    let q = histogram_numeric_f64(other).ok_or_else(|| {
                        "HISTOGRAM_QUANTILE requires a finite numeric quantile in 0.0..=1.0"
                            .to_string()
                    })?;
                    if !q.is_finite() || !(0.0..=1.0).contains(&q) {
                        return Err(format!(
                            "HISTOGRAM_QUANTILE: histogram quantile {q} must be finite \
                             and within 0.0..=1.0"
                        ));
                    }
                    Some(q)
                }
            };
            let hist = match state {
                Value::Null => return Ok(Value::Null),
                Value::Blob(bytes) => ExplicitBucketHistogram::decode_binary(bytes)
                    .map_err(|err| format!("HISTOGRAM_QUANTILE: {err}"))?,
                _ => {
                    return Err(
                        "HISTOGRAM_QUANTILE requires a BLOB RHB1 histogram state".to_string()
                    )
                }
            };
            let Some(q) = q else {
                return Ok(Value::Null);
            };
            hist.quantile(q)
                .map(|opt| opt.map_or(Value::Null, Value::Float))
                .map_err(|err| format!("HISTOGRAM_QUANTILE: {err}"))
        }
        ("HISTOGRAM_QUANTILE", _) => {
            Err("HISTOGRAM_QUANTILE requires 2 arguments (histogram_blob, quantile)".to_string())
        }
        ("HISTOGRAM_MEAN", [Value::Null]) => Ok(Value::Null),
        ("HISTOGRAM_MEAN", [Value::Blob(bytes)]) => {
            let hist = ExplicitBucketHistogram::decode_binary(bytes)
                .map_err(|err| format!("HISTOGRAM_MEAN: {err}"))?;
            Ok(hist.mean().map_or(Value::Null, Value::Float))
        }
        ("HISTOGRAM_MEAN", [_]) => {
            Err("HISTOGRAM_MEAN requires a BLOB RHB1 histogram state".to_string())
        }
        ("HISTOGRAM_MEAN", _) => {
            Err("HISTOGRAM_MEAN requires 1 argument (histogram_blob)".to_string())
        }
        ("HISTOGRAM_COUNT", [Value::Null]) => Ok(Value::Null),
        ("HISTOGRAM_COUNT", [Value::Blob(bytes)]) => {
            let hist = ExplicitBucketHistogram::decode_binary(bytes)
                .map_err(|err| format!("HISTOGRAM_COUNT: {err}"))?;
            let count = i64::try_from(hist.total_count())
                .map_err(|_| "HISTOGRAM_COUNT: observation count exceeds i64::MAX".to_string())?;
            Ok(Value::Integer(count))
        }
        ("HISTOGRAM_COUNT", [_]) => {
            Err("HISTOGRAM_COUNT requires a BLOB RHB1 histogram state".to_string())
        }
        ("HISTOGRAM_COUNT", _) => {
            Err("HISTOGRAM_COUNT requires 1 argument (histogram_blob)".to_string())
        }
        _ => Err(format!("invalid arguments to {name}")),
    }
}

pub fn cron_timestamp_ms(value: &Value) -> Result<i64, String> {
    match value {
        Value::TimestampMs(ms) => Ok(*ms),
        Value::Timestamp(seconds) => seconds
            .checked_mul(1000)
            .ok_or_else(|| "cron timestamp is out of range".to_string()),
        _ => Err("cron requires timestamp arguments".into()),
    }
}

pub fn evaluate_cron_function(name: &str, args: &[Value]) -> Result<Value, String> {
    if name == "CRON" {
        return reddb_types::cron::construct(args);
    }
    match (name, args) {
        ("CRON_NEXT", [_, _]) | ("CRON_OVERLAPS", [_, _, _]) if args.iter().any(Value::is_null) => {
            Ok(Value::Null)
        }
        ("CRON_NEXT", [Value::Cron(schedule), start]) => Ok(schedule
            .next(cron_timestamp_ms(start)?)?
            .map_or(Value::Null, Value::TimestampMs)),
        ("CRON_OVERLAPS", [Value::Cron(schedule), start, end]) => Ok(Value::Boolean(
            schedule.overlaps(cron_timestamp_ms(start)?, cron_timestamp_ms(end)?)?,
        )),
        _ => Err(format!("invalid arguments to {name}")),
    }
}

pub(crate) fn temperature_function(name: &str, args: &[Value]) -> Option<Value> {
    match name {
        "TEMPERATURE" => {
            let Value::Text(text) = args.first()? else {
                return Some(Value::Null);
            };
            Some(
                reddb_types::coerce::coerce(text, reddb_types::DataType::Temperature, None)
                    .unwrap_or(Value::Null),
            )
        }
        "TEMPERATURE_UNIT" => match args.first()? {
            Value::Temperature(value) => Some(Value::text(value.unit().as_str())),
            _ => Some(Value::Null),
        },
        "TEMPERATURE_VALUE" => match (args.first()?, args.get(1)?) {
            (Value::Temperature(value), Value::Text(unit)) => {
                let unit = reddb_types::TemperatureUnit::parse(&unit.to_ascii_uppercase())?;
                Some(Value::Float(value.value_in(unit)))
            }
            _ => Some(Value::Null),
        },
        _ => None,
    }
}
