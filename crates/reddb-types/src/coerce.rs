//! Type coercion and validation for rich types.
//!
//! Converts human-readable input strings into compact native Value representations.
//! Each parser validates format, enforces constraints, and produces the most compact
//! binary encoding possible for the target type.
//!
//! ## Phase 2 cutover bridge
//!
//! The legacy `coerce()` function below is the historical entry point —
//! it owns ~1400 LOC of bespoke parsing logic for every reddb type. Phase 2
//! of the closing plan retires the bulk of it in favor of the catalog-driven
//! resolver in `cast_catalog`, `function_catalog`, `operator_catalog`, and
//! `expr_typing`. The cutover is a *bridge*, not a flag flip: callers that
//! understand the catalog flow call `coerce_via_catalog` first, and only
//! drop into the legacy `coerce()` when the catalog returns `NotCovering`.

use crate::cast_catalog::{find_cast, CastContext};
use crate::types::{DataType, Value};

/// Phase 2 cutover entry point. Routes through the cast catalog when
/// possible, falls back to the legacy `coerce()` text parser when
/// the catalog has no entry for the (src, target) pair.
///
/// `src_type` is the type of `value` BEFORE coercion (typically
/// `DataType::Text` when coming from a JSON literal or SQL parser
/// expression). `target` is the destination column type.
///
/// Resolution:
/// 1. Identity (src == target) → return value unchanged.
/// 2. `cast_catalog::find_cast(src, target, Assignment)` hit → use
///    catalog cast logic (currently delegates to legacy `coerce()`
///    for actual conversion since catalog is metadata-only at Phase 2).
/// 3. Catalog miss → fall back to legacy `coerce()` for backward compat.
///
/// As the catalog grows in later phases, more (src, target) pairs
/// hit the catalog path and the legacy fallback shrinks.
pub fn coerce_via_catalog(
    value: &Value,
    src_type: DataType,
    target: DataType,
    enum_variants: Option<&[String]>,
) -> Result<Value, String> {
    // Identity: zero work.
    if src_type == target {
        return Ok(value.clone());
    }

    // SQL text contents are already decoded; Display adds SQL quoting.
    let input = match value {
        Value::Text(text) => text.to_string(),
        _ => value.display_string(),
    };

    // Catalog lookup at Assignment context (INSERT/UPDATE RHS).
    if find_cast(src_type, target, CastContext::Assignment).is_some() {
        // Catalog says the cast is legal. Delegate the actual byte-level
        // conversion to the legacy `coerce()` text parser using the
        // value's display form.  When the catalog grows native cast
        // function pointers, this branch materializes the function.
        return coerce(&input, target, enum_variants);
    }

    // No catalog entry. Try legacy `coerce()` for backwards compat.
    // Any `Value::text(_)` succeeds via the legacy text parsers; other
    // shapes go through display_string + parse round-trip.
    coerce(&input, target, enum_variants)
}

/// Coerce a string input into the target type. Returns error description on failure.
pub fn coerce(
    input: &str,
    target: DataType,
    enum_variants: Option<&[String]>,
) -> Result<Value, String> {
    match target {
        DataType::Color => parse_color(input),
        DataType::Email => parse_email(input),
        DataType::Url => parse_url(input),
        DataType::Phone => parse_phone(input),
        DataType::Semver => parse_semver(input),
        DataType::Cidr => parse_cidr(input),
        DataType::Date => parse_date(input),
        DataType::Time => parse_time(input),
        DataType::Decimal => parse_decimal(input),
        DataType::Enum => parse_enum(input, enum_variants.unwrap_or(&[])),
        DataType::Integer => parse_signed_integer(input).map(Value::Integer),
        DataType::UnsignedInteger => input
            .parse::<u64>()
            .map(Value::UnsignedInteger)
            .map_err(|e| e.to_string()),
        DataType::Float => input
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|e| e.to_string()),
        DataType::Boolean => parse_boolean(input),
        DataType::Text => Ok(Value::text(input.to_string())),
        DataType::Blob => Ok(Value::Blob(input.as_bytes().to_vec())),
        DataType::Timestamp => match input.parse::<i64>() {
            Ok(seconds) => Ok(Value::Timestamp(seconds)),
            Err(_) => parse_iso_datetime_ms(input).map(|ms| Value::Timestamp(ms.div_euclid(1000))),
        },
        DataType::Duration => input
            .parse::<i64>()
            .map(Value::Duration)
            .map_err(|e| e.to_string()),
        DataType::IpAddr => input
            .trim()
            .parse()
            .map(Value::IpAddr)
            .map_err(|_| "invalid IP address".into()),
        DataType::MacAddr => parse_mac_addr(input).map(Value::MacAddr),
        DataType::Uuid => parse_uuid(input).map(Value::Uuid),
        DataType::NodeRef => Ok(Value::NodeRef(input.to_owned())),
        DataType::EdgeRef => Ok(Value::EdgeRef(input.to_owned())),
        DataType::VectorRef => {
            parse_scoped_ref(input, "vector:").map(|(name, id)| Value::VectorRef(name.into(), id))
        }
        DataType::RowRef => {
            parse_scoped_ref(input, "row:").map(|(name, id)| Value::RowRef(name.into(), id))
        }
        DataType::DecimalText => {
            use crate::utils::json::{parse_json, JsonValue};
            let token = input.trim();
            if matches!(token.as_bytes().first(), Some(b'-' | b'0'..=b'9'))
                && matches!(
                    parse_json(token),
                    Ok(JsonValue::Integer(_) | JsonValue::Number(_) | JsonValue::Decimal(_))
                )
            {
                Ok(Value::DecimalText(token.to_owned()))
            } else {
                Err("expected a JSON numeric literal".into())
            }
        }
        DataType::TimestampMs => parse_timestamp_ms(input),
        DataType::Ipv4 => parse_ipv4(input),
        DataType::Ipv6 => parse_ipv6(input),
        DataType::Subnet => parse_subnet(input),
        DataType::Port => parse_port(input),
        DataType::Latitude => parse_latitude(input),
        DataType::Longitude => parse_longitude(input),
        DataType::GeoPoint => parse_geopoint(input),
        DataType::Country2 => parse_country2(input),
        DataType::Country3 => parse_country3(input),
        DataType::Lang2 => parse_lang2(input),
        DataType::Lang5 => parse_lang5(input),
        DataType::Currency => parse_currency(input),
        DataType::AssetCode => parse_asset_code(input),
        DataType::Money => parse_money(input),
        DataType::Cron => crate::CronSchedule::parse(input, "UTC")
            .map(|value| Value::Cron(std::sync::Arc::new(value))),
        DataType::Temperature => {
            let (amount, unit) = input
                .trim()
                .rsplit_once(char::is_whitespace)
                .ok_or("temperature requires value and unit C/F/K")?;
            let unit = crate::TemperatureUnit::parse(&unit.to_ascii_uppercase())
                .ok_or_else(|| format!("invalid temperature unit: {unit:?} in {input:?}"))?;
            let (minor_units, scale) = parse_normalized_decimal(amount)?;
            crate::Temperature::new(minor_units, scale, unit)
                .map(Value::Temperature)
                .map_err(String::from)
        }
        DataType::ColorAlpha => parse_color_alpha(input),
        DataType::BigInt => parse_signed_integer(input).map(Value::BigInt),
        DataType::Vector => parse_vector(input),
        DataType::KeyRef => parse_key_ref(input),
        DataType::DocRef => parse_doc_ref(input),
        DataType::TableRef => Ok(Value::TableRef(input.to_string())),
        DataType::PageRef => input
            .parse::<u32>()
            .map(Value::PageRef)
            .map_err(|e| e.to_string()),
        DataType::Unknown
        | DataType::Nullable
        | DataType::TextZstd
        | DataType::BlobZstd
        | DataType::Json
        | DataType::Array
        | DataType::Secret
        | DataType::Password => Err(format!("{target} requires a typed value")),
    }
}

fn parse_uuid(input: &str) -> Result<[u8; 16], String> {
    let text = input.trim();
    let compact;
    let hex = match text.len() {
        32 => text,
        36 if text.split('-').map(str::len).eq([8, 4, 4, 4, 12]) => {
            compact = text.replace('-', "");
            &compact
        }
        _ => return Err("invalid UUID".into()),
    };
    if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid UUID".into());
    }
    u128::from_str_radix(hex, 16)
        .map(u128::to_be_bytes)
        .map_err(|_| "invalid UUID".into())
}

fn parse_mac_addr(input: &str) -> Result<[u8; 6], String> {
    let mut bytes = [0; 6];
    let mut parts = input.trim().split(':');
    for byte in &mut bytes {
        let part = parts.next().ok_or("invalid MAC address")?;
        if part.len() != 2 || !part.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("invalid MAC address".into());
        }
        *byte = u8::from_str_radix(part, 16).map_err(|_| "invalid MAC address")?;
    }
    if parts.next().is_some() {
        return Err("invalid MAC address".into());
    }
    Ok(bytes)
}

fn parse_scoped_ref(input: &str, prefix: &str) -> Result<(String, u64), String> {
    let (name, id) = if let Some(scoped) = input.strip_prefix(prefix) {
        scoped.rsplit_once(':')
    } else {
        input.rsplit_once('#').or_else(|| input.rsplit_once(':'))
    }
    .filter(|(name, _)| !name.is_empty())
    .ok_or("expected a collection and numeric reference id")?;
    Ok((
        name.to_owned(),
        id.parse().map_err(|_| "invalid reference id")?,
    ))
}

/// Strip the six SQL whitespace characters without accepting non-ASCII spaces.
pub fn trim_integer_whitespace(input: &str) -> &str {
    input.trim_matches(|ch| matches!(ch, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c'))
}

fn parse_signed_integer(input: &str) -> Result<i64, String> {
    trim_integer_whitespace(input)
        .parse::<i64>()
        .map_err(|err| err.to_string())
}

fn parse_color(input: &str) -> Result<Value, String> {
    let hex = input.trim_start_matches('#');
    if hex.len() != 6 {
        return Err("color must be 6 hex digits (e.g., #FF5733)".into());
    }
    let r = u8::from_str_radix(&hex[0..2], 16).map_err(|_| "invalid red component")?;
    let g = u8::from_str_radix(&hex[2..4], 16).map_err(|_| "invalid green component")?;
    let b = u8::from_str_radix(&hex[4..6], 16).map_err(|_| "invalid blue component")?;
    Ok(Value::Color([r, g, b]))
}

fn parse_email(input: &str) -> Result<Value, String> {
    let lower = input.trim().to_lowercase();
    if !lower.contains('@') || !lower.contains('.') {
        return Err("invalid email format".into());
    }
    let parts: Vec<&str> = lower.split('@').collect();
    if parts.len() != 2 || parts[0].is_empty() || parts[1].is_empty() {
        return Err("invalid email".into());
    }
    if !parts[1].contains('.') {
        return Err("email domain must have a dot".into());
    }
    Ok(Value::Email(lower))
}

fn parse_url(input: &str) -> Result<Value, String> {
    let trimmed = input.trim();
    if !trimmed.starts_with("http://")
        && !trimmed.starts_with("https://")
        && !trimmed.starts_with("ftp://")
    {
        return Err("URL must start with http://, https://, or ftp://".into());
    }
    Ok(Value::Url(trimmed.to_string()))
}

fn parse_phone(input: &str) -> Result<Value, String> {
    let digits: String = input.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.len() < 7 || digits.len() > 15 {
        return Err("phone must have 7-15 digits".into());
    }
    let num = digits.parse::<u64>().map_err(|e| e.to_string())?;
    Ok(Value::Phone(num))
}

fn parse_semver(input: &str) -> Result<Value, String> {
    let parts: Vec<&str> = input.split('.').collect();
    if parts.len() != 3 {
        return Err("semver must be X.Y.Z".into());
    }
    let major: u32 = parts[0].parse().map_err(|_| "invalid major")?;
    let minor: u32 = parts[1].parse().map_err(|_| "invalid minor")?;
    let patch: u32 = parts[2].parse().map_err(|_| "invalid patch")?;
    if major > 999 || minor > 999 || patch > 999 {
        return Err("version components must be 0-999".into());
    }
    Ok(Value::Semver(major * 1_000_000 + minor * 1_000 + patch))
}

fn parse_cidr(input: &str) -> Result<Value, String> {
    let parts: Vec<&str> = input.split('/').collect();
    if parts.len() != 2 {
        return Err("CIDR must be IP/prefix (e.g., 10.0.0.0/8)".into());
    }
    let ip_parts: Vec<u8> = parts[0]
        .split('.')
        .map(|s| s.parse::<u8>())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "invalid IP")?;
    if ip_parts.len() != 4 {
        return Err("IPv4 must have 4 octets".into());
    }
    let ip = ((ip_parts[0] as u32) << 24)
        | ((ip_parts[1] as u32) << 16)
        | ((ip_parts[2] as u32) << 8)
        | (ip_parts[3] as u32);
    let prefix: u8 = parts[1].parse().map_err(|_| "invalid prefix")?;
    if prefix > 32 {
        return Err("prefix must be 0-32".into());
    }
    Ok(Value::Cidr(ip, prefix))
}

fn parse_date(input: &str) -> Result<Value, String> {
    let parts: Vec<&str> = input.split('-').collect();
    if parts.len() != 3 {
        return Err("date must be YYYY-MM-DD".into());
    }
    let year: i32 = parts[0].parse().map_err(|_| "invalid year")?;
    let month: u32 = parts[1].parse().map_err(|_| "invalid month")?;
    let day: u32 = parts[2].parse().map_err(|_| "invalid day")?;
    if !(1..=12).contains(&month) {
        return Err("month must be 1-12".into());
    }
    if !(1..=31).contains(&day) {
        return Err("day must be 1-31".into());
    }
    let days = civil_days(year, month, day);
    Ok(Value::Date(days))
}

fn parse_time(input: &str) -> Result<Value, String> {
    let parts: Vec<&str> = input.split(':').collect();
    if parts.len() < 2 || parts.len() > 3 {
        return Err("time must be HH:MM or HH:MM:SS".into());
    }
    let h: u32 = parts[0].parse().map_err(|_| "invalid hour")?;
    let m: u32 = parts[1].parse().map_err(|_| "invalid minute")?;
    let s: u32 = if parts.len() == 3 {
        parts[2].parse().map_err(|_| "invalid second")?
    } else {
        0
    };
    if h > 23 || m > 59 || s > 59 {
        return Err("invalid time".into());
    }
    Ok(Value::Time((h * 3600 + m * 60 + s) * 1000))
}

fn parse_decimal(input: &str) -> Result<Value, String> {
    let scaled = parse_fixed_scale_decimal(input, 4)?;
    Ok(Value::Decimal(scaled))
}

fn parse_fixed_scale_decimal(input: &str, scale: u8) -> Result<i64, String> {
    let (negative, whole, frac) = parse_decimal_parts(input)?;
    if frac.len() > scale as usize {
        return Err(format!(
            "decimal supports at most {} fractional digits",
            scale
        ));
    }
    let mut digits = String::new();
    digits.push_str(whole);
    digits.push_str(frac);
    for _ in frac.len()..scale as usize {
        digits.push('0');
    }
    signed_i64_from_digits(negative, &digits)
}

fn parse_normalized_decimal(input: &str) -> Result<(i64, u8), String> {
    let (negative, whole, frac) = parse_decimal_parts(input)?;
    let normalized_frac = frac.trim_end_matches('0');
    let mut digits = String::new();
    digits.push_str(whole);
    digits.push_str(normalized_frac);
    let minor_units = signed_i64_from_digits(negative, &digits)?;
    Ok((minor_units, normalized_frac.len() as u8))
}

fn parse_decimal_parts(input: &str) -> Result<(bool, &str, &str), String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err("invalid decimal".into());
    }

    let (negative, body) = match trimmed.as_bytes()[0] {
        b'+' => (false, &trimmed[1..]),
        b'-' => (true, &trimmed[1..]),
        _ => (false, trimmed),
    };

    if body.is_empty() || body.matches('.').count() > 1 {
        return Err("invalid decimal".into());
    }

    let (whole_raw, frac) = body.split_once('.').unwrap_or((body, ""));
    let whole = if whole_raw.is_empty() { "0" } else { whole_raw };
    if !whole.bytes().all(|b| b.is_ascii_digit()) || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid decimal".into());
    }
    if whole == "0" && frac.is_empty() && whole_raw.is_empty() {
        return Err("invalid decimal".into());
    }
    Ok((negative, whole, frac))
}

fn signed_i64_from_digits(negative: bool, digits: &str) -> Result<i64, String> {
    let normalized = digits.trim_start_matches('0');
    if normalized.is_empty() {
        return Ok(0);
    }
    let magnitude = normalized
        .parse::<i128>()
        .map_err(|_| "decimal is out of range".to_string())?;
    let signed = if negative { -magnitude } else { magnitude };
    i64::try_from(signed).map_err(|_| "decimal is out of range".to_string())
}

fn parse_enum(input: &str, variants: &[String]) -> Result<Value, String> {
    let lower = input.to_lowercase();
    variants
        .iter()
        .position(|v| v.to_lowercase() == lower)
        .map(|i| Value::EnumValue(i as u8))
        .ok_or_else(|| {
            format!(
                "'{}' is not a valid variant. Expected one of: {}",
                input,
                variants.join(", ")
            )
        })
}

fn parse_boolean(input: &str) -> Result<Value, String> {
    match input.to_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(Value::Boolean(true)),
        "false" | "0" | "no" | "off" => Ok(Value::Boolean(false)),
        _ => Err(format!("invalid boolean: '{}'", input)),
    }
}

/// PostgreSQL-style text for the SQL timestamp types. Native Display keeps
/// its ISO representation for other transports and stored values.
pub fn sql_timestamp_text(value: &Value) -> Option<String> {
    sql_timestamp_text_with_offset(value, true)
}

pub fn sql_local_timestamp_text(value: &Value) -> Option<String> {
    sql_timestamp_text_with_offset(value, false)
}

fn sql_timestamp_text_with_offset(value: &Value, with_offset: bool) -> Option<String> {
    let (seconds, millis) = match value {
        Value::Timestamp(seconds) => (*seconds, 0),
        Value::TimestampMs(ms) => (ms.div_euclid(1000), ms.rem_euclid(1000)),
        _ => return None,
    };
    let (year, month, day) = crate::types::unix_seconds_to_civil_date(seconds);
    let (year, era) = if year <= 0 {
        (1 - year, " BC")
    } else {
        (year, "")
    };
    let daytime = seconds.rem_euclid(86_400);
    let (h, m, s) = (daytime / 3600, daytime / 60 % 60, daytime % 60);
    let mut text = format!("{year:04}-{month:02}-{day:02} {h:02}:{m:02}:{s:02}");
    if millis != 0 {
        let fractional = format!(".{millis:03}");
        text.push_str(fractional.trim_end_matches('0'));
    }
    if with_offset {
        text.push_str("+00");
    }
    text.push_str(era);
    Some(text)
}

pub fn cast_text_to_sql_json(input: &str) -> Result<Value, String> {
    let json = crate::json::from_str::<crate::json::Value>(input)?;
    Ok(Value::Json(json.to_string_compact().into_bytes()))
}

/// A list that is written in a statement, such as `[1, {"a": 2}]`, as JSON.
/// `None`: JSON has no such value.
pub fn list_to_sql_json(items: &[Value]) -> Option<Value> {
    fn json(value: &Value) -> Option<crate::json::Value> {
        use crate::json::Value as Json;
        Some(match value {
            Value::Null => Json::Null,
            Value::Boolean(value) => Json::Bool(*value),
            Value::Integer(value) | Value::BigInt(value) => Json::Integer(*value),
            Value::UnsignedInteger(value) => match i64::try_from(*value) {
                Ok(value) => Json::Integer(value),
                Err(_) => Json::Decimal(value.to_string()),
            },
            Value::Float(value) if value.is_finite() => Json::Number(*value),
            Value::DecimalText(value) => Json::Decimal(value.clone()),
            Value::Text(value) => Json::String(value.to_string()),
            Value::Json(bytes) => crate::json::from_slice(bytes).ok()?,
            Value::Array(items) => Json::Array(items.iter().map(json).collect::<Option<_>>()?),
            _ => return None,
        })
    }
    let items = items.iter().map(json).collect::<Option<_>>()?;
    let text = crate::json::Value::Array(items).to_string_compact_limited(usize::MAX)?;
    Some(Value::Json(text.into_bytes()))
}

pub fn parse_sql_local_timestamp(input: &str) -> Option<i64> {
    let pieces = jiff::fmt::temporal::Pieces::parse(input.trim()).ok()?;
    let datetime = pieces
        .date()
        .to_datetime(pieces.time().unwrap_or(jiff::civil::Time::MIN));
    // SQL TIMESTAMP WITHOUT TIME ZONE deliberately discards an offset.
    jiff::tz::Offset::UTC
        .to_timestamp(datetime)
        .ok()
        .map(|timestamp| timestamp.as_millisecond())
}

pub fn sql_timestamp_at_time_zone(millis: i64, name: &str, local_input: bool) -> Option<i64> {
    let zone = jiff::tz::TimeZone::get(name).ok()?;
    let timestamp = jiff::Timestamp::from_millisecond(millis).ok()?;
    let utc = jiff::tz::Offset::UTC;
    let converted = if local_input {
        // PostgreSQL shifts a time in a gap forward and chooses the
        // later instant when there are two candidates during a fold.
        zone.to_ambiguous_timestamp(utc.to_datetime(timestamp))
            .later()
            .ok()?
    } else {
        utc.to_timestamp(zone.to_datetime(timestamp)).ok()?
    };
    Some(converted.as_millisecond())
}

pub fn truncate_sql_timestamp(field: &str, millis: i64) -> Option<i64> {
    let interval = match field.to_ascii_lowercase().as_str() {
        "microseconds" | "milliseconds" => return Some(millis),
        "second" => 1_000,
        "minute" => 60_000,
        "hour" => 3_600_000,
        "day" => 86_400_000,
        // ISO weeks start on Monday. The Unix epoch was a Thursday.
        "week" => {
            let days = millis.div_euclid(86_400_000);
            return (days - (days + 3).rem_euclid(7)).checked_mul(86_400_000);
        }
        field => {
            let (year, month, _) =
                crate::types::unix_seconds_to_civil_date(millis.div_euclid(1000));
            let (year, month) = match field {
                "month" => (year, month),
                "quarter" => (year, (month - 1) / 3 * 3 + 1),
                "year" => (year, 1),
                "decade" => (year.div_euclid(10) * 10, 1),
                "century" => ((year - 1).div_euclid(100) * 100 + 1, 1),
                "millennium" => ((year - 1).div_euclid(1000) * 1000 + 1, 1),
                _ => return None,
            };
            let day =
                jiff::civil::Date::new(i16::try_from(year).ok()?, i8::try_from(month).ok()?, 1)
                    .ok()?;
            return jiff::tz::Offset::UTC
                .to_timestamp(day.to_datetime(jiff::civil::Time::MIN))
                .ok()
                .map(|timestamp| timestamp.as_millisecond());
        }
    };
    millis.div_euclid(interval).checked_mul(interval)
}

fn parse_timestamp_ms(input: &str) -> Result<Value, String> {
    // Try epoch ms first, then ISO datetime
    if let Ok(ms) = input.parse::<i64>() {
        return Ok(Value::TimestampMs(ms));
    }
    parse_iso_datetime_ms(input).map(Value::TimestampMs)
}

fn parse_iso_datetime_ms(input: &str) -> Result<i64, String> {
    let parts = jiff::fmt::temporal::Pieces::parse(input.trim()).map_err(|e| e.to_string())?;
    if parts.time_zone_annotation().is_some() {
        return Err("timestamp requires a numeric offset or UTC".into());
    }
    let datetime = parts
        .date()
        .to_datetime(parts.time().ok_or("timestamp has no time")?);
    parts
        .to_numeric_offset()
        .unwrap_or(jiff::tz::Offset::UTC)
        .to_timestamp(datetime)
        .map(|timestamp| timestamp.as_millisecond())
        .map_err(|e| e.to_string())
}

fn parse_ipv4(input: &str) -> Result<Value, String> {
    let ip = parse_ipv4_to_u32(input)?;
    Ok(Value::Ipv4(ip))
}

fn parse_ipv6(input: &str) -> Result<Value, String> {
    let addr: std::net::Ipv6Addr = input
        .trim()
        .parse()
        .map_err(|_| "invalid IPv6 address".to_string())?;
    Ok(Value::Ipv6(addr.octets()))
}

fn parse_subnet(input: &str) -> Result<Value, String> {
    let parts: Vec<&str> = input.split('/').collect();
    if parts.len() != 2 {
        return Err("subnet must be IP/MASK or IP/PREFIX".into());
    }
    let ip = parse_ipv4_to_u32(parts[0])?;
    let mask = if parts[1].contains('.') {
        parse_ipv4_to_u32(parts[1])?
    } else {
        let prefix: u8 = parts[1].parse().map_err(|_| "invalid prefix")?;
        if prefix > 32 {
            return Err("prefix must be 0-32".into());
        }
        if prefix == 0 {
            0u32
        } else {
            !0u32 << (32 - prefix)
        }
    };
    Ok(Value::Subnet(ip, mask))
}

fn parse_port(input: &str) -> Result<Value, String> {
    let port: u16 = input
        .trim()
        .parse()
        .map_err(|_| "port must be 0-65535".to_string())?;
    Ok(Value::Port(port))
}

fn parse_latitude(input: &str) -> Result<Value, String> {
    let lat: f64 = input
        .trim()
        .parse()
        .map_err(|_| "invalid latitude".to_string())?;
    if !(-90.0..=90.0).contains(&lat) {
        return Err("latitude must be -90 to 90".into());
    }
    Ok(Value::Latitude((lat * 1_000_000.0) as i32))
}

fn parse_longitude(input: &str) -> Result<Value, String> {
    let lon: f64 = input
        .trim()
        .parse()
        .map_err(|_| "invalid longitude".to_string())?;
    if !(-180.0..=180.0).contains(&lon) {
        return Err("longitude must be -180 to 180".into());
    }
    Ok(Value::Longitude((lon * 1_000_000.0) as i32))
}

fn parse_geopoint(input: &str) -> Result<Value, String> {
    let parts: Vec<&str> = input.split(',').collect();
    if parts.len() != 2 {
        return Err("geopoint must be 'lat,lon'".into());
    }
    let lat: f64 = parts[0]
        .trim()
        .parse()
        .map_err(|_| "invalid latitude".to_string())?;
    let lon: f64 = parts[1]
        .trim()
        .parse()
        .map_err(|_| "invalid longitude".to_string())?;
    if !(-90.0..=90.0).contains(&lat) {
        return Err("latitude must be -90 to 90".into());
    }
    if !(-180.0..=180.0).contains(&lon) {
        return Err("longitude must be -180 to 180".into());
    }
    Ok(Value::GeoPoint(
        (lat * 1_000_000.0) as i32,
        (lon * 1_000_000.0) as i32,
    ))
}

fn parse_country2(input: &str) -> Result<Value, String> {
    let upper = input.trim().to_uppercase();
    if upper.len() != 2 || !upper.chars().all(|c| c.is_ascii_uppercase()) {
        return Err("country code must be 2 uppercase letters (ISO 3166-1 alpha-2)".into());
    }
    let bytes = upper.as_bytes();
    Ok(Value::Country2([bytes[0], bytes[1]]))
}

fn parse_country3(input: &str) -> Result<Value, String> {
    let upper = input.trim().to_uppercase();
    if upper.len() != 3 || !upper.chars().all(|c| c.is_ascii_uppercase()) {
        return Err("country code must be 3 uppercase letters (ISO 3166-1 alpha-3)".into());
    }
    let bytes = upper.as_bytes();
    Ok(Value::Country3([bytes[0], bytes[1], bytes[2]]))
}

fn parse_lang2(input: &str) -> Result<Value, String> {
    let lower = input.trim().to_lowercase();
    if lower.len() != 2 || !lower.chars().all(|c| c.is_ascii_lowercase()) {
        return Err("language code must be 2 lowercase letters (ISO 639-1)".into());
    }
    let bytes = lower.as_bytes();
    Ok(Value::Lang2([bytes[0], bytes[1]]))
}

fn parse_lang5(input: &str) -> Result<Value, String> {
    let trimmed = input.trim();
    if trimmed.len() != 5 {
        return Err("language tag must be 5 chars (e.g., pt-BR)".into());
    }
    let bytes = trimmed.as_bytes();
    if bytes[2] != b'-' {
        return Err("language tag format: xx-XX".into());
    }
    if !bytes[0].is_ascii_lowercase() || !bytes[1].is_ascii_lowercase() {
        return Err("language subtag must be lowercase".into());
    }
    if !bytes[3].is_ascii_uppercase() || !bytes[4].is_ascii_uppercase() {
        return Err("region subtag must be uppercase".into());
    }
    Ok(Value::Lang5([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4],
    ]))
}

fn parse_currency(input: &str) -> Result<Value, String> {
    let upper = input.trim().to_uppercase();
    if upper.len() != 3 || !upper.chars().all(|c| c.is_ascii_uppercase()) {
        return Err("currency must be 3 uppercase letters (ISO 4217)".into());
    }
    let bytes = upper.as_bytes();
    Ok(Value::Currency([bytes[0], bytes[1], bytes[2]]))
}

fn parse_asset_code(input: &str) -> Result<Value, String> {
    Ok(Value::AssetCode(normalize_asset_code(input)?))
}

fn parse_money(input: &str) -> Result<Value, String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err("money must be '<ASSET> <AMOUNT>' or '<AMOUNT> <ASSET>'".into());
    }

    let (left, right) = if let Some((a, b)) = trimmed.split_once(':') {
        (a.trim(), b.trim())
    } else {
        let parts: Vec<&str> = trimmed.split_ascii_whitespace().collect();
        if parts.len() != 2 {
            return Err("money must be '<ASSET> <AMOUNT>' or '<AMOUNT> <ASSET>'".into());
        }
        (parts[0], parts[1])
    };

    if let (Ok(asset_code), Ok((minor_units, scale))) =
        (normalize_asset_code(left), parse_normalized_decimal(right))
    {
        return Ok(Value::money(asset_code, minor_units, scale));
    }

    if let (Ok((minor_units, scale)), Ok(asset_code)) =
        (parse_normalized_decimal(left), normalize_asset_code(right))
    {
        return Ok(Value::money(asset_code, minor_units, scale));
    }

    Err("money must combine a valid asset code and decimal amount".into())
}

fn normalize_asset_code(input: &str) -> Result<String, String> {
    let normalized = input.trim().to_ascii_uppercase();
    let valid_len = (2..=16).contains(&normalized.len());
    let valid_chars = normalized
        .bytes()
        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.'));
    if !valid_len || !valid_chars {
        return Err("asset code must be 2-16 ASCII chars using A-Z, 0-9, '-', '_' or '.'".into());
    }
    Ok(normalized)
}

fn parse_color_alpha(input: &str) -> Result<Value, String> {
    let hex = input.trim().trim_start_matches('#');
    if hex.len() != 8 {
        return Err("color+alpha must be 8 hex digits (#RRGGBBAA)".into());
    }
    let r = u8::from_str_radix(&hex[0..2], 16).map_err(|_| "invalid red")?;
    let g = u8::from_str_radix(&hex[2..4], 16).map_err(|_| "invalid green")?;
    let b = u8::from_str_radix(&hex[4..6], 16).map_err(|_| "invalid blue")?;
    let a = u8::from_str_radix(&hex[6..8], 16).map_err(|_| "invalid alpha")?;
    Ok(Value::ColorAlpha([r, g, b, a]))
}

/// Parse a list of numbers such as `[0.1, 0.2]`.
fn parse_vector(input: &str) -> Result<Value, String> {
    let list = input
        .trim()
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .ok_or("expected a list of numbers such as [0.1, 0.2]")?;
    if list.trim().is_empty() {
        return Ok(Value::Vector(Vec::new()));
    }
    list.split(',')
        .enumerate()
        .map(|(index, number)| {
            number
                .trim()
                .parse::<f32>()
                .ok()
                .filter(|number| number.is_finite())
                .ok_or_else(|| format!("value {} isn't a number that a vector can hold", index + 1))
        })
        .collect::<Result<_, _>>()
        .map(Value::Vector)
}

fn parse_key_ref(input: &str) -> Result<Value, String> {
    let parts: Vec<&str> = input.splitn(2, ':').collect();
    if parts.len() != 2 {
        return Err("key ref must be 'collection:key'".into());
    }
    Ok(Value::key_ref(parts[0], parts[1]))
}

fn parse_doc_ref(input: &str) -> Result<Value, String> {
    let parts: Vec<&str> = input.splitn(2, '#').collect();
    if parts.len() != 2 {
        return Err("doc ref must be 'collection#id'".into());
    }
    let id: u64 = parts[1].parse().map_err(|_| "invalid doc id")?;
    Ok(Value::DocRef(parts[0].into(), id))
}

fn parse_ipv4_to_u32(input: &str) -> Result<u32, String> {
    let parts: Vec<u8> = input
        .trim()
        .split('.')
        .map(|s| s.parse::<u8>())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "invalid IPv4".to_string())?;
    if parts.len() != 4 {
        return Err("IPv4 must have 4 octets".into());
    }
    Ok(((parts[0] as u32) << 24)
        | ((parts[1] as u32) << 16)
        | ((parts[2] as u32) << 8)
        | (parts[3] as u32))
}

/// Days since Unix epoch from civil date (Howard Hinnant's algorithm)
fn civil_days(year: i32, month: u32, day: u32) -> i32 {
    let y = if month <= 2 { year - 1 } else { year } as i64;
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u32;
    let m = month;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    (era * 146097 + doe as i64 - 719468) as i32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_literals_keep_their_native_type() {
        for (target, input, expected) in [
            (
                DataType::Uuid,
                "00112233-4455-6677-8899-aabbccddeeff",
                Value::Uuid(0x00112233445566778899aabbccddeeff_u128.to_be_bytes()),
            ),
            (
                DataType::MacAddr,
                "01:23:45:67:89:ab",
                Value::MacAddr([1, 35, 69, 103, 137, 171]),
            ),
            (
                DataType::IpAddr,
                "::1",
                Value::IpAddr(std::net::Ipv6Addr::LOCALHOST.into()),
            ),
            (DataType::NodeRef, "user-7", Value::NodeRef("user-7".into())),
            (DataType::EdgeRef, "edge-7", Value::EdgeRef("edge-7".into())),
            (
                DataType::RowRef,
                "row:users:42",
                Value::RowRef("users".into(), 42),
            ),
            (
                DataType::VectorRef,
                "vector:embeddings:7",
                Value::VectorRef("embeddings".into(), 7),
            ),
            (
                DataType::DecimalText,
                "9007199254740993.0100",
                Value::DecimalText("9007199254740993.0100".into()),
            ),
        ] {
            assert_eq!(coerce(input, target, None), Ok(expected), "{target}");
        }
    }

    #[test]
    fn a_list_of_numbers_becomes_a_vector() {
        for (input, expected) in [
            ("[1,2,3]", vec![1.0, 2.0, 3.0]),
            (" [ -0.5, 1e-3 ] ", vec![-0.5, 0.001]),
            ("[]", vec![]),
        ] {
            assert_eq!(
                coerce(input, DataType::Vector, None),
                Ok(Value::Vector(expected)),
                "{input}"
            );
        }
        let list = Value::Array(vec![
            Value::Integer(-1),
            Value::UnsignedInteger(2),
            Value::Float(0.1),
            Value::DecimalText("0.12345678901234567890".into()),
        ]);
        assert_eq!(
            coerce_via_catalog(&list, DataType::Array, DataType::Vector, None),
            Ok(Value::Vector(vec![-1.0, 2.0, 0.1, 0.123_456_79]))
        );
        for input in [
            "", "1,2", "[1,2", "[1,,2]", "[1,]", "[NULL]", "['1']", "[[1]]", "[NaN]", "[inf]",
            "[1e39]",
        ] {
            assert!(coerce(input, DataType::Vector, None).is_err(), "{input}");
        }
    }

    #[test]
    fn a_written_list_becomes_exact_json() {
        let list = [
            Value::Integer(9_007_199_254_740_993),
            Value::UnsignedInteger(u64::MAX),
            Value::Float(0.1),
            Value::DecimalText("0.12345678901234567890".into()),
            Value::text("a \"b\""),
            Value::Boolean(true),
            Value::Null,
            Value::Json(br#"{"a":[1]}"#.to_vec()),
            Value::Array(vec![Value::Integer(1), Value::Array(vec![])]),
        ];
        let text = r#"[9007199254740993,18446744073709551615,0.1,0.12345678901234567890,"a \"b\"",true,null,{"a":[1]},[1,[]]]"#;
        assert_eq!(
            list_to_sql_json(&list),
            Some(Value::Json(text.as_bytes().to_vec()))
        );
        assert_eq!(cast_text_to_sql_json(text).ok(), list_to_sql_json(&list));
        for other in [
            Value::Secret(b"x".to_vec()),
            Value::Password("x".into()),
            Value::Float(f64::NAN),
            Value::Vector(vec![1.0]),
        ] {
            assert_eq!(list_to_sql_json(&[Value::Array(vec![other])]), None);
        }
    }

    #[test]
    fn malformed_declared_literals_are_rejected() {
        for (target, input) in [
            (DataType::Uuid, "invalid"),
            (DataType::MacAddr, "aa:bb:cc:dd:ee"),
            (DataType::IpAddr, "300.1.2.3"),
            (DataType::RowRef, "row:users:unknown"),
            (DataType::VectorRef, "vector::7"),
            (DataType::DecimalText, "01"),
            (DataType::DecimalText, "1.23x"),
        ] {
            assert!(coerce(input, target, None).is_err(), "{target}");
        }
    }

    #[test]
    fn signed_integer_coercion_trims_only_surrounding_sql_whitespace() {
        assert_eq!(
            coerce(" \t\n\r\x0b\x0c-42 \r", DataType::Integer, None),
            Ok(Value::Integer(-42))
        );
        assert_eq!(
            coerce(" +9223372036854775807 ", DataType::BigInt, None),
            Ok(Value::BigInt(i64::MAX))
        );
        for target in [DataType::Integer, DataType::BigInt] {
            for input in ["\t ", " 4 2 ", "- 42", "\u{a0}42", " +9223372036854775808 "] {
                assert!(coerce(input, target, None).is_err(), "{input:?}");
            }
        }
    }

    // --- Color ---

    #[test]
    fn test_coerce_color_valid_hash() {
        let val = coerce("#FF5733", DataType::Color, None).unwrap();
        assert_eq!(val, Value::Color([0xFF, 0x57, 0x33]));
    }

    #[test]
    fn test_coerce_color_valid_no_hash() {
        let val = coerce("00AABB", DataType::Color, None).unwrap();
        assert_eq!(val, Value::Color([0x00, 0xAA, 0xBB]));
    }

    #[test]
    fn test_coerce_color_lowercase() {
        let val = coerce("#ff5733", DataType::Color, None).unwrap();
        assert_eq!(val, Value::Color([0xFF, 0x57, 0x33]));
    }

    #[test]
    fn test_coerce_color_invalid_length() {
        assert!(coerce("#FFF", DataType::Color, None).is_err());
    }

    #[test]
    fn test_coerce_color_invalid_hex() {
        assert!(coerce("#GGHHII", DataType::Color, None).is_err());
    }

    // --- Email ---

    #[test]
    fn test_coerce_email_valid() {
        let val = coerce("User@Example.COM", DataType::Email, None).unwrap();
        assert_eq!(val, Value::Email("user@example.com".to_string()));
    }

    #[test]
    fn test_coerce_email_valid_with_plus() {
        let val = coerce("user+tag@example.com", DataType::Email, None).unwrap();
        assert_eq!(val, Value::Email("user+tag@example.com".to_string()));
    }

    #[test]
    fn test_coerce_email_missing_at() {
        assert!(coerce("notanemail.com", DataType::Email, None).is_err());
    }

    #[test]
    fn test_coerce_email_missing_dot_in_domain() {
        assert!(coerce("user@localhost", DataType::Email, None).is_err());
    }

    #[test]
    fn test_coerce_email_empty_local() {
        assert!(coerce("@example.com", DataType::Email, None).is_err());
    }

    #[test]
    fn test_coerce_email_double_at() {
        assert!(coerce("user@@example.com", DataType::Email, None).is_err());
    }

    // --- URL ---

    #[test]
    fn test_coerce_url_valid_https() {
        let val = coerce("https://example.com/path", DataType::Url, None).unwrap();
        assert_eq!(val, Value::Url("https://example.com/path".to_string()));
    }

    #[test]
    fn test_coerce_url_valid_http() {
        let val = coerce("http://example.com", DataType::Url, None).unwrap();
        assert_eq!(val, Value::Url("http://example.com".to_string()));
    }

    #[test]
    fn test_coerce_url_valid_ftp() {
        let val = coerce("ftp://files.example.com/data", DataType::Url, None).unwrap();
        assert_eq!(val, Value::Url("ftp://files.example.com/data".to_string()));
    }

    #[test]
    fn test_coerce_url_invalid_no_scheme() {
        assert!(coerce("example.com", DataType::Url, None).is_err());
    }

    #[test]
    fn test_coerce_url_invalid_scheme() {
        assert!(coerce("ssh://example.com", DataType::Url, None).is_err());
    }

    // --- Phone ---

    #[test]
    fn test_coerce_phone_valid_with_plus() {
        let val = coerce("+55 11 99988-7766", DataType::Phone, None).unwrap();
        assert_eq!(val, Value::Phone(5511999887766));
    }

    #[test]
    fn test_coerce_phone_valid_digits_only() {
        let val = coerce("1234567890", DataType::Phone, None).unwrap();
        assert_eq!(val, Value::Phone(1234567890));
    }

    #[test]
    fn test_coerce_phone_valid_parens() {
        let val = coerce("(11) 99999-0000", DataType::Phone, None).unwrap();
        assert_eq!(val, Value::Phone(11999990000));
    }

    #[test]
    fn test_coerce_phone_too_short() {
        assert!(coerce("123", DataType::Phone, None).is_err());
    }

    #[test]
    fn test_coerce_phone_too_long() {
        assert!(coerce("1234567890123456", DataType::Phone, None).is_err());
    }

    // --- Semver ---

    #[test]
    fn test_coerce_semver_valid() {
        let val = coerce("1.23.456", DataType::Semver, None).unwrap();
        assert_eq!(val, Value::Semver(1_023_456));
    }

    #[test]
    fn test_coerce_semver_zero() {
        let val = coerce("0.0.0", DataType::Semver, None).unwrap();
        assert_eq!(val, Value::Semver(0));
    }

    #[test]
    fn test_coerce_semver_max() {
        let val = coerce("999.999.999", DataType::Semver, None).unwrap();
        assert_eq!(val, Value::Semver(999_999_999));
    }

    #[test]
    fn test_coerce_semver_invalid_format() {
        assert!(coerce("1.2", DataType::Semver, None).is_err());
    }

    #[test]
    fn test_coerce_semver_overflow() {
        assert!(coerce("1000.0.0", DataType::Semver, None).is_err());
    }

    #[test]
    fn test_coerce_semver_non_numeric() {
        assert!(coerce("1.2.beta", DataType::Semver, None).is_err());
    }

    // --- CIDR ---

    #[test]
    fn test_coerce_cidr_valid() {
        let val = coerce("10.0.0.0/8", DataType::Cidr, None).unwrap();
        let expected_ip = 10u32 << 24;
        assert_eq!(val, Value::Cidr(expected_ip, 8));
    }

    #[test]
    fn test_coerce_cidr_host_route() {
        let val = coerce("192.168.1.1/32", DataType::Cidr, None).unwrap();
        let expected_ip = (192u32 << 24) | (168u32 << 16) | (1u32 << 8) | 1;
        assert_eq!(val, Value::Cidr(expected_ip, 32));
    }

    #[test]
    fn test_coerce_cidr_default_route() {
        let val = coerce("0.0.0.0/0", DataType::Cidr, None).unwrap();
        assert_eq!(val, Value::Cidr(0, 0));
    }

    #[test]
    fn test_coerce_cidr_invalid_prefix() {
        assert!(coerce("10.0.0.0/33", DataType::Cidr, None).is_err());
    }

    #[test]
    fn test_coerce_cidr_no_prefix() {
        assert!(coerce("10.0.0.0", DataType::Cidr, None).is_err());
    }

    #[test]
    fn test_coerce_cidr_bad_ip() {
        assert!(coerce("999.0.0.0/8", DataType::Cidr, None).is_err());
    }

    // --- Date ---

    #[test]
    fn test_coerce_date_epoch() {
        let val = coerce("1970-01-01", DataType::Date, None).unwrap();
        assert_eq!(val, Value::Date(0));
    }

    #[test]
    fn test_coerce_date_valid() {
        let val = coerce("2024-06-15", DataType::Date, None).unwrap();
        // 2024-06-15 is 19889 days since epoch
        if let Value::Date(days) = val {
            assert!(days > 19000 && days < 20000, "days={}", days);
        } else {
            panic!("expected Date");
        }
    }

    #[test]
    fn test_coerce_date_invalid_month() {
        assert!(coerce("2024-13-01", DataType::Date, None).is_err());
    }

    #[test]
    fn test_coerce_date_invalid_day() {
        assert!(coerce("2024-01-00", DataType::Date, None).is_err());
    }

    #[test]
    fn test_coerce_date_invalid_format() {
        assert!(coerce("01/15/2024", DataType::Date, None).is_err());
    }

    // --- Time ---

    #[test]
    fn test_coerce_time_hms() {
        let val = coerce("14:30:00", DataType::Time, None).unwrap();
        assert_eq!(val, Value::Time(52_200_000));
    }

    #[test]
    fn test_coerce_time_hm() {
        let val = coerce("08:15", DataType::Time, None).unwrap();
        assert_eq!(val, Value::Time((8 * 3600 + 15 * 60) * 1000));
    }

    #[test]
    fn test_coerce_time_midnight() {
        let val = coerce("00:00:00", DataType::Time, None).unwrap();
        assert_eq!(val, Value::Time(0));
    }

    #[test]
    fn test_coerce_time_end_of_day() {
        let val = coerce("23:59:59", DataType::Time, None).unwrap();
        assert_eq!(val, Value::Time((23 * 3600 + 59 * 60 + 59) * 1000));
    }

    #[test]
    fn test_coerce_time_invalid_hour() {
        assert!(coerce("25:00:00", DataType::Time, None).is_err());
    }

    #[test]
    fn test_coerce_time_invalid_minute() {
        assert!(coerce("12:60:00", DataType::Time, None).is_err());
    }

    #[test]
    fn test_coerce_time_invalid_format() {
        assert!(coerce("noon", DataType::Time, None).is_err());
    }

    // --- Decimal ---

    #[test]
    fn test_coerce_decimal_valid() {
        let val = coerce("123.4567", DataType::Decimal, None).unwrap();
        assert_eq!(val, Value::Decimal(1_234_567));
    }

    #[test]
    fn test_coerce_decimal_integer_input() {
        let val = coerce("42", DataType::Decimal, None).unwrap();
        assert_eq!(val, Value::Decimal(420_000));
    }

    #[test]
    fn test_coerce_decimal_negative() {
        let val = coerce("-9.99", DataType::Decimal, None).unwrap();
        assert_eq!(val, Value::Decimal(-99_900));
    }

    #[test]
    fn test_coerce_decimal_zero() {
        let val = coerce("0.0", DataType::Decimal, None).unwrap();
        assert_eq!(val, Value::Decimal(0));
    }

    #[test]
    fn test_coerce_decimal_invalid() {
        assert!(coerce("not_a_number", DataType::Decimal, None).is_err());
    }

    // --- Enum ---

    #[test]
    fn test_coerce_enum_valid() {
        let variants = vec![
            "Active".to_string(),
            "Inactive".to_string(),
            "Pending".to_string(),
        ];
        let val = coerce("active", DataType::Enum, Some(&variants)).unwrap();
        assert_eq!(val, Value::EnumValue(0));
    }

    #[test]
    fn test_coerce_enum_case_insensitive() {
        let variants = vec!["Red".to_string(), "Green".to_string(), "Blue".to_string()];
        let val = coerce("GREEN", DataType::Enum, Some(&variants)).unwrap();
        assert_eq!(val, Value::EnumValue(1));
    }

    #[test]
    fn test_coerce_enum_last_variant() {
        let variants = vec!["A".to_string(), "B".to_string(), "C".to_string()];
        let val = coerce("C", DataType::Enum, Some(&variants)).unwrap();
        assert_eq!(val, Value::EnumValue(2));
    }

    #[test]
    fn test_coerce_enum_invalid_variant() {
        let variants = vec!["Active".to_string(), "Inactive".to_string()];
        let err = coerce("Unknown", DataType::Enum, Some(&variants)).unwrap_err();
        assert!(err.contains("not a valid variant"));
        assert!(err.contains("Active"));
    }

    #[test]
    fn test_coerce_enum_empty_variants() {
        assert!(coerce("anything", DataType::Enum, Some(&[])).is_err());
    }

    // --- Boolean ---

    #[test]
    fn test_coerce_boolean_true_variants() {
        for input in &["true", "1", "yes", "on", "TRUE", "Yes", "ON"] {
            let val = coerce(input, DataType::Boolean, None).unwrap();
            assert_eq!(val, Value::Boolean(true), "failed for input: {}", input);
        }
    }

    #[test]
    fn test_coerce_boolean_false_variants() {
        for input in &["false", "0", "no", "off", "FALSE", "No", "OFF"] {
            let val = coerce(input, DataType::Boolean, None).unwrap();
            assert_eq!(val, Value::Boolean(false), "failed for input: {}", input);
        }
    }

    #[test]
    fn test_coerce_boolean_invalid() {
        assert!(coerce("maybe", DataType::Boolean, None).is_err());
    }

    // --- Numeric passthrough ---

    #[test]
    fn test_coerce_integer() {
        let val = coerce("-42", DataType::Integer, None).unwrap();
        assert_eq!(val, Value::Integer(-42));
    }

    #[test]
    fn test_coerce_unsigned_integer() {
        let val = coerce("18446744073709551615", DataType::UnsignedInteger, None).unwrap();
        assert_eq!(val, Value::UnsignedInteger(u64::MAX));
    }

    #[test]
    fn test_coerce_float() {
        let val = coerce("2.5", DataType::Float, None).unwrap();
        assert_eq!(val, Value::Float(2.5));
    }

    #[test]
    fn test_coerce_text() {
        let val = coerce("anything goes", DataType::Text, None).unwrap();
        assert_eq!(val, Value::text("anything goes".to_string()));
    }

    // --- Roundtrip: coerce then serialize then deserialize ---

    #[test]
    fn test_coerce_roundtrip_color() {
        let val = coerce("#AABBCC", DataType::Color, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "#AABBCC");
    }

    #[test]
    fn test_coerce_roundtrip_email() {
        let val = coerce("Admin@Example.COM", DataType::Email, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "admin@example.com");
    }

    #[test]
    fn test_coerce_roundtrip_semver() {
        let val = coerce("2.10.3", DataType::Semver, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "2.10.3");
    }

    #[test]
    fn test_coerce_roundtrip_cidr() {
        let val = coerce("192.168.1.0/24", DataType::Cidr, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "192.168.1.0/24");
    }

    #[test]
    fn test_coerce_roundtrip_date() {
        let val = coerce("1970-01-01", DataType::Date, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "1970-01-01");
    }

    #[test]
    fn test_coerce_roundtrip_time() {
        let val = coerce("14:30:00", DataType::Time, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "14:30:00");
    }

    #[test]
    fn test_coerce_roundtrip_decimal() {
        let val = coerce("99.99", DataType::Decimal, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered, Value::Decimal(999_900));
        assert_eq!(recovered.display_string(), "99.9900");
    }

    #[test]
    fn test_coerce_decimal_rejects_too_many_fraction_digits() {
        assert!(coerce("1.23456", DataType::Decimal, None).is_err());
    }

    #[test]
    fn test_civil_days_known_dates() {
        // 1970-01-01 should be day 0
        assert_eq!(civil_days(1970, 1, 1), 0);
        // 2000-01-01 should be day 10957
        assert_eq!(civil_days(2000, 1, 1), 10957);
        // 1969-12-31 should be day -1
        assert_eq!(civil_days(1969, 12, 31), -1);
    }

    // --- TimestampMs ---

    #[test]
    fn test_coerce_timestamp_ms_epoch() {
        let val = coerce("1710510600123", DataType::TimestampMs, None).unwrap();
        assert_eq!(val, Value::TimestampMs(1710510600123));
    }

    #[test]
    fn test_coerce_timestamp_ms_iso() {
        let val = coerce("2024-03-15T14:30:00.123Z", DataType::TimestampMs, None).unwrap();
        if let Value::TimestampMs(ms) = val {
            assert!(ms > 0, "expected positive timestamp, got {}", ms);
        } else {
            panic!("expected TimestampMs");
        }
    }

    #[test]
    fn test_coerce_timestamp_ms_invalid() {
        assert!(coerce("not-a-timestamp", DataType::TimestampMs, None).is_err());
    }

    // --- IPv4 ---

    #[test]
    fn test_coerce_ipv4_valid() {
        let val = coerce("192.168.1.1", DataType::Ipv4, None).unwrap();
        let expected = (192u32 << 24) | (168 << 16) | (1 << 8) | 1;
        assert_eq!(val, Value::Ipv4(expected));
    }

    #[test]
    fn test_coerce_ipv4_invalid() {
        assert!(coerce("999.0.0.1", DataType::Ipv4, None).is_err());
    }

    #[test]
    fn test_coerce_ipv4_too_few_octets() {
        assert!(coerce("192.168.1", DataType::Ipv4, None).is_err());
    }

    // --- IPv6 ---

    #[test]
    fn test_coerce_ipv6_valid() {
        let val = coerce("::1", DataType::Ipv6, None).unwrap();
        let mut expected = [0u8; 16];
        expected[15] = 1;
        assert_eq!(val, Value::Ipv6(expected));
    }

    #[test]
    fn test_coerce_ipv6_full() {
        let val = coerce(
            "2001:0db8:85a3:0000:0000:8a2e:0370:7334",
            DataType::Ipv6,
            None,
        )
        .unwrap();
        if let Value::Ipv6(bytes) = val {
            assert_eq!(bytes[0], 0x20);
            assert_eq!(bytes[1], 0x01);
        } else {
            panic!("expected Ipv6");
        }
    }

    #[test]
    fn test_coerce_ipv6_invalid() {
        assert!(coerce("not-an-ipv6", DataType::Ipv6, None).is_err());
    }

    // --- Subnet ---

    #[test]
    fn test_coerce_subnet_cidr() {
        let val = coerce("10.0.0.0/16", DataType::Subnet, None).unwrap();
        let expected_ip = 10u32 << 24;
        let expected_mask = !0u32 << 16;
        assert_eq!(val, Value::Subnet(expected_ip, expected_mask));
    }

    #[test]
    fn test_coerce_subnet_dotted_mask() {
        let val = coerce("10.0.0.0/255.255.0.0", DataType::Subnet, None).unwrap();
        let expected_ip = 10u32 << 24;
        let expected_mask = (255u32 << 24) | (255 << 16);
        assert_eq!(val, Value::Subnet(expected_ip, expected_mask));
    }

    #[test]
    fn test_coerce_subnet_invalid() {
        assert!(coerce("10.0.0.0", DataType::Subnet, None).is_err());
    }

    // --- Port ---

    #[test]
    fn test_coerce_port_valid() {
        let val = coerce("8080", DataType::Port, None).unwrap();
        assert_eq!(val, Value::Port(8080));
    }

    #[test]
    fn test_coerce_port_max() {
        let val = coerce("65535", DataType::Port, None).unwrap();
        assert_eq!(val, Value::Port(65535));
    }

    #[test]
    fn test_coerce_port_invalid() {
        assert!(coerce("70000", DataType::Port, None).is_err());
    }

    // --- Latitude ---

    #[test]
    fn test_coerce_latitude_valid() {
        let val = coerce("-23.550520", DataType::Latitude, None).unwrap();
        assert_eq!(val, Value::Latitude(-23550520));
    }

    #[test]
    fn test_coerce_latitude_out_of_range() {
        assert!(coerce("91.0", DataType::Latitude, None).is_err());
    }

    // --- Longitude ---

    #[test]
    fn test_coerce_longitude_valid() {
        let val = coerce("-46.633308", DataType::Longitude, None).unwrap();
        assert_eq!(val, Value::Longitude(-46633308));
    }

    #[test]
    fn test_coerce_longitude_out_of_range() {
        assert!(coerce("181.0", DataType::Longitude, None).is_err());
    }

    // --- GeoPoint ---

    #[test]
    fn test_coerce_geopoint_valid() {
        let val = coerce("-23.550520,-46.633308", DataType::GeoPoint, None).unwrap();
        assert_eq!(val, Value::GeoPoint(-23550520, -46633308));
    }

    #[test]
    fn test_coerce_geopoint_with_spaces() {
        let val = coerce("-23.550520, -46.633308", DataType::GeoPoint, None).unwrap();
        assert_eq!(val, Value::GeoPoint(-23550520, -46633308));
    }

    #[test]
    fn test_coerce_geopoint_invalid() {
        assert!(coerce("not,valid", DataType::GeoPoint, None).is_err());
    }

    #[test]
    fn test_coerce_geopoint_out_of_range() {
        assert!(coerce("91.0,0.0", DataType::GeoPoint, None).is_err());
    }

    // --- Country2 ---

    #[test]
    fn test_coerce_country2_valid() {
        let val = coerce("br", DataType::Country2, None).unwrap();
        assert_eq!(val, Value::Country2([b'B', b'R']));
    }

    #[test]
    fn test_coerce_country2_uppercase() {
        let val = coerce("US", DataType::Country2, None).unwrap();
        assert_eq!(val, Value::Country2([b'U', b'S']));
    }

    #[test]
    fn test_coerce_country2_invalid_length() {
        assert!(coerce("BRA", DataType::Country2, None).is_err());
    }

    #[test]
    fn test_coerce_country2_invalid_chars() {
        assert!(coerce("12", DataType::Country2, None).is_err());
    }

    // --- Country3 ---

    #[test]
    fn test_coerce_country3_valid() {
        let val = coerce("bra", DataType::Country3, None).unwrap();
        assert_eq!(val, Value::Country3([b'B', b'R', b'A']));
    }

    #[test]
    fn test_coerce_country3_invalid() {
        assert!(coerce("BR", DataType::Country3, None).is_err());
    }

    // --- Lang2 ---

    #[test]
    fn test_coerce_lang2_valid() {
        let val = coerce("pt", DataType::Lang2, None).unwrap();
        assert_eq!(val, Value::Lang2([b'p', b't']));
    }

    #[test]
    fn test_coerce_lang2_uppercase_normalized() {
        let val = coerce("PT", DataType::Lang2, None).unwrap();
        assert_eq!(val, Value::Lang2([b'p', b't']));
    }

    #[test]
    fn test_coerce_lang2_invalid() {
        assert!(coerce("por", DataType::Lang2, None).is_err());
    }

    // --- Lang5 ---

    #[test]
    fn test_coerce_lang5_valid() {
        let val = coerce("pt-BR", DataType::Lang5, None).unwrap();
        assert_eq!(val, Value::Lang5([b'p', b't', b'-', b'B', b'R']));
    }

    #[test]
    fn test_coerce_lang5_en_us() {
        let val = coerce("en-US", DataType::Lang5, None).unwrap();
        assert_eq!(val, Value::Lang5([b'e', b'n', b'-', b'U', b'S']));
    }

    #[test]
    fn test_coerce_lang5_invalid_format() {
        assert!(coerce("pt_BR", DataType::Lang5, None).is_err());
    }

    #[test]
    fn test_coerce_lang5_wrong_case() {
        assert!(coerce("PT-br", DataType::Lang5, None).is_err());
    }

    // --- Currency ---

    #[test]
    fn test_coerce_currency_valid() {
        let val = coerce("brl", DataType::Currency, None).unwrap();
        assert_eq!(val, Value::Currency([b'B', b'R', b'L']));
    }

    #[test]
    fn test_coerce_currency_usd() {
        let val = coerce("USD", DataType::Currency, None).unwrap();
        assert_eq!(val, Value::Currency([b'U', b'S', b'D']));
    }

    #[test]
    fn test_coerce_currency_invalid() {
        assert!(coerce("US", DataType::Currency, None).is_err());
    }

    // --- AssetCode ---

    #[test]
    fn test_coerce_asset_code_valid() {
        let val = coerce("usdt", DataType::AssetCode, None).unwrap();
        assert_eq!(val, Value::AssetCode("USDT".to_string()));
    }

    #[test]
    fn test_coerce_asset_code_invalid_chars() {
        assert!(coerce("btc/usd", DataType::AssetCode, None).is_err());
    }

    #[test]
    fn test_coerce_asset_code_roundtrip() {
        let val = coerce("steth", DataType::AssetCode, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(recovered, Value::AssetCode("STETH".to_string()));
        assert_eq!(recovered.display_string(), "STETH");
    }

    // --- Money ---

    #[test]
    fn test_coerce_money_asset_amount() {
        let val = coerce("BRL 10.99", DataType::Money, None).unwrap();
        assert_eq!(val, Value::money("BRL", 1099, 2));
    }

    #[test]
    fn test_coerce_money_amount_asset() {
        let val = coerce("0.00012345 BTC", DataType::Money, None).unwrap();
        assert_eq!(val, Value::money("BTC", 12345, 8));
    }

    #[test]
    fn test_coerce_money_normalizes_trailing_zeroes() {
        let val = coerce("USD:1.2300", DataType::Money, None).unwrap();
        assert_eq!(val, Value::money("USD", 123, 2));
    }

    #[test]
    fn test_coerce_money_roundtrip() {
        let val = coerce("ETH 1.500", DataType::Money, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(recovered, Value::money("ETH", 15, 1));
        assert_eq!(recovered.display_string(), "ETH 1.5");
    }

    // --- ColorAlpha ---

    #[test]
    fn test_coerce_color_alpha_valid() {
        let val = coerce("#FF573380", DataType::ColorAlpha, None).unwrap();
        assert_eq!(val, Value::ColorAlpha([0xFF, 0x57, 0x33, 0x80]));
    }

    #[test]
    fn test_coerce_color_alpha_no_hash() {
        let val = coerce("AABBCCDD", DataType::ColorAlpha, None).unwrap();
        assert_eq!(val, Value::ColorAlpha([0xAA, 0xBB, 0xCC, 0xDD]));
    }

    #[test]
    fn test_coerce_color_alpha_invalid_length() {
        assert!(coerce("#FF5733", DataType::ColorAlpha, None).is_err());
    }

    // --- BigInt ---

    #[test]
    fn test_coerce_bigint_valid() {
        let val = coerce("9223372036854775807", DataType::BigInt, None).unwrap();
        assert_eq!(val, Value::BigInt(i64::MAX));
    }

    #[test]
    fn test_coerce_bigint_negative() {
        let val = coerce("-9223372036854775808", DataType::BigInt, None).unwrap();
        assert_eq!(val, Value::BigInt(i64::MIN));
    }

    #[test]
    fn test_coerce_bigint_invalid() {
        assert!(coerce("not_a_number", DataType::BigInt, None).is_err());
    }

    // --- Roundtrip tests for new types ---

    #[test]
    fn test_coerce_roundtrip_ipv4() {
        let val = coerce("192.168.1.1", DataType::Ipv4, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "192.168.1.1");
    }

    #[test]
    fn test_coerce_roundtrip_ipv6() {
        let val = coerce("::1", DataType::Ipv6, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "::1");
    }

    #[test]
    fn test_coerce_roundtrip_subnet() {
        let val = coerce("10.0.0.0/16", DataType::Subnet, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "10.0.0.0/16");
    }

    #[test]
    fn test_coerce_roundtrip_port() {
        let val = coerce("443", DataType::Port, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "443");
    }

    #[test]
    fn test_coerce_roundtrip_geopoint() {
        let val = coerce("-23.550520,-46.633308", DataType::GeoPoint, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
    }

    #[test]
    fn test_coerce_roundtrip_country2() {
        let val = coerce("BR", DataType::Country2, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "BR");
    }

    #[test]
    fn test_coerce_roundtrip_lang5() {
        let val = coerce("pt-BR", DataType::Lang5, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "pt-BR");
    }

    #[test]
    fn test_coerce_roundtrip_currency() {
        let val = coerce("USD", DataType::Currency, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "USD");
    }

    #[test]
    fn test_coerce_roundtrip_color_alpha() {
        let val = coerce("#FF573380", DataType::ColorAlpha, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "#FF573380");
    }

    #[test]
    fn test_coerce_roundtrip_bigint() {
        let val = coerce("123456789012345", DataType::BigInt, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "123456789012345");
    }

    // --- KeyRef ---

    #[test]
    fn test_coerce_key_ref_valid() {
        let val = coerce("users:alice", DataType::KeyRef, None).unwrap();
        assert_eq!(val, Value::key_ref("users", "alice"));
    }

    #[test]
    fn test_coerce_key_ref_with_colon_in_key() {
        let val = coerce("cache:prefix:item", DataType::KeyRef, None).unwrap();
        assert_eq!(val, Value::key_ref("cache", "prefix:item"));
    }

    #[test]
    fn test_coerce_key_ref_invalid_no_colon() {
        assert!(coerce("usersalice", DataType::KeyRef, None).is_err());
    }

    // --- DocRef ---

    #[test]
    fn test_coerce_doc_ref_valid() {
        let val = coerce("orders#42", DataType::DocRef, None).unwrap();
        assert_eq!(val, Value::DocRef("orders".into(), 42));
    }

    #[test]
    fn test_coerce_doc_ref_invalid_no_hash() {
        assert!(coerce("orders42", DataType::DocRef, None).is_err());
    }

    #[test]
    fn test_coerce_doc_ref_invalid_id() {
        assert!(coerce("orders#abc", DataType::DocRef, None).is_err());
    }

    // --- TableRef ---

    #[test]
    fn test_coerce_table_ref_valid() {
        let val = coerce("my_table", DataType::TableRef, None).unwrap();
        assert_eq!(val, Value::TableRef("my_table".to_string()));
    }

    // --- PageRef ---

    #[test]
    fn test_coerce_page_ref_valid() {
        let val = coerce("12345", DataType::PageRef, None).unwrap();
        assert_eq!(val, Value::PageRef(12345));
    }

    #[test]
    fn test_coerce_page_ref_invalid() {
        assert!(coerce("not_a_number", DataType::PageRef, None).is_err());
    }

    // --- Roundtrip tests ---

    #[test]
    fn test_coerce_roundtrip_key_ref() {
        let val = coerce("sessions:tok123", DataType::KeyRef, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "sessions:tok123");
    }

    #[test]
    fn test_coerce_roundtrip_doc_ref() {
        let val = coerce("products#999", DataType::DocRef, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "products#999");
    }

    #[test]
    fn test_coerce_roundtrip_table_ref() {
        let val = coerce("inventory", DataType::TableRef, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "inventory");
    }

    #[test]
    fn test_coerce_roundtrip_page_ref() {
        let val = coerce("42", DataType::PageRef, None).unwrap();
        let bytes = val.to_bytes();
        let (recovered, _) = Value::from_bytes(&bytes).unwrap();
        assert_eq!(val, recovered);
        assert_eq!(recovered.display_string(), "page:42");
    }
}
