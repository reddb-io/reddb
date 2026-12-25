//! Cross-type [`Value`] comparison (ADR 0053, RQL Phase 2 S4b).
//!
//! Pure value-ordering helpers whose only dependencies — [`Value`] and the
//! [`value_codec`](crate::value_codec) type-tag registry — already live in this
//! crate. Re-homed here as the minimal transitive closure that lets the
//! [`vector_metadata`](crate::vector_metadata) AST leaves keep their inherent
//! comparison methods without a `reddb-server` edge. The server's
//! `storage::query::value_compare` module keeps a re-export shim.

use crate::canonical_key::value_to_canonical_key;
use crate::types::{DataType, Value};
use crate::value_codec::type_tag as registry_type_tag;
use std::cmp::Ordering;

#[inline]
fn value_type_tag(v: &Value) -> u8 {
    registry_type_tag(v)
}

pub fn partial_compare_values(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Temperature(a), Value::Temperature(b)) => Some(a.cmp(b)),
        (Value::Null, Value::Null) => Some(Ordering::Equal),
        (Value::Integer(a), Value::Integer(b)) => Some(a.cmp(b)),
        (Value::UnsignedInteger(a), Value::UnsignedInteger(b)) => Some(a.cmp(b)),
        (Value::Float(a), Value::Float(b)) => a.partial_cmp(b),
        (Value::Decimal(a), Value::Decimal(b)) => Some(a.cmp(b)),
        (Value::DecimalText(a), Value::DecimalText(b)) => compare_decimal_text(a, b),
        (Value::Text(a), Value::Text(b)) => Some(a.cmp(b)),
        (Value::Boolean(a), Value::Boolean(b)) => Some(a.cmp(b)),
        (Value::Timestamp(a), Value::Timestamp(b)) => Some(a.cmp(b)),
        (Value::Duration(a), Value::Duration(b)) => Some(a.cmp(b)),
        (Value::Blob(a), Value::Blob(b)) => Some(a.cmp(b)),
        (Value::Uuid(a), Value::Uuid(b)) => Some(a.cmp(b)),
        (Value::Integer(a), Value::Float(b)) => (*a as f64).partial_cmp(b),
        (Value::Float(a), Value::Integer(b)) => a.partial_cmp(&(*b as f64)),
        (Value::UnsignedInteger(a), Value::Float(b)) => (*a as f64).partial_cmp(b),
        (Value::Float(a), Value::UnsignedInteger(b)) => a.partial_cmp(&(*b as f64)),
        (Value::Integer(a), Value::UnsignedInteger(b)) => Some((*a as i128).cmp(&(*b as i128))),
        (Value::UnsignedInteger(a), Value::Integer(b)) => Some((*a as i128).cmp(&(*b as i128))),
        (Value::Decimal(a), other) => {
            compare_decimal_text(&format_scaled_i64(*a, 4), &numeric_value_text(other)?)
        }
        (other, Value::Decimal(b)) => {
            compare_decimal_text(&numeric_value_text(other)?, &format_scaled_i64(*b, 4))
        }
        (Value::DecimalText(a), other) => compare_decimal_text(a, &numeric_value_text(other)?),
        (other, Value::DecimalText(b)) => compare_decimal_text(&numeric_value_text(other)?, b),
        _ => None,
    }
}

pub fn total_compare_values(a: &Value, b: &Value) -> Ordering {
    partial_compare_values(a, b).unwrap_or_else(|| value_type_tag(a).cmp(&value_type_tag(b)))
}

/// Order of two values by the meaning of their types, for the pairs that row
/// conditions used to compare as text, where `9` came after `100` (B-402).
///
/// `None`: no rule here, the caller keeps its own. `Some(None)`: the values
/// have no order and are not equal, such as a date and a word.
pub fn compare_by_type(left: &Value, right: &Value) -> Option<Option<Ordering>> {
    match (left, right) {
        (Value::Text(text), typed) => {
            compare_with_text(typed, text).map(|order| order.map(Ordering::reverse))
        }
        (typed, Value::Text(text)) => compare_with_text(typed, text),
        _ => compare_typed(left, right),
    }
}

/// How a column of a type compares with text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TextRule {
    /// The text is read as a value of the type. Text that is no such value
    /// equals none of them, and a write refuses it.
    Value,
    /// The column holds text in one spelling, such as `br` as `BR`. Any other
    /// text can still be compared with it, as in `email < 'm'`.
    OneSpelling,
    /// The column holds text.
    Text,
    /// Other rules come first: an ENUM compares by the names of its values, and
    /// a SECRET after it is decrypted.
    Before,
    /// No column has this type.
    NoColumn,
}

/// The rule of every type. There is no `_` here, so that a new type gets one:
/// without it, `=` finds no row and `<>` selects all (B-402, B-804).
fn text_rule(target: DataType) -> TextRule {
    match target {
        DataType::Integer
        | DataType::UnsignedInteger
        | DataType::BigInt
        | DataType::Float
        | DataType::Decimal
        | DataType::DecimalText
        | DataType::Money
        | DataType::Date
        | DataType::Time
        | DataType::Timestamp
        | DataType::TimestampMs
        | DataType::Duration
        | DataType::Temperature
        | DataType::Cron
        | DataType::Semver
        | DataType::Phone
        | DataType::Port
        | DataType::Ipv4
        | DataType::Ipv6
        | DataType::IpAddr
        | DataType::Cidr
        | DataType::Subnet
        | DataType::Latitude
        | DataType::Longitude
        | DataType::Boolean
        | DataType::Uuid
        | DataType::Blob
        | DataType::Color
        | DataType::ColorAlpha
        | DataType::PageRef
        | DataType::Vector
        | DataType::Json
        // An INSERT accepts no text for these two either.
        | DataType::Array
        | DataType::Password => TextRule::Value,
        DataType::Email
        | DataType::Url
        | DataType::MacAddr
        | DataType::GeoPoint
        | DataType::Country2
        | DataType::Country3
        | DataType::Lang2
        | DataType::Lang5
        | DataType::Currency
        | DataType::AssetCode
        | DataType::RowRef
        | DataType::VectorRef
        | DataType::DocRef
        // An index has a key of its own for these, not the one of the text.
        | DataType::NodeRef
        | DataType::EdgeRef
        | DataType::TableRef
        | DataType::KeyRef => TextRule::OneSpelling,
        DataType::Text => TextRule::Text,
        DataType::Enum | DataType::Secret => TextRule::Before,
        DataType::Unknown | DataType::Nullable | DataType::TextZstd | DataType::BlobZstd => {
            TextRule::NoColumn
        }
    }
}

/// Whether a column of this type compares with text by reading the text as a
/// value of the type.
fn reads_text(target: DataType) -> bool {
    text_rule(target) == TextRule::Value
}

/// Read text as an INSERT into a column of this type would. Where the type
/// would round or refuse a number or a moment, the result keeps it exact:
/// `5.5` next to an INTEGER, noon next to a DATE.
///
/// Text without a time zone is UTC, and a date alone is its midnight.
pub fn text_as_type(text: &str, target: DataType) -> Option<Value> {
    match text_rule(target) {
        TextRule::Value if target != DataType::Blob => {}
        TextRule::Value | TextRule::OneSpelling => {
            return crate::coerce::coerce(text, target, None).ok();
        }
        TextRule::Text | TextRule::Before | TextRule::NoColumn => return None,
    }
    let text = text.trim();
    let read = |target| crate::coerce::coerce(text, target, None).ok();
    match target {
        DataType::Timestamp | DataType::TimestampMs | DataType::Date => moment(text, target),
        DataType::Float => read(target).filter(|value| {
            // `NaN` and `1e999` have no place in an order.
            matches!(value, Value::Float(number) if number.is_finite())
        }),
        DataType::DecimalText => read(target).or_else(|| read(DataType::Decimal)),
        DataType::Time => read(target).or_else(|| time_beside_a_column(text)),
        DataType::Integer
        | DataType::UnsignedInteger
        | DataType::BigInt
        | DataType::Decimal
        | DataType::Port
        | DataType::Latitude
        | DataType::Longitude => read(target).or_else(|| read(DataType::DecimalText)),
        // An answer shows page 7 as `page:7`.
        DataType::PageRef => {
            let page = text.strip_prefix("page:").unwrap_or(text);
            crate::coerce::coerce(page, target, None).ok()
        }
        DataType::Json => crate::coerce::cast_text_to_sql_json(text).ok(),
        _ => read(target),
    }
}

/// Text next to this value, as a value of its type.
fn text_beside(value: &Value, text: &str) -> Option<Value> {
    match value {
        // Text without a time zone has the one of the row.
        Value::Cron(rule) => crate::CronSchedule::parse(text.trim(), rule.index_fields().0)
            .ok()
            .map(|rule| Value::Cron(rule.into())),
        value => text_as_type(text, value.data_type()),
    }
}

/// Read a list as an INSERT into a column of this type would: `[1, 2]` next to
/// a VECTOR or a JSON column. A driver can send it as JSON.
pub fn list_as_type(list: &Value, target: DataType) -> Option<Value> {
    match (target, list) {
        (DataType::Vector, Value::Array(_)) => text_as_type(&list.display_string(), target),
        (DataType::Vector, Value::Json(bytes)) => {
            text_as_type(std::str::from_utf8(bytes).ok()?, target)
        }
        (DataType::Json, Value::Array(items)) => crate::coerce::list_to_sql_json(items),
        _ => None,
    }
}

/// Whether a comparison of a column of this type with this literal has no
/// answer: `created < 'yesterday'`, or a MONEY next to a number without a
/// currency.
pub fn is_unreadable(literal: &Value, target: DataType) -> bool {
    match literal {
        Value::Text(text) => reads_text(target) && text_as_type(text, target).is_none(),
        Value::Array(_) | Value::Vector(_) | Value::Json(_)
            if matches!(target, DataType::Vector | DataType::Json | DataType::Array) =>
        {
            literal.data_type() != target && list_as_type(literal, target).is_none()
        }
        number => {
            let compares_with_numbers = matches!(
                target,
                DataType::Integer
                    | DataType::UnsignedInteger
                    | DataType::BigInt
                    | DataType::Float
                    | DataType::Decimal
                    | DataType::DecimalText
                    | DataType::Date
                    | DataType::Timestamp
                    | DataType::TimestampMs
                    | DataType::Duration
                    | DataType::Port
                    | DataType::Latitude
                    | DataType::Longitude
            );
            !compares_with_numbers
                && reads_text(target)
                && numeric_value_text(number)
                    .is_some_and(|number| text_as_type(&number, target).is_none())
        }
    }
}

/// A number next to a column of this type, as a value of the type.
pub fn number_as_type(number: &Value, target: DataType) -> Option<Value> {
    if number.data_type() == target {
        return None;
    }
    match (target, number) {
        (DataType::BigInt, Value::Integer(number)) => Some(Value::BigInt(*number)),
        // Dates and times need the unit of the number, see `number_as_moment`.
        (DataType::Date | DataType::Timestamp | DataType::TimestampMs, _) => None,
        // Text next to a decimal is read as one, see `compare_by_type`.
        (DataType::Text, Value::Decimal(_) | Value::DecimalText(_)) => None,
        (DataType::Text, _) => numeric_value_text(number).map(Value::text),
        _ => text_as_type(&numeric_value_text(number)?, target),
    }
}

/// A whole number next to a column of moments, as a value that is equal to the
/// same rows. Its size tells the unit, see `nanoseconds`.
pub fn number_as_moment(number: i64, target: DataType) -> Option<Value> {
    let unit = unit_of_size(number.unsigned_abs());
    match target {
        DataType::Timestamp => Some(Value::Timestamp(number)),
        DataType::TimestampMs if unit == MILLISECOND => Some(Value::TimestampMs(number)),
        // Only each row can tell the unit. A decimal has no key in an index, so
        // every row is read.
        DataType::TimestampMs => Some(Value::DecimalText(number.to_string())),
        DataType::Date => {
            let moment = nanoseconds(&Value::Integer(number), &Value::Date(0))?;
            (moment % DAY == 0)
                .then(|| i32::try_from(moment / DAY).ok().map(Value::Date))
                .flatten()
        }
        _ => None,
    }
}

/// A number that equal values share, for a join of two columns with different
/// types: the value of a number, or the time of a moment. `target` is the type
/// that text is read as. The caller still compares the values themselves.
pub fn shared_number(value: &Value, target: DataType) -> Option<f64> {
    let typed = match value {
        Value::Text(text) => Some(text_as_type(text, target)?),
        _ => None,
    };
    let value = typed.as_ref().unwrap_or(value);
    let other = match target {
        DataType::Date => Value::Date(0),
        DataType::Timestamp => Value::Timestamp(0),
        DataType::TimestampMs => Value::TimestampMs(0),
        _ => return number_text(value)?.parse().ok(),
    };
    nanoseconds(value, &other).map(|moment| moment as f64)
}

const DAY_MS: i64 = 86_400_000;

/// A time that an INSERT refuses, but that has a place among the others: the
/// end of the day, and a time with milliseconds.
fn time_beside_a_column(text: &str) -> Option<Value> {
    if matches!(text, "24:00" | "24:00:00") {
        return Some(Value::Time(DAY_MS as u32));
    }
    let (seconds, fraction) = text.split_once('.')?;
    let fraction = fraction.trim_end_matches('0');
    let is_whole = seconds.matches(':').count() == 2;
    if !is_whole || fraction.len() > 3 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let Ok(Value::Time(start)) = crate::coerce::coerce(seconds, DataType::Time, None) else {
        return None;
    };
    Some(Value::Time(
        start + format!("{fraction:0<3}").parse::<u32>().ok()?,
    ))
}

fn moment(text: &str, target: DataType) -> Option<Value> {
    if target != DataType::Date {
        // Digits are the number that the column stores.
        if let Ok(number) = text.parse::<i64>() {
            return Some(Value::Integer(number));
        }
    }
    let ms = match crate::coerce::coerce(text, DataType::Date, None) {
        Ok(Value::Date(days)) => i64::from(days) * DAY_MS,
        _ => match crate::coerce::coerce(text, DataType::TimestampMs, None) {
            Ok(Value::TimestampMs(ms)) if text.parse::<i64>().is_err() => ms,
            _ => return None,
        },
    };
    Some(match target {
        DataType::Timestamp if ms % 1_000 == 0 => Value::Timestamp(ms / 1_000),
        DataType::Date if ms % DAY_MS == 0 => Value::Date(i32::try_from(ms / DAY_MS).ok()?),
        _ => Value::TimestampMs(ms),
    })
}

fn compare_with_text(typed: &Value, text: &str) -> Option<Option<Ordering>> {
    let target = typed.data_type();
    // A plain number is also what a JSON field or an untyped column holds.
    // Only the declared type of a column says that text next to it is a number.
    if !reads_text(target)
        || matches!(
            target,
            DataType::Integer
                | DataType::UnsignedInteger
                | DataType::BigInt
                | DataType::Float
                | DataType::Boolean
        )
    {
        return None;
    }
    match text_beside(typed, text) {
        Some(parsed) => Some(
            compare_typed(typed, &parsed).unwrap_or_else(|| partial_compare_values(typed, &parsed)),
        ),
        // A field of a document can hold JSON next to text that is none.
        None if target == DataType::Json => None,
        None => Some(None),
    }
}

fn compare_typed(left: &Value, right: &Value) -> Option<Option<Ordering>> {
    let order = match (left, right) {
        (Value::Money(left), Value::Money(right)) => {
            // Without a rate, two currencies have no order.
            let amount = |minor_units: i64, scale: u8| format!("{minor_units}e-{scale}");
            return Some(if left.asset_code == right.asset_code {
                compare_decimal_text(
                    &amount(left.minor_units, left.scale),
                    &amount(right.minor_units, right.scale),
                )
            } else {
                None
            });
        }
        (Value::Decimal(left), Value::Decimal(right)) => left.cmp(right),
        (Value::Time(left), Value::Time(right)) => left.cmp(right),
        (Value::Temperature(left), Value::Temperature(right)) => left.cmp(right),
        (Value::Semver(left), Value::Semver(right)) => left.cmp(right),
        (Value::Phone(left), Value::Phone(right)) => left.cmp(right),
        (Value::Port(left), Value::Port(right)) => left.cmp(right),
        (Value::Blob(left), Value::Blob(right)) => left.cmp(right),
        (Value::Color(left), Value::Color(right)) => left.cmp(right),
        (Value::ColorAlpha(left), Value::ColorAlpha(right)) => left.cmp(right),
        // The order in which the type lists its values.
        (Value::EnumValue(left), Value::EnumValue(right)) => left.cmp(right),
        (Value::Latitude(left), Value::Latitude(right))
        | (Value::Longitude(left), Value::Longitude(right)) => left.cmp(right),
        (Value::Ipv4(left), Value::Ipv4(right)) => left.cmp(right),
        (Value::Ipv6(left), Value::Ipv6(right)) => left.cmp(right),
        // The order of the index keys, which mix both versions.
        (Value::IpAddr(_), Value::IpAddr(_)) => {
            value_to_canonical_key(left)?.cmp(&value_to_canonical_key(right)?)
        }
        (Value::Cidr(left, left_prefix), Value::Cidr(right, right_prefix)) => {
            (left, left_prefix).cmp(&(right, right_prefix))
        }
        (Value::Subnet(left, left_mask), Value::Subnet(right, right_mask)) => {
            (left, left_mask).cmp(&(right, right_mask))
        }
        (Value::Cron(left), Value::Cron(right)) => left.as_str().cmp(right.as_str()),
        (Value::PageRef(left), Value::PageRef(right)) => left.cmp(right),
        // The order of the index keys: `t:9` comes before `t:10`.
        (Value::RowRef(left, left_id), Value::RowRef(right, right_id))
        | (Value::VectorRef(left, left_id), Value::VectorRef(right, right_id))
        | (Value::DocRef(left, left_id), Value::DocRef(right, right_id)) => {
            (left, left_id).cmp(&(right, right_id))
        }
        (Value::KeyRef(left), Value::KeyRef(right)) => left.cmp(right),
        (Value::Json(left), Value::Json(right)) => left.cmp(right),
        // These are equal or not, and have no order. Every PASSWORD is shown as
        // the same text.
        (Value::Vector(_), Value::Vector(_)) | (Value::Password(_), Value::Password(_)) => {
            return Some((left == right).then_some(Ordering::Equal));
        }
        (Value::Vector(_), Value::Array(_) | Value::Json(_))
        | (Value::Json(_), Value::Array(_)) => {
            let list = list_as_type(right, left.data_type());
            return Some(list.and_then(|list| compare_typed(left, &list).flatten()));
        }
        (Value::Array(_) | Value::Json(_), Value::Vector(_))
        | (Value::Array(_), Value::Json(_)) => {
            return compare_typed(right, left).map(|order| order.map(Ordering::reverse));
        }
        _ => {
            return compare_moments(left, right)
                .or_else(|| compare_numbers(left, right))
                .or_else(|| compare_with_number(left, right));
        }
    };
    Some(Some(order))
}

/// A number next to a type without numbers reads like the same text: `USD 5`
/// has no order next to `7`.
fn compare_with_number(left: &Value, right: &Value) -> Option<Option<Ordering>> {
    match (numeric_value_text(left), numeric_value_text(right)) {
        (None, Some(number)) => compare_with_text(left, &number),
        (Some(number), None) => {
            compare_with_text(right, &number).map(|order| order.map(Ordering::reverse))
        }
        _ => None,
    }
}

fn compare_moments(left: &Value, right: &Value) -> Option<Option<Ordering>> {
    let is_moment = |value: &Value| {
        matches!(
            value,
            Value::Timestamp(_) | Value::TimestampMs(_) | Value::Date(_)
        )
    };
    if !is_moment(left) && !is_moment(right) {
        return None;
    }
    Some(Some(
        nanoseconds(left, right)?.cmp(&nanoseconds(right, left)?),
    ))
}

const MILLISECOND: i128 = 1_000_000;
const SECOND: i128 = 1_000 * MILLISECOND;
const DAY: i128 = 86_400 * SECOND;

/// The unit of a time since 1970 that is written as a plain number: seconds up
/// to the year 2286, milliseconds from April 1970 to the year 11476, and
/// microseconds and nanoseconds from 1979.
fn unit_of_size(size: u64) -> i128 {
    match size {
        0..=9_999_999_999 => SECOND,
        10_000_000_000..=299_999_999_999_999 => MILLISECOND,
        300_000_000_000_000..=299_999_999_999_999_999 => 1_000,
        _ => 1,
    }
}

/// Nanoseconds since 1970 of a moment, or of a number next to one.
///
/// A number has no unit. Next to a TIMESTAMP it is seconds. Next to the others
/// its size tells the unit, as it did while both were compared as text:
/// `created_at > NOW()` works with seconds, milliseconds and nanoseconds.
fn nanoseconds(value: &Value, other: &Value) -> Option<i128> {
    let (number, literal) = match value {
        Value::Timestamp(seconds) => return Some(i128::from(*seconds) * SECOND),
        Value::TimestampMs(ms) => return Some(i128::from(*ms) * MILLISECOND),
        Value::Date(days) => return Some(i128::from(*days) * DAY),
        Value::Integer(number) | Value::BigInt(number) => (i128::from(*number), false),
        Value::UnsignedInteger(number) => (i128::from(*number), false),
        // `number_as_moment` marks the numbers of a statement like this.
        Value::DecimalText(number) => (i128::from(number.parse::<i64>().ok()?), true),
        Value::Float(number) if number.is_finite() => {
            let unit = unit_next_to(other, number.abs() as u64, false);
            return Some((number * unit as f64) as i128);
        }
        _ => return None,
    };
    let size = u64::try_from(number.unsigned_abs()).unwrap_or(u64::MAX);
    Some(number * unit_next_to(other, size, literal))
}

fn unit_next_to(other: &Value, size: u64, literal: bool) -> i128 {
    let unit = unit_of_size(size);
    match other {
        Value::Timestamp(_) => SECOND,
        Value::Date(_) if size < 10_000_000 => DAY,
        // A column of milliseconds that holds another unit, next to that unit.
        // Small stored numbers, such as `created_at`, are seconds in any case.
        Value::TimestampMs(ms)
            if unit_of_size(ms.unsigned_abs()) == unit && (literal || unit != SECOND) =>
        {
            MILLISECOND
        }
        _ => unit,
    }
}

fn compare_numbers(left: &Value, right: &Value) -> Option<Option<Ordering>> {
    Some(compare_decimal_text(
        &number_text(left)?,
        &number_text(right)?,
    ))
}

/// The number that a value is, also as the value of another type.
fn number_text(value: &Value) -> Option<String> {
    match value {
        Value::Port(number) => Some(number.to_string()),
        Value::PageRef(number) => Some(number.to_string()),
        Value::Latitude(micro) | Value::Longitude(micro) => {
            Some(format_scaled_i64(i64::from(*micro), 6))
        }
        other => numeric_value_text(other),
    }
}

fn numeric_value_text(value: &Value) -> Option<String> {
    match value {
        Value::Integer(n) | Value::BigInt(n) => Some(n.to_string()),
        Value::UnsignedInteger(n) => Some(n.to_string()),
        Value::Float(n) if n.is_finite() => Some(n.to_string()),
        Value::Decimal(n) => Some(format_scaled_i64(*n, 4)),
        Value::DecimalText(n) => Some(n.clone()),
        _ => None,
    }
}

fn format_scaled_i64(value: i64, scale: usize) -> String {
    let sign = if value < 0 { "-" } else { "" };
    let abs = value.unsigned_abs();
    let factor = 10u64.pow(scale as u32);
    let whole = abs / factor;
    let frac = abs % factor;
    format!("{sign}{whole}.{frac:0scale$}")
}

fn compare_decimal_text(left: &str, right: &str) -> Option<Ordering> {
    let left = ParsedDecimal::parse(left)?;
    let right = ParsedDecimal::parse(right)?;
    Some(left.cmp(&right))
}

#[derive(Debug, Eq, PartialEq)]
struct ParsedDecimal {
    negative: bool,
    digits: String,
    scale: i64,
}

impl ParsedDecimal {
    fn parse(input: &str) -> Option<Self> {
        let mut s = input.trim();
        let mut negative = false;
        if let Some(rest) = s.strip_prefix('-') {
            negative = true;
            s = rest;
        } else if let Some(rest) = s.strip_prefix('+') {
            s = rest;
        }

        let (base, exponent) = split_exponent(s)?;
        let (int_part, frac_part) = split_decimal_base(base)?;
        if int_part.is_empty() && frac_part.is_empty() {
            return None;
        }
        if !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }

        let mut digits = String::with_capacity(int_part.len() + frac_part.len());
        digits.push_str(int_part);
        digits.push_str(frac_part);
        let mut scale = frac_part.len() as i64 - i64::from(exponent);
        trim_decimal(&mut digits, &mut scale);
        if digits == "0" {
            negative = false;
        }
        Some(Self {
            negative,
            digits,
            scale,
        })
    }

    fn cmp_abs(&self, other: &Self) -> Ordering {
        if self.digits == "0" || other.digits == "0" {
            return (self.digits != "0").cmp(&(other.digits != "0"));
        }
        let left_int = self.digits.len() as i64 - self.scale;
        let right_int = other.digits.len() as i64 - other.scale;
        match left_int.cmp(&right_int) {
            Ordering::Equal => {}
            ord => return ord,
        }

        // Equal magnitudes align the leading digits. Pad only to the longer
        // significand, regardless of the exponent written in either input.
        let len = self.digits.len().max(other.digits.len());
        self.digits
            .bytes()
            .chain(std::iter::repeat(b'0'))
            .take(len)
            .cmp(
                other
                    .digits
                    .bytes()
                    .chain(std::iter::repeat(b'0'))
                    .take(len),
            )
    }
}

impl Ord for ParsedDecimal {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self.negative, other.negative) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (true, true) => other.cmp_abs(self),
            (false, false) => self.cmp_abs(other),
        }
    }
}

impl PartialOrd for ParsedDecimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn split_exponent(input: &str) -> Option<(&str, i32)> {
    let Some(index) = input.find(['e', 'E']) else {
        return Some((input, 0));
    };
    let exponent = input[index + 1..].parse::<i32>().ok()?;
    Some((&input[..index], exponent))
}

fn split_decimal_base(input: &str) -> Option<(&str, &str)> {
    if let Some(index) = input.find('.') {
        if input[index + 1..].contains('.') {
            return None;
        }
        Some((&input[..index], &input[index + 1..]))
    } else {
        Some((input, ""))
    }
}

fn trim_decimal(digits: &mut String, scale: &mut i64) {
    let leading = digits.len() - digits.trim_start_matches('0').len();
    if leading == digits.len() {
        digits.clear();
        digits.push('0');
        *scale = 0;
        return;
    }
    if leading > 0 {
        digits.drain(..leading);
    }
    let significant = digits.trim_end_matches('0').len();
    *scale -= (digits.len() - significant) as i64;
    digits.truncate(significant);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value_codec;

    #[test]
    fn exact_decimals_compare_zero_and_exponents_without_expansion() {
        assert_eq!(compare_decimal_text("0", "0.0001"), Some(Ordering::Less));
        assert_eq!(
            compare_decimal_text("0", "-1e-2147483648"),
            Some(Ordering::Greater)
        );
        assert_eq!(
            compare_decimal_text("1e2147483647", "1"),
            Some(Ordering::Greater)
        );
        assert_eq!(
            compare_decimal_text("12000", "1.20e4"),
            Some(Ordering::Equal)
        );
    }

    /// Cross-type ordering must consult the registry's tag space, not a
    /// local copy. If a new `Value` variant is added without registering
    /// a tag, the registry returns the same byte as `DataType::to_byte`
    /// and this test still passes — but a parallel hand-rolled table
    /// (deleted in this slice) would have drifted.
    #[test]
    fn type_tag_delegates_to_registry() {
        let samples: &[Value] = &[
            Value::Null,
            Value::Boolean(false),
            Value::Integer(0),
            Value::UnsignedInteger(0),
            Value::Float(0.0),
            Value::Decimal(0),
            Value::DecimalText("0".to_string()),
            Value::text(""),
            Value::Blob(Vec::new()),
            Value::Timestamp(0),
            Value::Duration(0),
            Value::Uuid([0; 16]),
        ];
        for v in samples {
            assert_eq!(value_type_tag(v), value_codec::type_tag(v));
        }
    }

    /// Cross-type orderings between disjoint variants stay total: any
    /// two distinct variants must produce a non-Equal ordering through
    /// the registry-derived tag fallback.
    #[test]
    fn cross_type_total_compare_is_total() {
        let pairs: &[(Value, Value)] = &[
            (Value::Boolean(true), Value::text("x")),
            (Value::Integer(1), Value::Boolean(true)),
            (Value::Null, Value::Boolean(false)),
        ];
        for (a, b) in pairs {
            assert_ne!(total_compare_values(a, b), Ordering::Equal);
        }
    }

    #[test]
    fn same_type_partial_comparisons_cover_registered_orderings() {
        let pairs = [
            (Value::Null, Value::Null, Ordering::Equal),
            (Value::Integer(1), Value::Integer(2), Ordering::Less),
            (
                Value::UnsignedInteger(3),
                Value::UnsignedInteger(2),
                Ordering::Greater,
            ),
            (Value::Float(1.0), Value::Float(1.0), Ordering::Equal),
            (Value::Decimal(10000), Value::Decimal(20000), Ordering::Less),
            (
                Value::DecimalText("3.14".to_string()),
                Value::DecimalText("3.1400".to_string()),
                Ordering::Equal,
            ),
            (Value::text("a"), Value::text("b"), Ordering::Less),
            (Value::Boolean(false), Value::Boolean(true), Ordering::Less),
            (Value::Timestamp(10), Value::Timestamp(9), Ordering::Greater),
            (Value::Duration(4), Value::Duration(4), Ordering::Equal),
            (
                Value::Blob(vec![1]),
                Value::Blob(vec![1, 2]),
                Ordering::Less,
            ),
            (Value::Uuid([1; 16]), Value::Uuid([2; 16]), Ordering::Less),
        ];

        for (left, right, expected) in pairs {
            assert_eq!(partial_compare_values(&left, &right), Some(expected));
            assert_eq!(total_compare_values(&left, &right), expected);
        }
    }

    #[test]
    fn numeric_cross_type_comparisons_use_numeric_value() {
        let pairs = [
            (Value::Integer(2), Value::Float(2.5), Ordering::Less),
            (Value::Float(3.5), Value::Integer(3), Ordering::Greater),
            (
                Value::UnsignedInteger(4),
                Value::Float(4.0),
                Ordering::Equal,
            ),
            (Value::Float(5.0), Value::UnsignedInteger(6), Ordering::Less),
            (
                Value::Integer(-1),
                Value::UnsignedInteger(1),
                Ordering::Less,
            ),
            (
                Value::UnsignedInteger(9),
                Value::Integer(8),
                Ordering::Greater,
            ),
            (
                Value::DecimalText("18446744073709551616".to_string()),
                Value::UnsignedInteger(u64::MAX),
                Ordering::Greater,
            ),
            (
                Value::DecimalText("3.14159265358979323846".to_string()),
                Value::DecimalText("3.14159265358979323847".to_string()),
                Ordering::Less,
            ),
            (
                Value::DecimalText("-0.00000000000000000001".to_string()),
                Value::Integer(0),
                Ordering::Less,
            ),
            (
                Value::DecimalText("1e30".to_string()),
                Value::DecimalText("999999999999999999999999999999".to_string()),
                Ordering::Greater,
            ),
        ];

        for (left, right, expected) in pairs {
            assert_eq!(partial_compare_values(&left, &right), Some(expected));
        }
    }

    #[test]
    fn values_compare_by_the_meaning_of_their_types() {
        use Ordering::*;
        let text = |text: &str| Value::text(text);
        let day = 20_240; // 2025-06-01
        let seconds = 1_748_736_000;
        for (left, right, expected) in [
            (Value::Decimal(1_000_000), Value::Integer(50), Greater),
            (Value::Decimal(501_000), Value::Float(50.1), Equal),
            (Value::Decimal(-1_000_000), text("-9"), Less),
            (Value::Decimal(1_000_000), text("100.00001"), Less),
            (Value::DecimalText("7.0".into()), text("7"), Equal),
            (
                Value::money("USD", 50, 0),
                Value::money("USD", 5_000, 2),
                Equal,
            ),
            (Value::money("USD", 9, 0), text("USD 50.00"), Less),
            (Value::Date(day), text("2025-06-01"), Equal),
            (Value::Date(day), text("2025-06-01T12:00:00Z"), Less),
            (Value::Timestamp(seconds), Value::Date(day), Equal),
            (
                Value::Timestamp(seconds),
                text("2025-06-01T00:00:00.5Z"),
                Less,
            ),
            (
                Value::Timestamp(seconds),
                text("2025-06-01T02:00:00+02:00"),
                Equal,
            ),
            (Value::Timestamp(seconds), text("1748736000"), Equal),
            (
                Value::TimestampMs(seconds * 1_000),
                text("2025-06-01"),
                Equal,
            ),
            (Value::TimestampMs(-1), text("1970-01-01"), Less),
            (Value::Semver(1_010_000), text("1.9.0"), Greater),
            (Value::Port(443), Value::Integer(80), Greater),
            (Value::Latitude(9_500_000), Value::Float(10.0), Less),
            (Value::Ipv4(0x0900_0001), text("50.0.0.1"), Less),
            (Value::Time(36_000_000), text("9:00"), Greater),
            (Value::Time(36_000_000), text("10:00:00.5"), Less),
            (Value::Time(36_000_000), text("10:00:00.000"), Equal),
            (Value::Time(36_000_000), text("24:00:00"), Less),
        ] {
            let order = compare_by_type(&left, &right);
            assert_eq!(order, Some(Some(expected)), "{left:?} and {right:?}");
            let order = compare_by_type(&right, &left);
            assert_eq!(
                order,
                Some(Some(expected.reverse())),
                "{right:?} and {left:?}"
            );
        }
        for (left, right) in [
            (Value::Date(day), text("yesterday")),
            (Value::Decimal(1), text("cheap")),
            (Value::Decimal(1), text("")),
            (Value::Time(1), text("not a time")),
            (Value::money("USD", 1, 0), Value::money("BRL", 1, 0)),
        ] {
            assert_eq!(
                compare_by_type(&left, &right),
                Some(None),
                "{left:?} and {right:?}"
            );
        }
        for (left, right) in [
            (Value::Integer(9), text("50")),
            (text("a"), text("b")),
            (Value::Boolean(true), text("true")),
            (Value::Null, Value::Date(day)),
        ] {
            assert_eq!(
                compare_by_type(&left, &right),
                None,
                "{left:?} and {right:?}"
            );
        }
    }

    #[test]
    fn a_number_next_to_a_moment_has_the_unit_of_its_size() {
        let now = Value::TimestampMs(1_797_992_857_367);
        for (number, before) in [
            (1_797_992_857, true),
            (1_797_992_858, false),
            (946_634_400, true),
            (1_797_992_857_366, true),
            (1_797_992_857_368, false),
            (1_797_992_857_366_000_000, true),
            (1_797_992_857_368_000_000, false),
        ] {
            for number in [
                Value::Integer(number),
                Value::UnsignedInteger(number as u64),
            ] {
                let order = compare_by_type(&number, &now).flatten();
                assert_eq!(order == Some(Ordering::Less), before, "{number:?}");
            }
        }
        // A column of milliseconds that holds seconds agrees with seconds.
        assert_eq!(
            compare_by_type(
                &Value::TimestampMs(1_748_736_000),
                &Value::Integer(1_750_000_000)
            ),
            Some(Some(Ordering::Less))
        );
        // A small number next to a date is a day.
        for (number, order) in [(20_239, Ordering::Less), (1_748_736_001, Ordering::Greater)] {
            assert_eq!(
                compare_by_type(&Value::Integer(number), &Value::Date(20_240)),
                Some(Some(order))
            );
        }
    }

    #[test]
    fn text_is_read_as_the_type_of_the_column() {
        for (text, target, expected) in [
            (
                "2025-06-01",
                DataType::Timestamp,
                Value::Timestamp(1_748_736_000),
            ),
            (
                "2025-06-01 00:00:00.25",
                DataType::Timestamp,
                Value::TimestampMs(1_748_736_000_250),
            ),
            (
                "2025-06-01",
                DataType::TimestampMs,
                Value::TimestampMs(1_748_736_000_000),
            ),
            ("2025-06-01T00:00:00Z", DataType::Date, Value::Date(20_240)),
            (
                "2025-06-01T12:00:00Z",
                DataType::Date,
                Value::TimestampMs(1_748_779_200_000),
            ),
            (" 50 ", DataType::Integer, Value::Integer(50)),
            ("5.5", DataType::Integer, Value::DecimalText("5.5".into())),
            (
                "0.00001",
                DataType::Decimal,
                Value::DecimalText("0.00001".into()),
            ),
        ] {
            assert_eq!(
                text_as_type(text, target),
                Some(expected),
                "{text} as {target}"
            );
            assert!(
                !is_unreadable(&Value::text(text), target),
                "{text} as {target}"
            );
        }
        for (text, target) in [
            ("yesterday", DataType::Timestamp),
            ("20250601", DataType::Date),
            ("many", DataType::Integer),
            ("NaN", DataType::Float),
            ("50", DataType::Money),
            ("noon", DataType::Time),
            ("", DataType::Time),
            ("25:00:00", DataType::Time),
            ("10:00.5", DataType::Time),
            ("10:00:00.1234", DataType::Time),
        ] {
            assert!(
                is_unreadable(&Value::text(text), target),
                "{text} as {target}"
            );
        }
        assert!(!is_unreadable(&Value::text("10:00:00.5"), DataType::Time));
        assert!(!is_unreadable(&Value::text("anything"), DataType::Text));
    }

    /// The text of two values of each type, and text that is none of them. Not
    /// every type refuses text. `None`: no text is a value of the type.
    fn samples(target: DataType) -> Option<([&'static str; 2], Option<&'static str>)> {
        Some(match target {
            DataType::Integer | DataType::BigInt => (["9", "10"], Some("many")),
            DataType::UnsignedInteger => (["9", "10"], Some("many")),
            DataType::Float => (["9.5", "10"], Some("many")),
            DataType::Decimal | DataType::DecimalText => (["9.50", "10"], Some("many")),
            DataType::Money => (["USD 9", "USD 10"], Some("9")),
            DataType::Date => (["2025-06-01", "2025-06-02"], Some("today")),
            DataType::Time => (["09:00:00", "10:30:00"], None),
            DataType::Timestamp | DataType::TimestampMs => (
                ["2025-06-01T00:00:00Z", "2025-06-02T00:00:00Z"],
                Some("today"),
            ),
            DataType::Duration => (["9", "10"], Some("long")),
            DataType::Temperature => (["9 C", "10 C"], Some("warm")),
            DataType::Cron => (["0 6 * * 1", "0 6 * * 2"], Some("every Monday")),
            DataType::Semver => (["1.9.0", "1.10.0"], Some("new")),
            DataType::Phone => (["+5511999990001", "+5511999990002"], Some("home")),
            DataType::Port => (["80", "443"], Some("http")),
            DataType::Ipv4 | DataType::IpAddr => (["10.0.0.9", "10.0.0.10"], Some("here")),
            DataType::Ipv6 => (["2001:db8::9", "2001:db8::a"], Some("here")),
            DataType::Cidr | DataType::Subnet => (["10.1.0.0/16", "10.2.0.0/16"], Some("here")),
            DataType::Latitude | DataType::Longitude => (["9.5", "10.5"], Some("here")),
            DataType::Boolean => (["false", "true"], Some("perhaps")),
            DataType::Uuid => (
                [
                    "00000000-0000-4000-8000-000000000001",
                    "00000000-0000-4000-8000-000000000002",
                ],
                Some("first"),
            ),
            DataType::Blob => (["a", "b"], None),
            DataType::Color => (["#00ff00", "#ff0000"], Some("red")),
            DataType::ColorAlpha => (["#00ff0080", "#ff000080"], Some("red")),
            DataType::PageRef => (["9", "page:10"], Some("first")),
            DataType::Vector => (["[1, 2]", "[1, 3]"], Some("near")),
            DataType::Json => (["{\"a\": 1}", "{\"a\": 2}"], Some("a")),
            DataType::Email => (["a@x.com", "b@x.com"], None),
            DataType::Url => (["https://a.com", "https://b.com"], None),
            DataType::MacAddr => (["aa:bb:cc:dd:ee:01", "aa:bb:cc:dd:ee:02"], None),
            DataType::GeoPoint => (["9.5,1", "10.5,1"], None),
            DataType::Country2 => (["br", "US"], None),
            DataType::Country3 => (["BRA", "USA"], None),
            DataType::Lang2 => (["en", "pt"], None),
            DataType::Lang5 => (["en-US", "pt-BR"], None),
            DataType::Currency | DataType::AssetCode => (["BRL", "USD"], None),
            DataType::RowRef | DataType::VectorRef | DataType::DocRef => (["t#9", "t#10"], None),
            DataType::Text
            | DataType::NodeRef
            | DataType::EdgeRef
            | DataType::TableRef
            | DataType::KeyRef => (["a:9", "b:1"], None),
            DataType::Array
            | DataType::Password
            | DataType::Enum
            | DataType::Secret
            | DataType::Unknown
            | DataType::Nullable
            | DataType::TextZstd
            | DataType::BlobZstd => return None,
        })
    }

    /// `=` found no row and `<>` selected all of them for each type without a
    /// rule, so that a `DELETE` emptied the table (B-402, B-804).
    #[test]
    fn every_type_has_a_rule_for_text() {
        let stored = |text: &str, target: DataType| {
            let text = text.strip_prefix("page:").unwrap_or(text);
            match target {
                DataType::Json => crate::coerce::cast_text_to_sql_json(text),
                _ => crate::coerce::coerce(text, target, None),
            }
            .unwrap_or_else(|error| panic!("{text} as {target}: {error}"))
        };
        let mut types = 0;
        for target in (0..=u8::MAX).filter_map(DataType::from_byte) {
            types += 1;
            let Some((texts, other)) = samples(target) else {
                let unreadable = matches!(target, DataType::Array | DataType::Password);
                assert_eq!(
                    is_unreadable(&Value::text("a"), target),
                    unreadable,
                    "{target}"
                );
                continue;
            };
            let values = texts.map(|text| stored(text, target));
            assert_ne!(values[0], values[1], "{target}");
            // A range over an index, new or stored by an older version, finds
            // the rows that the comparison finds.
            let [low, high] = [&values[0], &values[1]].map(value_to_canonical_key);
            if let (Some(low), Some(high), Some(Some(order))) =
                (low, high, compare_by_type(&values[0], &values[1]))
            {
                assert_eq!(order, low.cmp(&high), "{target}, order of the index");
            }
            for (value, own) in values.iter().zip(0..2) {
                for (text, position) in texts.iter().zip(0..2) {
                    let what = format!("{value:?} and '{text}'");
                    assert!(!is_unreadable(&Value::text(*text), target), "{what}");
                    let is_equal = Some(Some(Ordering::Equal));
                    match text_rule(target) {
                        TextRule::Value | TextRule::OneSpelling => {
                            let read = text_as_type(text, target).expect(&what);
                            let order = compare_by_type(value, &read)
                                .or_else(|| Some(partial_compare_values(value, &read)));
                            // Types with one spelling compare as that text.
                            let is_same = order == is_equal || *value == read;
                            assert_eq!(is_same, own == position, "{what}, read");
                        }
                        TextRule::Text | TextRule::Before | TextRule::NoColumn => {
                            assert_eq!(text_as_type(text, target), None, "{what}");
                        }
                    }
                    // The caller compares plain numbers and booleans itself, and
                    // the types that hold text.
                    if let Some(order) = compare_by_type(value, &Value::text(*text)) {
                        assert_eq!(order == Some(Ordering::Equal), own == position, "{what}");
                    }
                }
            }
            if let Some(other) = other {
                assert!(is_unreadable(&Value::text(other), target), "{target}");
                let order = compare_by_type(&values[0], &Value::text(other));
                assert!(matches!(order, None | Some(None)), "{target}: {order:?}");
            }
        }
        assert_eq!(types, 57);
    }

    #[test]
    fn a_list_is_read_as_the_type_of_the_column() {
        use Ordering::Equal;
        let list = |numbers: &[i64]| {
            Value::Array(
                numbers
                    .iter()
                    .map(|number| Value::Integer(*number))
                    .collect(),
            )
        };
        let json = |text: &str| Value::Json(text.as_bytes().to_vec());
        let vector = Value::Vector(vec![1.0, 2.0]);
        for (stored, other, order) in [
            (vector.clone(), list(&[1, 2]), Some(Equal)),
            (vector.clone(), list(&[1, 3]), None),
            (vector.clone(), json("[1,2]"), Some(Equal)),
            (vector.clone(), json("{}"), None),
            (vector.clone(), Value::text("[1.0,2]"), Some(Equal)),
            (vector.clone(), Value::Integer(1), None),
            (json("[1,2]"), list(&[1, 2]), Some(Equal)),
            (json("{\"a\":1}"), Value::text("{ \"a\" : 1 }"), Some(Equal)),
        ] {
            assert_eq!(compare_by_type(&stored, &other), Some(order), "{other:?}");
            assert_eq!(compare_by_type(&other, &stored), Some(order), "{other:?}");
        }
        for (literal, target, refused) in [
            (list(&[1, 2]), DataType::Vector, false),
            (Value::Array(vec![Value::text("a")]), DataType::Vector, true),
            (json("{}"), DataType::Vector, true),
            (Value::Integer(1), DataType::Vector, true),
            (list(&[1, 2]), DataType::Json, false),
            (vector, DataType::Json, true),
            (json("[1]"), DataType::Array, true),
            (list(&[1]), DataType::Array, false),
        ] {
            assert_eq!(is_unreadable(&literal, target), refused, "{literal:?}");
        }
    }

    #[test]
    fn references_and_schedules_compare_by_their_values() {
        use Ordering::*;
        let rule =
            |text: &str| Value::Cron(crate::CronSchedule::parse(text, "UTC").unwrap().into());
        let row = |id| Value::RowRef("t".into(), id);
        let password = |hash: &str| Value::Password(hash.into());
        for (left, right, order) in [
            (Value::PageRef(9), Value::PageRef(10), Some(Less)),
            (Value::PageRef(9), Value::Integer(9), Some(Equal)),
            (Value::PageRef(9), Value::text("page:9"), Some(Equal)),
            (row(9), row(10), Some(Less)),
            // The zone of the row counts, unless the text names one.
            (
                rule("0 6 * * 1 [America/New_York]"),
                Value::text("0 6 * * 1"),
                Some(Equal),
            ),
            (
                rule("0 6 * * 1 [America/New_York]"),
                Value::text("0 6 * * 1 [UTC]"),
                Some(Less),
            ),
            (password("a"), password("a"), Some(Equal)),
            (password("a"), password("b"), None),
            (password("a"), Value::text("***"), None),
        ] {
            assert_eq!(compare_by_type(&left, &right), Some(order), "{right:?}");
        }
        // A join of two such columns finds the same number on both sides.
        for (value, target) in [
            (Value::PageRef(443), DataType::PageRef),
            (Value::Port(443), DataType::Port),
            (Value::Latitude(443_000_000), DataType::Latitude),
        ] {
            for other in [Value::Integer(443), Value::text("443")] {
                assert_eq!(
                    shared_number(&value, target),
                    shared_number(&other, target),
                    "{other:?} and {target}"
                );
            }
        }
    }

    #[test]
    fn a_number_is_read_as_the_type_of_the_column() {
        for (number, target, expected) in [
            (Value::Integer(7), DataType::BigInt, Value::BigInt(7)),
            (Value::Integer(7), DataType::Float, Value::Float(7.0)),
            (Value::Integer(7), DataType::Decimal, Value::Decimal(70_000)),
            (Value::Float(7.0), DataType::Integer, Value::Integer(7)),
            (Value::Integer(443), DataType::Port, Value::Port(443)),
            (Value::Integer(7), DataType::Text, Value::text("7")),
        ] {
            assert_eq!(number_as_type(&number, target), Some(expected), "{target}");
            assert!(!is_unreadable(&number, target), "{target}");
        }
        for target in [
            DataType::Money,
            DataType::Uuid,
            DataType::Ipv4,
            DataType::Semver,
        ] {
            assert!(is_unreadable(&Value::Integer(7), target), "{target}");
        }
        // A price without a currency has no place among prices.
        assert_eq!(
            compare_by_type(&Value::money("USD", 5, 0), &Value::Integer(7)),
            Some(None)
        );
    }

    #[test]
    fn a_number_literal_finds_the_moments_of_its_unit() {
        let day_1960 = -315_619_200_000; // 1960-01-01, in milliseconds
        let day_1985 = 473_385_600_000;
        let day_2000 = 946_684_800_000;
        for (column, literal, order) in [
            (day_1985, 1_748_736_000_000, Ordering::Less),
            (day_1960, 473_385_600_000, Ordering::Less),
            (day_2000, 999_999_999_000, Ordering::Less),
            (1_748_736_000_000, 10_000_000_000_000, Ordering::Less),
            (day_1960, -315_619_200_000, Ordering::Equal),
            (day_1960, -315_619_200, Ordering::Equal),
            (day_1985, 473_385_600, Ordering::Equal),
            (253_402_300_799_000, 253_402_300_799_000, Ordering::Equal),
            (9_000, 9_000, Ordering::Equal),
            (10_000, 9_000, Ordering::Greater),
        ] {
            let bound = number_as_moment(literal, DataType::TimestampMs).expect("a value");
            assert_eq!(
                compare_by_type(&Value::TimestampMs(column), &bound),
                Some(Some(order)),
                "{column} and {literal}"
            );
        }
        // Next to a TIMESTAMP a number is always seconds.
        assert_eq!(
            number_as_moment(1_748_736_000, DataType::Timestamp),
            Some(Value::Timestamp(1_748_736_000))
        );
    }

    #[test]
    fn equal_values_of_different_types_share_a_number() {
        use DataType::*;
        let day = Value::Date(20_240);
        let second = Value::Timestamp(1_748_736_000);
        let millisecond = Value::TimestampMs(1_748_736_000_000);
        for (left, right, target) in [
            (Value::Integer(7), Value::Decimal(70_000), Decimal),
            (
                Value::Float(7.0),
                Value::DecimalText("7.00".into()),
                DecimalText,
            ),
            (Value::Integer(7), Value::text("7"), Integer),
            (Value::Decimal(75_000), Value::text("7.50"), Decimal),
            (day.clone(), second.clone(), Date),
            (day.clone(), millisecond.clone(), TimestampMs),
            (second, millisecond.clone(), TimestampMs),
            (day, Value::text("2025-06-01"), Date),
            (Value::Integer(1_748_736_000), millisecond, TimestampMs),
        ] {
            let shared = shared_number(&left, target);
            assert!(shared.is_some(), "{left:?}");
            assert_eq!(shared, shared_number(&right, target), "{left:?}, {right:?}");
        }
        assert_eq!(shared_number(&Value::text("many"), Integer), None);
    }

    #[test]
    fn nan_partial_compare_falls_back_to_total_tag_order() {
        assert_eq!(
            partial_compare_values(&Value::Float(f64::NAN), &Value::Float(1.0)),
            None
        );
        assert_eq!(
            total_compare_values(&Value::Float(f64::NAN), &Value::Float(1.0)),
            Ordering::Equal
        );
        assert_eq!(
            partial_compare_values(&Value::Json(vec![]), &Value::Json(vec![])),
            None
        );
    }
}
