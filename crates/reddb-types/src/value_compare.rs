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

/// Whether a column of this type compares with text by reading the text as a
/// value of the type.
fn reads_text(target: DataType) -> bool {
    matches!(
        target,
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
    )
}

/// Read text as an INSERT into a column of this type would. Where the type
/// would round or refuse a number or a moment, the result keeps it exact:
/// `5.5` next to an INTEGER, noon next to a DATE.
///
/// Text without a time zone is UTC, and a date alone is its midnight.
pub fn text_as_type(text: &str, target: DataType) -> Option<Value> {
    if !reads_text(target) {
        return None;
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
        DataType::Integer
        | DataType::UnsignedInteger
        | DataType::BigInt
        | DataType::Decimal
        | DataType::Port
        | DataType::Latitude
        | DataType::Longitude => read(target).or_else(|| read(DataType::DecimalText)),
        _ => read(target),
    }
}

/// Whether a comparison of a column of this type with this text has no answer.
pub fn is_unreadable_text(text: &str, target: DataType) -> bool {
    // `10:00:00.5` is no TIME, but its text sorts among the others.
    target != DataType::Time && reads_text(target) && text_as_type(text, target).is_none()
}

const DAY_MS: i64 = 86_400_000;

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
            DataType::Integer | DataType::UnsignedInteger | DataType::BigInt | DataType::Float
        )
    {
        return None;
    }
    match text_as_type(text, target) {
        Some(parsed) => Some(
            compare_typed(typed, &parsed).unwrap_or_else(|| partial_compare_values(typed, &parsed)),
        ),
        None if target == DataType::Time => None,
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
        _ => return compare_moments(left, right).or_else(|| compare_numbers(left, right)),
    };
    Some(Some(order))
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

/// Nanoseconds since 1970 of a moment, or of a number next to one.
///
/// A number has no unit. Next to a TIMESTAMP it is seconds. Next to the others
/// its size tells the unit, as it did while both were compared as text:
/// `created_at > NOW()` works with seconds, milliseconds and nanoseconds.
fn nanoseconds(value: &Value, other: &Value) -> Option<i128> {
    const SECOND: i128 = 1_000_000_000;
    let number = match value {
        Value::Timestamp(seconds) => return Some(i128::from(*seconds) * SECOND),
        Value::TimestampMs(ms) => return Some(i128::from(*ms) * 1_000_000),
        Value::Date(days) => return Some(i128::from(*days) * 86_400 * SECOND),
        Value::Integer(number) | Value::BigInt(number) => i128::from(*number),
        Value::UnsignedInteger(number) => i128::from(*number),
        _ => return None,
    };
    let unit = match (other, number.unsigned_abs()) {
        (Value::Timestamp(_), _) => SECOND,
        (Value::Date(_), 0..=9_999_999) => 86_400 * SECOND,
        // Seconds stored in a column of milliseconds, next to seconds.
        (Value::TimestampMs(ms), 0..=99_999_999_999) if ms.unsigned_abs() < 10_000_000_000 => {
            1_000_000
        }
        (_, 0..=99_999_999_999) => SECOND,
        (_, 0..=99_999_999_999_999) => 1_000_000,
        (_, 0..=99_999_999_999_999_999) => 1_000,
        _ => 1,
    };
    Some(number * unit)
}

fn compare_numbers(left: &Value, right: &Value) -> Option<Option<Ordering>> {
    let text = |value: &Value| match value {
        Value::Port(number) => Some(number.to_string()),
        Value::Latitude(micro) | Value::Longitude(micro) => {
            Some(format_scaled_i64(i64::from(*micro), 6))
        }
        other => numeric_value_text(other),
    };
    Some(compare_decimal_text(&text(left)?, &text(right)?))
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
            (Value::Time(36_000_000), text("10:00:00.5")),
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
            assert!(!is_unreadable_text(text, target), "{text} as {target}");
        }
        for (text, target) in [
            ("yesterday", DataType::Timestamp),
            ("20250601", DataType::Date),
            ("many", DataType::Integer),
            ("NaN", DataType::Float),
            ("50", DataType::Money),
        ] {
            assert!(is_unreadable_text(text, target), "{text} as {target}");
        }
        assert!(!is_unreadable_text("10:00:00.5", DataType::Time));
        assert!(!is_unreadable_text("anything", DataType::Text));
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
