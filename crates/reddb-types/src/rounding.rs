//! `ROUND(value, places)`, and `ROUND`, `FLOOR` and `CEIL` of a `DECIMAL`.
//!
//! The typed evaluator and both older dispatchers call this module, so a
//! projection, `WHERE`, `ORDER BY` and an aggregate give the same result.
//! Halves round away from zero. `DECIMAL` and whole numbers stay exact. A
//! `FLOAT` rounds the decimal number it is shown as: `ROUND(1.005, 2)` is
//! 1.01, although the stored binary number is slightly less than 1.005.

use crate::types::{Value, DECIMAL_SCALE};

const OUT_OF_RANGE: &str = "ROUND: the result is out of range";

/// `None` leaves the call to the caller: another function, or a call with one
/// argument that is not a `DECIMAL`.
pub fn evaluate(name: &str, args: &[Value]) -> Option<Result<Value, &'static str>> {
    let round = name.eq_ignore_ascii_case("ROUND");
    let floor = name.eq_ignore_ascii_case("FLOOR");
    if !round && !floor && !name.eq_ignore_ascii_case("CEIL") {
        return None;
    }
    match args {
        [] => None,
        [value @ (Value::Decimal(_) | Value::DecimalText(_))] => Some(if round {
            round_to(value, 0)
        } else {
            whole_decimal(value, floor)
        }),
        [_] => None,
        [value, places] if round => Some(round_with_places(value, places)),
        _ if round => Some(Err("ROUND takes one or two arguments")),
        _ => Some(Err("FLOOR and CEIL take one argument")),
    }
}

fn round_with_places(value: &Value, places: &Value) -> Result<Value, &'static str> {
    if value.is_null() || places.is_null() {
        return Ok(Value::Null);
    }
    round_to(value, whole_places(places)?)
}

fn whole_places(places: &Value) -> Result<i64, &'static str> {
    match places {
        Value::Integer(places) | Value::BigInt(places) => Ok(*places),
        Value::UnsignedInteger(places) => Ok(i64::try_from(*places).unwrap_or(i64::MAX)),
        // A client may send the parameter 2 as 2.0. The cast saturates.
        Value::Float(places) if places.is_finite() && places.fract() == 0.0 => Ok(*places as i64),
        Value::Decimal(scaled) if scaled % 10_i64.pow(u32::from(DECIMAL_SCALE)) == 0 => {
            Ok(scaled / 10_i64.pow(u32::from(DECIMAL_SCALE)))
        }
        _ => Err("ROUND: the second argument must be a whole number"),
    }
}

fn round_to(value: &Value, places: i64) -> Result<Value, &'static str> {
    // No supported number has a digit this far from the decimal point.
    let places = places.clamp(-1_000, 1_000);
    match value {
        Value::Integer(n) => round_whole(i128::from(*n), places).map(Value::Integer),
        Value::BigInt(n) => round_whole(i128::from(*n), places).map(Value::BigInt),
        Value::UnsignedInteger(n) => {
            round_whole(i128::from(*n), places).map(Value::UnsignedInteger)
        }
        Value::Decimal(scaled) => {
            round_whole(i128::from(*scaled), places - i64::from(DECIMAL_SCALE)).map(Value::Decimal)
        }
        Value::DecimalText(text) => round_decimal_text(text, places),
        Value::Float(x) => round_float(*x, places).map(Value::Float),
        _ => Err("ROUND: the first argument must be a number"),
    }
}

/// `n` without its last `drop` digits; a half rounds away from zero.
fn drop_digits(n: i128, drop: i64) -> i128 {
    let Some(unit) = power_of_ten(drop) else {
        return 0;
    };
    let (kept, rest) = (n / unit, n % unit);
    if rest != 0 && rest.unsigned_abs() >= unit.unsigned_abs().div_ceil(2) {
        kept + n.signum()
    } else {
        kept
    }
}

fn power_of_ten(exponent: i64) -> Option<i128> {
    10_i128.checked_pow(u32::try_from(exponent).ok()?)
}

/// Round `n` at a digit left of its last one. `places` is zero or more when
/// `n` has no such digit to round.
fn round_whole<T: TryFrom<i128>>(n: i128, places: i64) -> Result<T, &'static str> {
    let rounded = if places >= 0 {
        n
    } else {
        match (drop_digits(n, -places), power_of_ten(-places)) {
            (0, _) | (_, None) => 0,
            (kept, Some(unit)) => kept.checked_mul(unit).ok_or(OUT_OF_RANGE)?,
        }
    };
    T::try_from(rounded).map_err(|_| OUT_OF_RANGE)
}

fn round_float(x: f64, places: i64) -> Result<f64, &'static str> {
    if !x.is_finite() {
        return Err("ROUND: the first argument is NaN or infinite");
    }
    // The shortest digits that identify the number, at most 17: "-2.345e0".
    let text = format!("{x:e}");
    let (mantissa, exponent) = text.split_once('e').unwrap_or((&text, "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits: i128 = format!("{whole}{fraction}").parse().unwrap_or(0);
    let scale = fraction.len() as i64 - exponent.parse::<i64>().unwrap_or(0);
    if scale <= places {
        return Ok(x);
    }
    let rounded = drop_digits(digits, scale - places);
    // Parsing gives the closest FLOAT, which a multiplication may miss.
    match format!("{rounded}e{}", -places).parse::<f64>() {
        Ok(result) if result.is_finite() => Ok(result),
        _ => Err(OUT_OF_RANGE),
    }
}

/// The digits of an exact decimal without its point, and how many of them
/// follow the point.
fn decimal_text_digits(text: &str) -> Result<(i128, i64), &'static str> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    format!("{whole}{fraction}")
        .parse()
        .map(|digits| (digits, fraction.len() as i64))
        .map_err(|_| "this decimal number cannot be rounded exactly")
}

fn round_decimal_text(text: &str, places: i64) -> Result<Value, &'static str> {
    let (digits, scale) = decimal_text_digits(text)?;
    if scale <= places {
        return Ok(Value::DecimalText(text.to_owned()));
    }
    let kept = drop_digits(digits, scale - places);
    if places <= 0 {
        let unit = if kept == 0 {
            Some(0)
        } else {
            power_of_ten(-places)
        };
        let whole = unit.and_then(|unit| kept.checked_mul(unit));
        return Ok(Value::DecimalText(whole.ok_or(OUT_OF_RANGE)?.to_string()));
    }
    let sign = if kept < 0 { "-" } else { "" };
    let digits = format!(
        "{:0>width$}",
        kept.unsigned_abs(),
        width = places as usize + 1
    );
    let (whole, fraction) = digits.split_at(digits.len() - places as usize);
    Ok(Value::DecimalText(format!("{sign}{whole}.{fraction}")))
}

/// `FLOOR` or `CEIL` of an exact decimal.
fn whole_decimal(value: &Value, floor: bool) -> Result<Value, &'static str> {
    let whole = |digits: i128, unit: i128| {
        if floor {
            digits.div_euclid(unit)
        } else {
            -(-digits).div_euclid(unit)
        }
    };
    match value {
        Value::Decimal(scaled) => {
            let unit = 10_i128.pow(u32::from(DECIMAL_SCALE));
            i64::try_from(whole(i128::from(*scaled), unit) * unit)
                .map(Value::Decimal)
                .map_err(|_| "FLOOR or CEIL: the result is out of range")
        }
        Value::DecimalText(text) => {
            let (digits, scale) = decimal_text_digits(text)?;
            // More decimals than 38 leave no digit before the point.
            let unit = power_of_ten(scale).unwrap_or(i128::MAX);
            Ok(Value::DecimalText(whole(digits, unit).to_string()))
        }
        _ => Err("FLOOR and CEIL need a number"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Value::{BigInt, Decimal, Float, Integer, Null, UnsignedInteger};

    fn round(value: Value, places: Value) -> Result<Value, &'static str> {
        evaluate("ROUND", &[value, places]).expect("ROUND with two arguments")
    }

    fn exact(text: &str) -> Value {
        Value::DecimalText(text.into())
    }

    #[test]
    fn rounds_each_number_type_at_the_given_place() {
        for (value, places, expected) in [
            (Float(2.345), 2, Float(2.35)),
            (Float(-2.345), 2, Float(-2.35)),
            (Float(1.005), 2, Float(1.01)),
            (Float(2.344_999), 2, Float(2.34)),
            (Float(0.1 + 0.2), 2, Float(0.3)),
            (Float(1234.5), -2, Float(1200.0)),
            (Float(1250.0), -2, Float(1300.0)),
            (Float(2.5), 0, Float(3.0)),
            (Float(2.345), 20, Float(2.345)),
            (Float(0.004), 2, Float(0.0)),
            (Float(1e300), 2, Float(1e300)),
            (Float(5e-324), 2, Float(0.0)),
            (Float(7.0), -400, Float(0.0)),
            (Integer(1234), -2, Integer(1200)),
            (Integer(1250), -2, Integer(1300)),
            (Integer(-1250), -2, Integer(-1300)),
            (Integer(1234), 2, Integer(1234)),
            (Integer(49), -2, Integer(0)),
            (Integer(50), -2, Integer(100)),
            (Integer(i64::MAX), -50, Integer(0)),
            (Integer(i64::MAX), i64::MIN, Integer(0)),
            (BigInt(1234), -2, BigInt(1200)),
            (UnsignedInteger(1250), -2, UnsignedInteger(1300)),
            (Decimal(23_450), 2, Decimal(23_500)),
            (Decimal(23_449), 2, Decimal(23_400)),
            (Decimal(-23_450), 2, Decimal(-23_500)),
            (Decimal(23_456), 4, Decimal(23_456)),
            (Decimal(23_456), 9, Decimal(23_456)),
            (Decimal(12_345_000), -2, Decimal(12_000_000)),
            (
                exact("922337203685477580.7050"),
                2,
                exact("922337203685477580.71"),
            ),
            (exact("-0.005"), 2, exact("-0.01")),
            (exact("0.05"), 3, exact("0.05")),
            (exact("1250.5"), -2, exact("1300")),
        ] {
            assert_eq!(
                round(value.clone(), Integer(places)),
                Ok(expected),
                "ROUND({value:?}, {places})"
            );
        }
    }

    #[test]
    fn a_float_never_becomes_negative_zero() {
        let Ok(Float(zero)) = round(Float(-0.004), Integer(2)) else {
            panic!("expected a FLOAT");
        };
        assert!(zero == 0.0 && zero.is_sign_positive());
    }

    #[test]
    fn null_stays_null_and_the_places_must_be_a_whole_number() {
        assert_eq!(round(Null, Integer(2)), Ok(Null));
        assert_eq!(round(Float(2.345), Null), Ok(Null));
        for places in [Float(2.0), BigInt(2), UnsignedInteger(2), Decimal(20_000)] {
            assert_eq!(round(Float(2.345), places), Ok(Float(2.35)));
        }
        for places in [
            Float(1.5),
            Float(f64::NAN),
            Decimal(15_000),
            Value::text("2"),
        ] {
            assert_eq!(
                round(Float(2.345), places),
                Err("ROUND: the second argument must be a whole number")
            );
        }
    }

    #[test]
    fn refuses_what_it_cannot_round() {
        for (value, places) in [
            (Integer(i64::MAX), -1),
            (Integer(i64::MAX), -19),
            (Decimal(i64::MAX), 3),
            (Float(f64::MAX), -308),
        ] {
            let result = round(value.clone(), Integer(places));
            assert_eq!(result, Err(OUT_OF_RANGE), "ROUND({value:?}, {places})");
        }
        assert!(round(Value::text("2.345"), Integer(2)).is_err());
        assert!(round(Float(f64::INFINITY), Integer(2)).is_err());
        assert!(
            evaluate("ROUND", &[Integer(1), Integer(2), Integer(3)]).is_some_and(|r| r.is_err())
        );
        assert!(evaluate("FLOOR", &[Float(2.345), Integer(2)]).is_some_and(|r| r.is_err()));
    }

    #[test]
    fn one_argument_changes_only_decimals() {
        for (name, value, expected) in [
            ("ROUND", Decimal(23_450), Decimal(20_000)),
            ("round", Decimal(-25_000), Decimal(-30_000)),
            ("FLOOR", Decimal(-23_450), Decimal(-30_000)),
            ("CEIL", Decimal(-23_450), Decimal(-20_000)),
            ("FLOOR", Decimal(23_450), Decimal(20_000)),
            ("CEIL", Decimal(23_450), Decimal(30_000)),
            ("CEIL", Decimal(20_000), Decimal(20_000)),
            ("ROUND", exact("1.5"), exact("2")),
            ("FLOOR", exact("-1.5"), exact("-2")),
            ("CEIL", exact("-1.5"), exact("-1")),
        ] {
            let result = evaluate(name, std::slice::from_ref(&value));
            assert_eq!(result, Some(Ok(expected)), "{name}({value:?})");
        }
        for value in [Float(2.5), Integer(3), Null, Value::text("2.5")] {
            assert_eq!(evaluate("ROUND", &[value]), None);
        }
        assert_eq!(evaluate("SQRT", &[Decimal(20_000)]), None);
    }
}
