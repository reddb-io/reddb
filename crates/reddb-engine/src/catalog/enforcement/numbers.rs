//! Whole numbers for a column of another number type.

use super::{DataType, Value};

/// `value` as a number of the type `target`. `None` if it is no whole number or
/// doesn't fit: then the way through text decides, which also has the errors.
/// The drivers send every whole number as an `Integer`, so without this each
/// value of a `BIGINT` column is written as text and read again (B-1224).
pub(super) fn whole_number(value: &Value, target: DataType) -> Option<Value> {
    let number = match value {
        Value::Integer(number) | Value::BigInt(number) => i128::from(*number),
        Value::UnsignedInteger(number) => i128::from(*number),
        _ => return None,
    };
    match target {
        DataType::Integer => i64::try_from(number).ok().map(Value::Integer),
        DataType::BigInt => i64::try_from(number).ok().map(Value::BigInt),
        DataType::UnsignedInteger => u64::try_from(number).ok().map(Value::UnsignedInteger),
        DataType::Float => Some(Value::Float(number as f64)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_types::coerce::coerce;

    #[test]
    fn a_whole_number_is_the_same_as_through_text() {
        let limits = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
        // Between two numbers that a FLOAT can hold, and next to such a place.
        let halves = [1_i64 << 53, 1 << 54, 1 << 62];
        let near = |half: i64| (-3..=3).flat_map(move |by| [half + by, -(half + by)]);
        let signed: Vec<i64> = limits
            .into_iter()
            .chain(halves.into_iter().flat_map(near))
            .collect();
        let mut values: Vec<(String, Value)> = Vec::new();
        for number in signed {
            values.push((number.to_string(), Value::Integer(number)));
            values.push((number.to_string(), Value::BigInt(number)));
        }
        for number in [0, 1, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX] {
            values.push((number.to_string(), Value::UnsignedInteger(number)));
        }
        for (text, value) in values {
            for target in [
                DataType::Integer,
                DataType::BigInt,
                DataType::UnsignedInteger,
                DataType::Float,
            ] {
                let through_text = coerce(&text, target, None).ok();
                assert_eq!(
                    whole_number(&value, target),
                    through_text,
                    "{value:?} as {target:?}"
                );
            }
        }
        assert_eq!(whole_number(&Value::Float(1.0), DataType::Integer), None);
        assert_eq!(whole_number(&Value::Integer(1), DataType::Text), None);
        assert_eq!(whole_number(&Value::Null, DataType::BigInt), None);
    }
}
