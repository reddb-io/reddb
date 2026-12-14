//! Scalar operations on one-dimensional SQL arrays.

use crate::conditional::common_expression_type;
use crate::{DataType, Value};

pub const ARRAY_CONSTRUCTOR: &str = "__SQL_ARRAY";
pub const ARRAY_CAST: &str = "__SQL_ARRAY_CAST";
pub const ARRAY_SUBSCRIPT: &str = "__SQL_ARRAY_SUBSCRIPT";

pub fn is_array_function(name: &str) -> bool {
    [
        ARRAY_CONSTRUCTOR,
        ARRAY_CAST,
        ARRAY_SUBSCRIPT,
        "CARDINALITY",
        "ARRAY_LENGTH",
    ]
    .iter()
    .any(|function| name.eq_ignore_ascii_case(function))
}

pub fn evaluate_array_function(name: &str, arguments: &[Value]) -> Result<Value, &'static str> {
    let function = name.to_ascii_uppercase();
    match (function.as_str(), arguments) {
        (ARRAY_CONSTRUCTOR, [Value::Null, elements @ ..]) => {
            let target = common_expression_type(elements.iter().map(Value::data_type)).ok_or(
                if elements.is_empty() {
                    "cannot determine type of empty array"
                } else {
                    "array elements have incompatible types"
                },
            )?;
            coerce_elements(elements, target)
        }
        (ARRAY_CONSTRUCTOR, [target, elements @ ..]) => {
            coerce_elements(elements, element_type(target)?)
        }
        (ARRAY_CAST, [_, Value::Null]) | ("CARDINALITY", [Value::Null]) => Ok(Value::Null),
        (ARRAY_CAST, [target, Value::Array(elements)]) => {
            coerce_elements(elements, element_type(target)?)
        }
        (
            ARRAY_SUBSCRIPT,
            [Value::Array(elements), Value::Integer(index) | Value::BigInt(index)],
        ) => Ok(index
            .checked_sub(1)
            .and_then(|index| usize::try_from(index).ok())
            .and_then(|index| elements.get(index).cloned())
            .unwrap_or(Value::Null)),
        (ARRAY_SUBSCRIPT, [Value::Null, _] | [_, Value::Null]) => Ok(Value::Null),
        ("CARDINALITY", [Value::Array(elements)]) => array_size(elements),
        ("ARRAY_LENGTH", [Value::Array(elements), Value::Integer(1)]) if !elements.is_empty() => {
            array_size(elements)
        }
        ("ARRAY_LENGTH", [Value::Array(_) | Value::Null, Value::Integer(_) | Value::Null]) => {
            Ok(Value::Null)
        }
        _ => Err("array function requires an array argument"),
    }
}

fn array_size(elements: &[Value]) -> Result<Value, &'static str> {
    i64::try_from(elements.len())
        .map(Value::Integer)
        .map_err(|_| "array size overflow")
}

fn element_type(value: &Value) -> Result<DataType, &'static str> {
    if let Value::Integer(code) = value {
        if let Some(target) = u8::try_from(*code).ok().and_then(DataType::from_byte) {
            return Ok(target);
        }
    }
    Err("invalid array cast type")
}

fn coerce_elements(elements: &[Value], target: DataType) -> Result<Value, &'static str> {
    if elements
        .iter()
        .any(|element| matches!(element, Value::Array(_)))
    {
        return Err("multidimensional arrays are unsupported");
    }
    elements
        .iter()
        .map(|value| {
            if value.is_null() || value.data_type() == target {
                Ok(value.clone())
            } else {
                crate::coerce::coerce_via_catalog(value, value.data_type(), target, None)
                    .map_err(|_| "array element cast failed")
            }
        })
        .collect::<Result<_, _>>()
        .map(Value::Array)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constructor_coerces_elements_and_preserves_nulls() {
        let elements = [
            Value::Null,
            Value::Integer(1),
            Value::BigInt(2),
            Value::Null,
        ];
        assert_eq!(
            evaluate_array_function(ARRAY_CONSTRUCTOR, &elements),
            Ok(Value::Array(vec![
                Value::BigInt(1),
                Value::BigInt(2),
                Value::Null
            ]))
        );
        assert_eq!(
            evaluate_array_function(
                ARRAY_CONSTRUCTOR,
                &[Value::Null, Value::Boolean(true), Value::Integer(1)]
            ),
            Err("array elements have incompatible types")
        );
    }

    #[test]
    fn cardinality_distinguishes_null_and_empty_arrays() {
        assert_eq!(
            evaluate_array_function("cardinality", &[Value::Null]),
            Ok(Value::Null)
        );
        assert_eq!(
            evaluate_array_function("cardinality", &[Value::Array(vec![])]),
            Ok(Value::Integer(0))
        );
    }
}
