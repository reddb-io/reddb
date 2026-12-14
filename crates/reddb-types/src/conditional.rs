//! Type and value rules for SQL conditional expressions.

use std::cmp::Ordering;

use crate::types::{DataType, Value};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ConditionalFunction {
    NullIf,
    Greatest,
    Least,
}

impl ConditionalFunction {
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("NULLIF") {
            Some(Self::NullIf)
        } else if name.eq_ignore_ascii_case("GREATEST") {
            Some(Self::Greatest)
        } else if name.eq_ignore_ascii_case("LEAST") {
            Some(Self::Least)
        } else {
            None
        }
    }

    pub fn accepts_arity(self, count: usize) -> bool {
        match self {
            Self::NullIf => count == 2,
            Self::Greatest | Self::Least => count > 0,
        }
    }

    pub fn result_type(self, arguments: impl IntoIterator<Item = DataType>) -> Option<DataType> {
        let mut arguments = arguments.into_iter();
        let first = arguments.next()?;
        if self == Self::NullIf {
            let second = arguments.next()?;
            if arguments.next().is_some() {
                return None;
            }
            // The integer-versus-bigint equality operator accepts both types.
            // NULLIF retains the type of the first operand in that case.
            if matches!(first, DataType::Integer | DataType::BigInt)
                && matches!(second, DataType::Integer | DataType::BigInt)
            {
                return Some(first);
            }
            let result = common_type(first, second)?;
            return Some(text_if_untyped(result));
        }
        common_expression_type(std::iter::once(first).chain(arguments))
    }

    pub fn evaluate(self, arguments: &[Value]) -> Option<Value> {
        let target = self.result_type(arguments.iter().map(Value::data_type))?;
        match self {
            Self::NullIf => {
                let [first, second] = arguments else {
                    return None;
                };
                if first.is_null() {
                    return Some(Value::Null);
                }
                let first = coerce(first, target)?;
                if !second.is_null() {
                    let equal = if target == DataType::Float {
                        compare(&first, &coerce(second, target)?)?.is_eq()
                    } else {
                        compare(&first, second)?.is_eq()
                    };
                    if equal {
                        return Some(Value::Null);
                    }
                }
                Some(first)
            }
            Self::Greatest | Self::Least => {
                let mut result = Value::Null;
                for argument in arguments.iter().filter(|value| !value.is_null()) {
                    let argument = coerce(argument, target)?;
                    if result.is_null() {
                        result = argument;
                        continue;
                    }
                    let order = compare(&argument, &result)?;
                    if (self == Self::Greatest && order.is_gt())
                        || (self == Self::Least && order.is_lt())
                    {
                        result = argument;
                    }
                }
                Some(result)
            }
        }
    }
}

fn text_if_untyped(result: DataType) -> DataType {
    if result == DataType::Nullable {
        DataType::Text
    } else {
        result
    }
}

/// Resolve the common type of the arguments of a SQL conditional or array constructor.
pub fn common_expression_type(arguments: impl IntoIterator<Item = DataType>) -> Option<DataType> {
    let mut arguments = arguments.into_iter();
    let first = arguments.next()?;
    arguments.try_fold(first, common_type).map(text_if_untyped)
}

fn common_type(left: DataType, right: DataType) -> Option<DataType> {
    use DataType::*;
    match (left, right) {
        (Nullable, other) | (other, Nullable) => Some(other),
        (left, right) if left == right => Some(left),
        (Float, Integer | BigInt | Decimal | DecimalText)
        | (Integer | BigInt | Decimal | DecimalText, Float) => Some(Float),
        (Decimal | DecimalText, Integer | BigInt | Decimal | DecimalText)
        | (Integer | BigInt, Decimal | DecimalText) => Some(DecimalText),
        (Integer, BigInt) | (BigInt, Integer) => Some(BigInt),
        _ => None,
    }
}

fn coerce(value: &Value, target: DataType) -> Option<Value> {
    let source = value.data_type();
    crate::coerce::coerce_via_catalog(value, source, target, None).ok()
}

fn compare(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (
            Value::Integer(left) | Value::BigInt(left),
            Value::Integer(right) | Value::BigInt(right),
        )
        | (Value::TimestampMs(left), Value::TimestampMs(right)) => Some(left.cmp(right)),
        (Value::Time(left), Value::Time(right)) => Some(left.cmp(right)),
        (Value::Date(left), Value::Date(right)) => Some(left.cmp(right)),
        (Value::Float(left), Value::Float(right)) => Some(match (left.is_nan(), right.is_nan()) {
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            (true, true) => Ordering::Equal,
            (false, false) => left.partial_cmp(right)?,
        }),
        _ => crate::value_compare::partial_compare_values(left, right),
    }
}

#[cfg(test)]
mod tests {
    use super::{ConditionalFunction::*, DataType, Value};

    #[test]
    fn returns_the_type_selected_by_the_kind_of_comparison() {
        let integer_and_bigint = [DataType::Integer, DataType::BigInt];
        assert_eq!(
            NullIf.result_type(integer_and_bigint),
            Some(DataType::Integer)
        );
        assert_eq!(
            Greatest.result_type(integer_and_bigint),
            Some(DataType::BigInt)
        );
        assert_eq!(
            NullIf.evaluate(&[Value::Integer(1), Value::Float(2.5)]),
            Some(Value::Float(1.0))
        );
        assert_eq!(
            Least.evaluate(&[Value::BigInt(10), Value::Integer(3)]),
            Some(Value::BigInt(3))
        );
    }

    #[test]
    fn keeps_exact_numeric_comparisons_and_rejects_incompatible_arguments() {
        let large = Value::BigInt(9_007_199_254_740_993);
        let small = Value::BigInt(9_007_199_254_740_992);
        assert_eq!(
            Greatest.evaluate(&[large.clone(), Value::Null, small.clone()]),
            Some(large)
        );
        assert_eq!(NullIf.evaluate(&[small.clone(), Value::Null]), Some(small));
        assert_eq!(
            NullIf.evaluate(&[Value::Integer(1), Value::Boolean(true)]),
            None
        );
        assert_eq!(Least.evaluate(&[]), None);
    }
}
