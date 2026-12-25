//! Canonical native scalar traversal with optional and fallible host adapters.
//! This preserves legacy evaluation rules; it is distinct from the typed evaluator.
use super::super::evaluator::EvalError;
use reddb_rql::ast::{BinOp, CompareOp, Expr, FieldRef, UnaryOp};
use reddb_types::Value;

/// A host binds the source record and retains secret policy, scalar effects,
/// catalog/context access and value-function dispatch. Special CONFIG/KV/reference
/// calls receive raw arguments; their evaluated defaults must use the supplied
/// callback so nesting limits and lazy evaluation remain in the same walk.
pub trait RuntimeExpressionHost {
    fn secret_query_input(&self, value: Value) -> Option<Value>;
    fn resolve_field(&self, field: &FieldRef) -> Option<Value>;
    fn evaluate_special_function(
        &self,
        name: &str,
        arguments: &[Expr],
        evaluate: &dyn Fn(&Expr) -> Option<Value>,
    ) -> Option<Value>;
    fn evaluate_function(&self, name: &str, arguments: &[Value]) -> Option<Value>;
}

/// Fallible traversal for hosts whose scalar resolution performs storage I/O.
/// A missing value remains distinct from an operating error, including in lazy
/// defaults, CASE, boolean branches and function arguments.
pub trait FallibleRuntimeExpressionHost {
    type Error;
    fn secret_query_input(&self, value: Value) -> Result<Option<Value>, Self::Error>;
    fn resolve_field(&self, field: &FieldRef) -> Result<Option<Value>, Self::Error>;
    fn evaluate_special_function(
        &self,
        name: &str,
        arguments: &[Expr],
        evaluate: &dyn Fn(&Expr) -> Result<Option<Value>, Self::Error>,
    ) -> Result<Option<Value>, Self::Error>;
    fn evaluate_function(
        &self,
        name: &str,
        arguments: &[Value],
    ) -> Result<Option<Value>, Self::Error>;
    /// The answer when the result of `operation` doesn't fit into its type.
    fn numeric_overflow(&self, operation: &str) -> Result<Option<Value>, Self::Error>;
}

struct OptionalExpressionHost<'a, H>(&'a H);
impl<H: RuntimeExpressionHost> FallibleRuntimeExpressionHost for OptionalExpressionHost<'_, H> {
    type Error = std::convert::Infallible;
    fn secret_query_input(&self, value: Value) -> Result<Option<Value>, Self::Error> {
        Ok(self.0.secret_query_input(value))
    }
    fn resolve_field(&self, field: &FieldRef) -> Result<Option<Value>, Self::Error> {
        Ok(self.0.resolve_field(field))
    }
    fn evaluate_special_function(
        &self,
        name: &str,
        arguments: &[Expr],
        evaluate: &dyn Fn(&Expr) -> Result<Option<Value>, Self::Error>,
    ) -> Result<Option<Value>, Self::Error> {
        Ok(self
            .0
            .evaluate_special_function(name, arguments, &|expression| match evaluate(expression) {
                Ok(value) => value,
                Err(never) => match never {},
            }))
    }
    fn evaluate_function(
        &self,
        name: &str,
        arguments: &[Value],
    ) -> Result<Option<Value>, Self::Error> {
        Ok(self.0.evaluate_function(name, arguments))
    }
    fn numeric_overflow(&self, _operation: &str) -> Result<Option<Value>, Self::Error> {
        Ok(None)
    }
}

pub fn evaluate_runtime_expr_with_host<H: RuntimeExpressionHost>(
    host: &H,
    expression: &Expr,
) -> Option<Value> {
    match try_evaluate_runtime_expr_with_host(&OptionalExpressionHost(host), expression) {
        Ok(value) => value,
        Err(never) => match never {},
    }
}

pub fn try_evaluate_runtime_expr_with_host<H: FallibleRuntimeExpressionHost>(
    host: &H,
    expression: &Expr,
) -> Result<Option<Value>, H::Error> {
    evaluate_runtime_expr_at_depth(host, expression, 0)
}

fn evaluate_runtime_expr_at_depth<H: FallibleRuntimeExpressionHost>(
    host: &H,
    expr: &Expr,
    depth: u32,
) -> Result<Option<Value>, H::Error> {
    if depth > reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        return Ok(None);
    }
    macro_rules! resolved {
        ($value:expr) => {
            match $value {
                Some(value) => value,
                None => return Ok(None),
            }
        };
    }
    let evaluate = |expression: &Expr| evaluate_runtime_expr_at_depth(host, expression, depth + 1);
    match expr {
        Expr::Literal { value, .. } => host.secret_query_input(value.clone()),
        Expr::Column { field, .. } => {
            let value = resolved!(host.resolve_field(field)?);
            host.secret_query_input(value)
        }
        Expr::Parameter { .. } => Ok(None),
        Expr::UnaryOp { op, operand, .. } => {
            let value = resolved!(evaluate(operand)?);
            match op {
                UnaryOp::Neg => {
                    negate_value(&value).or_else(|NumericOverflow| host.numeric_overflow("Neg"))
                }
                UnaryOp::Not => Ok(match value {
                    Value::Boolean(value) => Some(Value::Boolean(!value)),
                    _ => None,
                }),
            }
        }
        Expr::BinaryOp { op, lhs, rhs, .. } => {
            let left = resolved!(evaluate(lhs)?);
            if *op == BinOp::Eq {
                if let Some(array) = rhs.any_array_operand() {
                    let array = resolved!(evaluate(array)?);
                    let result = super::values::equal_any(&left, &array, |left, right| {
                        compare_values(host, left, right, CompareOp::Eq)
                    })?;
                    return Ok(Some(result.map_or(Value::Null, Value::Boolean)));
                }
            }
            if matches!((op, &left), (BinOp::And, Value::Boolean(false))) {
                return Ok(Some(Value::Boolean(false)));
            }
            if matches!((op, &left), (BinOp::Or, Value::Boolean(true))) {
                return Ok(Some(Value::Boolean(true)));
            }
            let right = resolved!(evaluate(rhs)?);
            match op {
                BinOp::And | BinOp::Or => Ok(match (left, right) {
                    (Value::Boolean(left), Value::Boolean(right)) => {
                        Some(Value::Boolean(if *op == BinOp::And {
                            left && right
                        } else {
                            left || right
                        }))
                    }
                    _ => None,
                }),
                _ => apply_binop(host, *op, left, right),
            }
        }
        Expr::Cast { inner, target, .. } => {
            let value = resolved!(evaluate(inner)?);
            cast(host, &value, *target)
        }
        Expr::FunctionCall { name, args, .. } => {
            let upper = name.to_uppercase();
            if matches!(
                upper.as_str(),
                "CONFIG" | "KV" | "__SECRET_REF" | "__KV_REF"
            ) {
                return host.evaluate_special_function(&upper, args, &evaluate);
            }
            // Aggregate and window arguments are lowered to projections, which
            // keep arithmetic and CAST as calls with these names.
            if let (Some(op), [lhs, rhs]) = (lowered_arithmetic(&upper), args.as_slice()) {
                let left = evaluate(lhs)?.unwrap_or(Value::Null);
                let right = evaluate(rhs)?.unwrap_or(Value::Null);
                return Ok(Some(
                    calculate(host, op, left, right)?.unwrap_or(Value::Null),
                ));
            }
            if let Some((inner, target)) = lowered_cast(&upper, args) {
                return match evaluate(inner)? {
                    None | Some(Value::Null) => Ok(Some(Value::Null)),
                    Some(value) => cast(host, &value, target),
                };
            }
            let mut values = Vec::with_capacity(args.len());
            for argument in args {
                values.push(evaluate(argument)?.unwrap_or(Value::Null));
            }
            host.evaluate_function(&upper, &values)
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (condition, value) in branches {
                if matches!(evaluate(condition)?, Some(Value::Boolean(true))) {
                    return evaluate(value);
                }
            }
            match else_ {
                Some(expression) => evaluate(expression),
                None => Ok(Some(Value::Null)),
            }
        }
        Expr::IsNull {
            operand, negated, ..
        } => {
            let value = evaluate(operand)?;
            let is_null = matches!(value, None | Some(Value::Null));
            Ok(Some(Value::Boolean(if *negated {
                !is_null
            } else {
                is_null
            })))
        }
        Expr::InList {
            target,
            values,
            negated,
            ..
        } => {
            let target = resolved!(evaluate(target)?);
            if target.is_null() && !values.is_empty() {
                return Ok(Some(Value::Null));
            }
            let mut saw_null = false;
            for value in values {
                if let Some(candidate) = evaluate(value)? {
                    if candidate.is_null() {
                        saw_null = true;
                    } else if compare_values(host, &target, &candidate, CompareOp::Eq)? {
                        return Ok(Some(Value::Boolean(!negated)));
                    }
                }
            }
            Ok(Some(if saw_null {
                Value::Null
            } else {
                Value::Boolean(*negated)
            }))
        }
        Expr::Between {
            target,
            low,
            high,
            negated,
            ..
        } => {
            let target = resolved!(evaluate(target)?);
            let low = resolved!(evaluate(low)?);
            let high = resolved!(evaluate(high)?);
            let in_range = compare_values(host, &target, &low, CompareOp::Ge)?
                && compare_values(host, &target, &high, CompareOp::Le)?;
            Ok(Some(Value::Boolean(if *negated {
                !in_range
            } else {
                in_range
            })))
        }
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => Ok(None),
    }
}

pub(super) fn lowered_arithmetic(name: &str) -> Option<BinOp> {
    match name {
        "ADD" => Some(BinOp::Add),
        "SUB" => Some(BinOp::Sub),
        "MUL" => Some(BinOp::Mul),
        "MOD" => Some(BinOp::Mod),
        _ => None,
    }
}

/// `CAST(inner AS type)` is lowered to `CAST(inner, TYPE:type)`.
fn lowered_cast<'a>(name: &str, args: &'a [Expr]) -> Option<(&'a Expr, reddb_types::DataType)> {
    let ("CAST", [inner, Expr::Column { field, .. }]) = (name, args) else {
        return None;
    };
    let FieldRef::TableColumn { table, column } = field else {
        return None;
    };
    let target = column
        .strip_prefix("TYPE:")
        .filter(|_| table.is_empty())
        .and_then(reddb_types::DataType::from_sql_name)?;
    Some((inner, target))
}

/// Whether `expression` only calculates with values and columns, so that it can
/// be evaluated twice.
pub fn only_calculates(expression: &Expr) -> bool {
    match expression {
        Expr::Literal { .. } | Expr::Column { .. } => true,
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => only_calculates(operand),
        Expr::BinaryOp { lhs, rhs, .. } => only_calculates(lhs) && only_calculates(rhs),
        Expr::Cast { inner, .. } => only_calculates(inner),
        Expr::FunctionCall { name, args, .. } => {
            let name = name.to_uppercase();
            match lowered_cast(&name, args) {
                Some((inner, _)) => only_calculates(inner),
                None => {
                    lowered_arithmetic(&name).is_some()
                        && args.len() == 2
                        && args.iter().all(only_calculates)
                }
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            branches
                .iter()
                .all(|(condition, value)| only_calculates(condition) && only_calculates(value))
                && else_.as_deref().is_none_or(only_calculates)
        }
        _ => false,
    }
}

fn compare_values<H: FallibleRuntimeExpressionHost>(
    host: &H,
    left: &Value,
    right: &Value,
    op: CompareOp,
) -> Result<bool, H::Error> {
    let mut left = std::borrow::Cow::Borrowed(left);
    let mut right = std::borrow::Cow::Borrowed(right);
    for _ in 0..=reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        if !matches!(left.as_ref(), Value::Secret(_)) && !matches!(right.as_ref(), Value::Secret(_))
        {
            return Ok(super::values::compare_runtime_values(
                &left, &right, op, &Some,
            ));
        }
        let Some(value) = host.secret_query_input(left.into_owned())? else {
            return Ok(false);
        };
        left = std::borrow::Cow::Owned(value);
        let Some(value) = host.secret_query_input(right.into_owned())? else {
            return Ok(false);
        };
        right = std::borrow::Cow::Owned(value);
    }
    Ok(false)
}

/// The result of a calculation doesn't fit into its type.
#[derive(Debug, PartialEq)]
pub(crate) struct NumericOverflow;

fn negate_value(v: &Value) -> Result<Option<Value>, NumericOverflow> {
    Ok(Some(match v {
        Value::Integer(n) => Value::Integer(n.checked_neg().ok_or(NumericOverflow)?),
        Value::BigInt(n) => Value::BigInt(n.checked_neg().ok_or(NumericOverflow)?),
        Value::Float(f) => Value::Float(-f),
        _ => return Ok(None),
    }))
}

fn calculate<H: FallibleRuntimeExpressionHost>(
    host: &H,
    op: BinOp,
    a: Value,
    b: Value,
) -> Result<Option<Value>, H::Error> {
    arith(op, a, b).or_else(|NumericOverflow| host.numeric_overflow(&format!("{op:?}")))
}

fn cast<H: FallibleRuntimeExpressionHost>(
    host: &H,
    value: &Value,
    target: reddb_types::DataType,
) -> Result<Option<Value>, H::Error> {
    runtime_cast(value, target)
        .map(Some)
        .or_else(|NumericOverflow| host.numeric_overflow(&format!("CAST to {target}")))
}

fn apply_binop<H: FallibleRuntimeExpressionHost>(
    host: &H,
    op: BinOp,
    a: Value,
    b: Value,
) -> Result<Option<Value>, H::Error> {
    let distinct = op == BinOp::IsDistinctFrom;
    if op.is_distinctness_comparison() && (a.is_null() || b.is_null()) {
        let both_null = a.is_null() && b.is_null();
        return Ok(Some(Value::Boolean(both_null != distinct)));
    }
    let comparison = match op {
        BinOp::Eq | BinOp::IsDistinctFrom | BinOp::IsNotDistinctFrom => Some(CompareOp::Eq),
        BinOp::Ne => Some(CompareOp::Ne),
        BinOp::Lt => Some(CompareOp::Lt),
        BinOp::Le => Some(CompareOp::Le),
        BinOp::Gt => Some(CompareOp::Gt),
        BinOp::Ge => Some(CompareOp::Ge),
        _ => None,
    };
    if let Some(comparison) = comparison {
        return Ok(Some(Value::Boolean(
            compare_values(host, &a, &b, comparison)? != distinct,
        )));
    }
    Ok(match op {
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            return calculate(host, op, a, b)
        }
        BinOp::Concat if a.is_null() || b.is_null() => Some(Value::Null),
        BinOp::Concat => Some(Value::text(format!("{}{}", a.plain_text(), b.plain_text()))),
        _ => None,
    })
}

/// `Ok(None)` when there is no result: an operand is no number, or the divisor
/// is zero.
pub(super) fn arith(op: BinOp, a: Value, b: Value) -> Result<Option<Value>, NumericOverflow> {
    if let Some(value) = timestamp_ms_arith(op, &a, &b) {
        return Ok(Some(value));
    }
    if op == BinOp::Div {
        match super::super::evaluator::divide_signed_integers(&a, &b) {
            Some(Err(EvalError::ArithmeticOverflow { .. })) => return Err(NumericOverflow),
            Some(result) => return Ok(result.ok()),
            None => {}
        }
    } else if let (Some(left), Some(right)) = (value_as_integer(&a), value_as_integer(&b)) {
        return integer_arith(op, &a, &b, left, right);
    }

    let (Some(left), Some(right)) = (value_as_f64(&a), value_as_f64(&b)) else {
        return Ok(None);
    };
    let out = match op {
        BinOp::Add => left + right,
        BinOp::Sub => left - right,
        BinOp::Mul => left * right,
        BinOp::Div | BinOp::Mod if right == 0.0 => return Ok(None),
        BinOp::Div => left / right,
        BinOp::Mod => left % right,
        _ => return Ok(None),
    };
    if out.is_infinite() && left.is_finite() && right.is_finite() {
        return Err(NumericOverflow);
    }
    Ok(Some(Value::Float(out)))
}

/// Exact: `f64` loses digits above 2^53. A result above the `i64` range needs an
/// unsigned operand, otherwise it doesn't fit.
fn integer_arith(
    op: BinOp,
    a: &Value,
    b: &Value,
    left: i128,
    right: i128,
) -> Result<Option<Value>, NumericOverflow> {
    let out = match op {
        BinOp::Add => left.checked_add(right),
        BinOp::Sub => left.checked_sub(right),
        BinOp::Mul => left.checked_mul(right),
        BinOp::Mod if right == 0 => return Ok(None),
        BinOp::Mod => left.checked_rem(right),
        _ => return Ok(None),
    }
    .ok_or(NumericOverflow)?;
    if let Ok(out) = i64::try_from(out) {
        return Ok(Some(Value::Integer(out)));
    }
    let unsigned = |value: &Value| matches!(value, Value::UnsignedInteger(_));
    match u64::try_from(out) {
        Ok(out) if unsigned(a) || unsigned(b) => Ok(Some(Value::UnsignedInteger(out))),
        _ => Err(NumericOverflow),
    }
}

fn timestamp_ms_arith(op: BinOp, a: &Value, b: &Value) -> Option<Value> {
    match (op, a, b) {
        (BinOp::Add, Value::TimestampMs(ts), rhs) => Some(Value::TimestampMs(
            ts.checked_add(duration_ms_operand(rhs)?)?,
        )),
        (BinOp::Add, lhs, Value::TimestampMs(ts)) => Some(Value::TimestampMs(
            ts.checked_add(duration_ms_operand(lhs)?)?,
        )),
        (BinOp::Sub, Value::TimestampMs(ts), rhs) => Some(Value::TimestampMs(
            ts.checked_sub(duration_ms_operand(rhs)?)?,
        )),
        _ => None,
    }
}

fn duration_ms_operand(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(value) | Value::BigInt(value) | Value::Duration(value) => Some(*value),
        Value::UnsignedInteger(value) => i64::try_from(*value).ok(),
        _ => None,
    }
}

fn value_as_integer(value: &Value) -> Option<i128> {
    match value {
        Value::Integer(n) | Value::BigInt(n) => Some(i128::from(*n)),
        Value::UnsignedInteger(n) => Some(i128::from(*n)),
        Value::Text(text) => text.parse::<i64>().ok().map(i128::from),
        _ => None,
    }
}

fn value_as_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Integer(n) | Value::BigInt(n) => Some(*n as f64),
        Value::UnsignedInteger(n) => Some(*n as f64),
        Value::Float(f) => Some(*f),
        Value::Decimal(d) => Some(reddb_types::types::decimal_to_f64(*d)),
        Value::Text(text) => text.parse::<f64>().ok(),
        _ => None,
    }
}

/// `CAST`. Text that is no number, and other values without a form in the target
/// type, give `NULL`.
pub(crate) fn runtime_cast(
    src: &Value,
    target: reddb_types::DataType,
) -> Result<Value, NumericOverflow> {
    use reddb_types::types::{f64_to_i64, DataType as DT};
    Ok(match (src, target) {
        (Value::Null, _) => Value::Null,
        (Value::Json(_), DT::Json) => src.clone(),
        (Value::Text(text), DT::Json) => {
            reddb_types::coerce::cast_text_to_sql_json(text).unwrap_or(Value::Null)
        }
        // The display form of a text has quotes.
        (Value::Text(_), DT::Text) => src.clone(),
        (v, DT::Text) => Value::text(
            reddb_types::coerce::sql_timestamp_text(v).unwrap_or_else(|| v.display_string()),
        ),
        (Value::Integer(n), DT::Float) => Value::Float(*n as f64),
        (Value::Integer(n), DT::BigInt) => Value::BigInt(*n),
        (Value::Integer(n), DT::UnsignedInteger) if *n >= 0 => Value::UnsignedInteger(*n as u64),
        (Value::UnsignedInteger(n), DT::Integer) if *n <= i64::MAX as u64 => {
            Value::Integer(*n as i64)
        }
        (Value::UnsignedInteger(n), DT::Float) => Value::Float(*n as f64),
        (Value::Float(f), DT::Integer) => Value::Integer(f64_to_i64(*f).ok_or(NumericOverflow)?),
        (Value::Float(f), DT::BigInt) => Value::BigInt(f64_to_i64(*f).ok_or(NumericOverflow)?),
        (Value::Float(f), DT::UnsignedInteger) if *f >= 0.0 => {
            if *f >= u64::MAX as f64 {
                return Err(NumericOverflow);
            }
            Value::UnsignedInteger(*f as u64)
        }
        (Value::Boolean(b), DT::Integer) => Value::Integer(if *b { 1 } else { 0 }),
        (Value::Integer(n), DT::Boolean) => Value::Boolean(*n != 0),
        (Value::Text(s), t) => match reddb_types::coerce::coerce(s, t, None) {
            Ok(v) => v,
            Err(_) => Value::Null,
        },
        (v, t) => match reddb_types::coerce::coerce(&v.display_string(), t, None) {
            Ok(v) => v,
            Err(_) => Value::Null,
        },
    })
}
