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
    fn document_source(
        &self,
    ) -> Option<crate::query::runtime::field_resolution::DocumentSource<'_>> {
        None
    }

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
    fn document_source(
        &self,
    ) -> Option<crate::query::runtime::field_resolution::DocumentSource<'_>> {
        None
    }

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
    /// Called when something can't be evaluated although none of its inputs is
    /// NULL: a wrong type, an overflow, a failed CAST. Without an error it has
    /// no value. A condition must return one: there "no value" would count as
    /// "not true", and NOT around it would accept the row. `by_value` is false
    /// when no other stored value could help.
    fn unevaluated(
        &self,
        _by_value: bool,
        _what: std::fmt::Arguments<'_>,
    ) -> Result<Option<Value>, Self::Error> {
        Ok(None)
    }
}

struct OptionalExpressionHost<'a, H>(&'a H);
impl<H: RuntimeExpressionHost> FallibleRuntimeExpressionHost for OptionalExpressionHost<'_, H> {
    type Error = std::convert::Infallible;
    fn document_source(
        &self,
    ) -> Option<crate::query::runtime::field_resolution::DocumentSource<'_>> {
        self.0.document_source()
    }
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
    evaluate_runtime_expr_at_depth(host, expression, 0, false)
}

fn evaluate_runtime_expr_at_depth<H: FallibleRuntimeExpressionHost>(
    host: &H,
    expr: &Expr,
    depth: u32,
    document_input: bool,
) -> Result<Option<Value>, H::Error> {
    if depth > reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        return host.unevaluated(false, format_args!("the expression is nested too deeply"));
    }
    macro_rules! resolved {
        ($value:expr) => {
            match $value {
                Some(value) => value,
                None => return Ok(None),
            }
        };
    }
    let evaluate = |expression: &Expr| {
        evaluate_runtime_expr_at_depth(host, expression, depth + 1, document_input)
    };
    match expr {
        Expr::Literal { value, .. } => host.secret_query_input(value.clone()),
        Expr::Column { field, .. } => {
            let value = resolved!(host.resolve_field(field)?);
            let value = resolved!(host.secret_query_input(value)?);
            if document_input {
                if let Some(source) = host.document_source() {
                    return Ok(Some(super::sql_json::document_input(source, field, value)));
                }
            }
            Ok(Some(value))
        }
        Expr::Parameter { .. } => host.unevaluated(false, format_args!("a parameter has no value")),
        Expr::UnaryOp { op, operand, .. } => {
            let value = resolved!(evaluate(operand)?);
            let result = match (op, &value) {
                (UnaryOp::Neg, value) => {
                    negate_value(value).or_else(|NumericOverflow| host.numeric_overflow("Neg"))?
                }
                (UnaryOp::Not, Value::Boolean(value)) => Some(Value::Boolean(!value)),
                (UnaryOp::Not, Value::Null) if super::filter::contains_json_function(operand) => {
                    Some(Value::Null)
                }
                (UnaryOp::Not, _) => None,
            };
            if result.is_some() || value.is_null() {
                return Ok(result);
            }
            host.unevaluated(true, format_args!("{op:?} of {:?}", value.data_type()))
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
            let types = (left.data_type(), right.data_type());
            let has_null = left.is_null() || right.is_null();
            if has_null
                && matches!(
                    op,
                    BinOp::Eq
                        | BinOp::Ne
                        | BinOp::Lt
                        | BinOp::Le
                        | BinOp::Gt
                        | BinOp::Ge
                        | BinOp::And
                        | BinOp::Or
                )
                && super::filter::contains_json_function(expr)
            {
                return Ok(Some(match (op, right) {
                    (BinOp::And, Value::Boolean(false)) => Value::Boolean(false),
                    (BinOp::Or, Value::Boolean(true)) => Value::Boolean(true),
                    _ => Value::Null,
                }));
            }
            let result = match op {
                BinOp::And | BinOp::Or => match (left, right) {
                    (Value::Boolean(left), Value::Boolean(right)) => {
                        Some(Value::Boolean(if *op == BinOp::And {
                            left && right
                        } else {
                            left || right
                        }))
                    }
                    _ => None,
                },
                _ => apply_binop(host, *op, left, right)?,
            };
            if result.is_some() || has_null {
                return Ok(result);
            }
            host.unevaluated(
                true,
                format_args!("{op:?} of {:?} and {:?}", types.0, types.1),
            )
        }
        Expr::Cast { inner, target, .. } => {
            let value = resolved!(evaluate(inner)?);
            cast_or_unevaluated(host, &value, *target)
        }
        Expr::FunctionCall { name, args, .. } => {
            if let Some((arg, path)) = super::sql_json::normalized_document_field(expr) {
                let value = evaluate(arg)?.unwrap_or(Value::Null);
                if !value.is_null()
                    && matches!(
                        path,
                        "kind"
                            | "collection"
                            | "tenant"
                            | "created_at"
                            | "updated_at"
                            | "rkind"
                            | "rcollection"
                            | "rtenant"
                            | "rcreated_at"
                            | "rupdated_at"
                            | "rid"
                            | "row_id"
                            | "entity_id"
                            | "red_collection"
                            | "red_kind"
                    )
                {
                    if let Some(body) = host.document_source().and_then(|s| s.record.get("body")) {
                        if super::field_resolution::resolve_runtime_document_path_from_value(
                            body,
                            &[path.to_owned()],
                        )
                        .is_none()
                        {
                            return Ok(Some(Value::Null));
                        }
                    }
                }
                return Ok(Some(value));
            }
            let upper = name.to_uppercase();
            if matches!(
                upper.as_str(),
                "CONFIG" | "KV" | "__SECRET_REF" | "__KV_REF"
            ) {
                return match host.evaluate_special_function(&upper, args, &evaluate)? {
                    None => host.unevaluated(true, format_args!("{upper} with these arguments")),
                    value => Ok(value),
                };
            }
            // Aggregate and window arguments are lowered to projections, which
            // keep arithmetic and CAST as calls with these names.
            if let (Some(op), [lhs, rhs]) = (lowered_arithmetic(&upper), args.as_slice()) {
                let left = evaluate(lhs)?.unwrap_or(Value::Null);
                let right = evaluate(rhs)?.unwrap_or(Value::Null);
                let types = (left.data_type(), right.data_type());
                let has_null = left.is_null() || right.is_null();
                let mut result = calculate(host, op, left, right)?;
                if result.is_none() && !has_null {
                    result = host.unevaluated(
                        true,
                        format_args!("{op:?} of {:?} and {:?}", types.0, types.1),
                    )?;
                }
                return Ok(result.or(Some(Value::Null)));
            }
            if let Some((inner, target)) = lowered_cast(&upper, args) {
                return match evaluate(inner)? {
                    None | Some(Value::Null) => Ok(Some(Value::Null)),
                    Some(value) => cast_or_unevaluated(host, &value, target),
                };
            }
            if upper == "COALESCE" && super::filter::contains_json_function(expr) {
                for argument in args {
                    if let Some(value) = evaluate(argument)? {
                        if !value.is_null() {
                            return Ok(Some(value));
                        }
                    }
                }
                return Ok(Some(Value::Null));
            }
            let as_document = document_input || super::sql_json::takes_document_input(&upper);
            let inputs = super::sql_json::function_inputs(
                &upper,
                args,
                host.document_source(),
                depth + 1,
                |arg, arg_depth| {
                    evaluate_runtime_expr_at_depth(host, arg, arg_depth, as_document)
                        .map(|v| v.unwrap_or(Value::Null))
                },
            )?;
            if let Some(kind) = inputs.document_type {
                return Ok(Some(kind));
            }
            let values = inputs.values;
            let types: Vec<_> = values.iter().map(Value::data_type).collect();
            // Before the call, because some of these change something.
            if reddb_rql::known_functions::has_wrong_argument(&upper, &types) {
                host.unevaluated(true, format_args!("{upper} of {types:?}"))?;
            }
            let value = host.evaluate_function(&upper, &values)?;
            let failed = match &value {
                None => true,
                Some(Value::Null) => {
                    !reddb_rql::known_functions::may_be_null(&upper)
                        || null_is_a_wrong_type(&upper, &values, &types)
                }
                Some(_) => false,
            };
            if !failed || values.iter().any(Value::is_null) {
                return Ok(value);
            }
            Ok(host
                .unevaluated(true, format_args!("{upper} of {types:?}"))?
                .or(value))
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
            if (target.is_null() || low.is_null() || high.is_null())
                && super::filter::contains_json_function(expr)
            {
                let (bound, outside) = if low.is_null() {
                    (&high, CompareOp::Gt)
                } else {
                    (&low, CompareOp::Lt)
                };
                if !target.is_null()
                    && !bound.is_null()
                    && compare_values(host, &target, bound, outside)?
                {
                    return Ok(Some(Value::Boolean(*negated)));
                }
                return Ok(Some(Value::Null));
            }
            let in_range = compare_values(host, &target, &low, CompareOp::Ge)?
                && compare_values(host, &target, &high, CompareOp::Le)?;
            Ok(Some(Value::Boolean(if *negated {
                !in_range
            } else {
                in_range
            })))
        }
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => host.unevaluated(
            false,
            format_args!("a subquery or a window function in this place"),
        ),
    }
}

/// A failed CAST gives NULL, where that isn't an error.
fn cast_or_unevaluated<H: FallibleRuntimeExpressionHost>(
    host: &H,
    value: &Value,
    target: reddb_types::DataType,
) -> Result<Option<Value>, H::Error> {
    let result = cast(host, value, target)?;
    if value.is_null() || result != Some(Value::Null) {
        return Ok(result);
    }
    let failed = host.unevaluated(
        true,
        format_args!("CAST of {:?} to {target:?}", value.data_type()),
    )?;
    Ok(failed.or(result))
}

/// Whether some stored value could make `expression` work. A constant of a
/// wrong type never does.
pub fn constants_can_fit(expression: &Expr) -> bool {
    use crate::query::evaluator::{evaluate, EvalError};
    let mut fit = true;
    crate::query::parameters::visit_expr(expression, &mut |part| {
        fit &= match part {
            Expr::FunctionCall { name, args, .. } => {
                constant_arguments_can_fit(&name.to_ascii_uppercase(), args)
            }
            Expr::Cast { inner, .. } if matches!(**inner, Expr::Literal { .. }) => !matches!(
                evaluate(part, &|_: &FieldRef| None::<Value>),
                Err(EvalError::CastFailed { .. })
            ),
            _ => true,
        };
    });
    fit
}

fn constant_arguments_can_fit(name: &str, arguments: &[Expr]) -> bool {
    use reddb_types::DataType;
    let constants: Vec<Option<DataType>> = arguments
        .iter()
        .map(|argument| match argument {
            Expr::Literal { value, .. } if !value.is_null() => Some(value.data_type()),
            _ => None,
        })
        .collect();
    let any_or = |anything: DataType| -> Vec<DataType> {
        constants
            .iter()
            .map(|constant| constant.unwrap_or(anything))
            .collect()
    };
    if reddb_rql::known_functions::has_wrong_argument(name, &any_or(DataType::Nullable)) {
        return false;
    }
    let mut overloads = reddb_types::function_catalog::FUNCTION_CATALOG
        .iter()
        .filter(|entry| {
            entry.name == name && (entry.variadic || entry.arg_types.len() == constants.len())
        })
        .peekable();
    overloads.peek().is_none()
        || overloads.any(|entry| {
            let types: Vec<DataType> = if entry.variadic {
                constants
                    .iter()
                    .enumerate()
                    .map(|(i, constant)| {
                        constant.unwrap_or(entry.arg_types[i.min(entry.arg_types.len() - 1)])
                    })
                    .collect()
            } else {
                constants
                    .iter()
                    .zip(entry.arg_types)
                    .map(|(constant, taken)| constant.unwrap_or(*taken))
                    .collect()
            };
            takes(name, &types)
        })
}

/// Whether the function has a form for these types. `Unknown` in the catalog
/// stands for every type.
fn takes(name: &str, types: &[reddb_types::DataType]) -> bool {
    use reddb_types::DataType::Unknown;
    reddb_types::function_catalog::FUNCTION_CATALOG
        .iter()
        .filter(|entry| entry.name == name)
        .any(|entry| {
            let types: Vec<_> = types
                .iter()
                .enumerate()
                .map(|(place, given)| {
                    let place = if entry.variadic { 0 } else { place };
                    match entry.arg_types.get(place) {
                        Some(Unknown) => Unknown,
                        _ => *given,
                    }
                })
                .collect();
            reddb_types::coercion_spine::resolve_function(name, &types).is_some()
        })
}

/// Many functions return NULL for an argument of a type that they don't take,
/// and also when there is nothing to find. Only the first is a failure.
fn null_is_a_wrong_type(name: &str, arguments: &[Value], types: &[reddb_types::DataType]) -> bool {
    if matches!(name, "HLL_COUNT" | "TDIGEST_QUANTILE") {
        return !matches!(arguments.first(), Some(Value::Blob(_)));
    }
    reddb_types::function_catalog::FUNCTION_CATALOG
        .iter()
        .any(|entry| entry.name == name)
        && !takes(name, types)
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
