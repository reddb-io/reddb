//! Scalar expression evaluator — single owner of value-level
//! evaluation for SQL scalar `Expr` trees.
//!
//! Today scalar expression evaluation is fragmented:
//!
//! - `query::filter::Predicate::evaluate` runs comparison predicates
//!   against a single column value.
//! - `query::filter_compiled::CompiledFilter::evaluate` runs the
//!   compiled filter opcode tape over a row slot, but still defers to
//!   `Predicate::evaluate` per opcode for the actual comparison logic.
//! - Several inlined arms in `query::core` and `query::executor`
//!   compute projections, DEFAULT / CHECK expressions, RETURNING
//!   columns, COMPUTED columns, and ON CONFLICT updates by walking
//!   the AST and dispatching arithmetic / function calls inline.
//! - `query::expr_typing` knows how to type an `Expr` against a
//!   `Scope` but never produces a `Value` — it stops at `TypedExpr`.
//!
//! Operator / function / cast resolution is centralised in
//! `schema::coercion_spine`, but **value-level dispatch** is not — so
//! adding a new operator overload, a new implicit cast edge, or a
//! new built-in function requires synchronised edits across each of
//! the inline evaluators above.
//!
//! This module is the first vertical slice of the deep evaluator
//! interface tracked by `draft-53-scalar-expression-evaluator`. It
//! exposes:
//!
//! - [`Row`]: pluggable column-binding lookup so callers can wire
//!   either a planner-resolved slot vector or a flat column-name map.
//! - [`evaluate`]: the single entry point. Walks an `Expr`, resolves
//!   operators / functions / casts through `coercion_spine`, applies
//!   the implicit casts the spine asks for, and produces a `Value`.
//! - [`EvalError`]: typed diagnostic surface — every failure mode the
//!   evaluator can encounter at runtime is enumerated here so callers
//!   don't have to parse strings.
//!
//! The slice is intentionally additive: callers in `filter.rs`,
//! `filter_compiled.rs`, and `executor.rs` still own their own
//! evaluation paths. Subsequent slices migrate those callers onto
//! `evaluate` once the dispatch surface has proven out under the
//! focused test set in this module.
//!
//! ## Semantics summary
//!
//! - **NULL propagation.** Arithmetic, comparison, concat, and CAST
//!   propagate `Value::Null` — any `Null` operand short-circuits to
//!   `Null`. `AND` / `OR` follow SQL three-valued logic.
//! - **Arithmetic overflow.** Signed checked arithmetic; overflow
//!   surfaces as [`EvalError::ArithmeticOverflow`] rather than wrap
//!   or panic.
//! - **Division.** Division by zero surfaces as
//!   [`EvalError::DivisionByZero`]. Integer `/` truncates towards zero
//!   and returns an integer, as does integer `%`.
//! - **Implicit cast triggers.** When the operator catalog has no
//!   exact-type overload, the spine returns the per-operand
//!   coercions; this evaluator applies them via
//!   [`coerce::coerce_via_catalog`] before dispatch.
//! - **Unknown function rejection.** Calls that don't resolve in the
//!   built-in function catalog produce
//!   [`EvalError::UnknownFunction`]. Variadic / catalog-resolved
//!   functions still return through the same dispatch.

use std::sync::Arc;

use super::runtime::text::{regex_is_match, RegexCache};
use super::runtime::values::runtime_exact_numeric_cmp;
use reddb_rql::ast::{BinOp, Expr, FieldRef, UnaryOp};
use reddb_types::coerce::coerce_via_catalog;
use reddb_types::coercion_spine;
use reddb_types::function_catalog::FUNCTION_CATALOG;
use reddb_types::operator_catalog::OperatorEntry;
use reddb_types::{DataType, Value};

/// Pluggable row-binding lookup. The evaluator stays agnostic of
/// whether the caller has a slot vector indexed by planner-assigned
/// position, a flat `HashMap<String, Value>`, or a graph binding —
/// every consumer just provides a `Row` impl that resolves a
/// `FieldRef` to a `Value`.
pub trait Row {
    /// Resolve a column / property reference. Returns `None` when the
    /// reference is unknown (the evaluator surfaces this as
    /// [`EvalError::UnknownColumn`]) or `Some(Value::Null)` when the
    /// column exists but the row's value is null.
    fn get(&self, field: &FieldRef) -> Option<Value>;

    /// Hosts which decode stored values can report operating failures instead
    /// of treating a denied read as an unknown or NULL column.
    fn try_get(&self, field: &FieldRef) -> Result<Option<Value>, EvalError> {
        Ok(self.get(field))
    }

    fn regex_cache(&self) -> Option<&RegexCache> {
        None
    }

    fn evaluate_exists(
        &self,
        _query: &reddb_rql::ast::QueryExpr,
        _parameters: &[Value],
    ) -> Result<bool, EvalError> {
        Err(EvalError::ExistsFailed(
            "EXISTS is only supported in HAVING over a single table".into(),
        ))
    }
}

/// Trivial `Row` impl over a flat `(table, column) -> Value` closure
/// — useful for tests and for callers that only have a column-name
/// map.
impl<F> Row for F
where
    F: Fn(&FieldRef) -> Option<Value>,
{
    fn get(&self, field: &FieldRef) -> Option<Value> {
        self(field)
    }
}

/// Errors surfaced by [`evaluate`]. Every variant is a runtime
/// failure shape — type-resolution failures live in
/// `expr_typing::TypeError`, not here.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EvalError {
    /// Column / property not present in the row binding.
    #[error("unknown column: {0:?}")]
    UnknownColumn(FieldRef),
    /// Query parameter placeholders are not resolved at this layer
    /// — the bind phase substitutes a concrete value before
    /// evaluation.
    #[error("unbound query parameter: ${0}")]
    UnboundParameter(usize),
    /// Operator catalog has no overload that accepts these operand
    /// types, even after considering implicit coercions.
    #[error("operator {op:?} not defined for ({lhs:?}, {rhs:?})")]
    OperatorMismatch {
        op: BinOp,
        lhs: DataType,
        rhs: DataType,
    },
    /// Unary operator doesn't accept the operand type.
    #[error("unary {op:?} not defined for {operand:?}")]
    UnaryMismatch { op: UnaryOp, operand: DataType },
    /// Function catalog has no overload matching this call's
    /// argument types. Includes user-defined functions because
    /// today's catalog is the static built-in table only.
    #[error("unknown function: {name}({args:?})")]
    UnknownFunction { name: String, args: Vec<DataType> },
    /// Implicit cast required by the spine failed at runtime — the
    /// catalog said the conversion was legal at `Implicit` context
    /// but the value's bytes couldn't be converted (e.g. overflow on
    /// `BigInt` → `Integer`).
    #[error("implicit cast {from:?} -> {to:?} failed: {reason}")]
    ImplicitCastFailed {
        from: DataType,
        to: DataType,
        reason: String,
    },
    /// Explicit `CAST(x AS T)` failed at runtime.
    #[error("cast {from:?} -> {to:?} failed: {reason}")]
    CastFailed {
        from: DataType,
        to: DataType,
        reason: String,
    },
    /// Signed-integer overflow during arithmetic.
    #[error("arithmetic overflow in {op:?}")]
    ArithmeticOverflow { op: BinOp },
    /// `n / 0` or `n % 0`.
    #[error("division by zero")]
    DivisionByZero,
    /// Numeric scalar evaluation produced an undefined or non-finite
    /// float result (domain error, overflow, NaN, or infinity).
    #[error("invalid numeric result in {function}: {reason}")]
    InvalidNumericResult { function: String, reason: String },
    /// JSON_PARSE input was not valid JSON text.
    #[error("JSON_PARSE failed to parse JSON: {reason}")]
    JsonParseFailed { reason: String },
    #[error("invalid regular expression")]
    InvalidRegularExpression,
    #[error("{0}")]
    InvalidTextFunctionArgument(&'static str),
    #[error("{0}")]
    InvalidArrayFunctionArgument(&'static str),
    #[error("operator ~ requires text operands")]
    RegexArgumentType,
    #[error("{0}")]
    CronFailed(String),
    #[error("{0}")]
    ExistsFailed(String),
    /// Decoding an expression input would exceed the host's read allowance.
    #[error(
        "read memory limit exceeded: requires {required_bytes} bytes, limit {limit_bytes} bytes"
    )]
    ReadLimitExceeded {
        required_bytes: usize,
        limit_bytes: usize,
    },
    /// `IN (...)` against an empty value list — preserves the legacy
    /// "always false" semantic but recorded explicitly so the
    /// optimiser can fold it.
    #[error("IN list is empty")]
    EmptyInList,
}

/// Evaluate a scalar `Expr` against a row binding. Single entry
/// point for the deep evaluator interface — every recursive call
/// folds back through this function so the resolution surface stays
/// uniform.
pub fn evaluate(expr: &Expr, row: &dyn Row) -> Result<Value, EvalError> {
    evaluate_with_literal_decoder(expr, row, &|value| Ok(value.clone()))
}

/// Decode only literals reached by the typed walk. Hosts retain resource and
/// secret policy without cloning the AST or eagerly expanding unused branches.
pub fn evaluate_with_literal_decoder(
    expr: &Expr,
    row: &dyn Row,
    decode_literal: &impl Fn(&Value) -> Result<Value, EvalError>,
) -> Result<Value, EvalError> {
    match expr {
        Expr::Literal { value, .. } => decode_literal(value),
        Expr::Column { field, .. } => row
            .try_get(field)?
            .ok_or_else(|| EvalError::UnknownColumn(field.clone())),
        Expr::Parameter { index, .. } => Err(EvalError::UnboundParameter(*index)),
        Expr::UnaryOp { op, operand, .. } => eval_unary(*op, operand, row, decode_literal),
        Expr::BinaryOp { op, lhs, rhs, .. } => eval_binary(*op, lhs, rhs, row, decode_literal),
        Expr::Cast { inner, target, .. } => eval_cast(inner, *target, row, decode_literal),
        Expr::FunctionCall { name, args, .. } => eval_function(name, args, row, decode_literal),
        Expr::Case {
            branches, else_, ..
        } => eval_case(branches, else_.as_deref(), row, decode_literal),
        Expr::IsNull {
            operand, negated, ..
        } => {
            let v = evaluate_with_literal_decoder(operand, row, decode_literal)?;
            let is_null = v.is_null();
            Ok(Value::Boolean(if *negated { !is_null } else { is_null }))
        }
        Expr::InList {
            target,
            values,
            negated,
            ..
        } => eval_in_list(target, values, *negated, row, decode_literal),
        Expr::Between {
            target,
            low,
            high,
            negated,
            ..
        } => eval_between(target, low, high, *negated, row, decode_literal),
        Expr::Subquery { .. } => Err(EvalError::UnknownFunction {
            name: "SUBQUERY".to_string(),
            args: Vec::new(),
        }),
        Expr::WindowFunctionCall { name, .. } => Err(EvalError::UnknownFunction {
            name: format!("{name} OVER (...)"),
            args: Vec::new(),
        }),
    }
}

fn eval_unary(
    op: UnaryOp,
    operand: &Expr,
    row: &dyn Row,
    decode_literal: &impl Fn(&Value) -> Result<Value, EvalError>,
) -> Result<Value, EvalError> {
    let v = evaluate_with_literal_decoder(operand, row, decode_literal)?;
    if v.is_null() {
        return Ok(Value::Null);
    }
    match op {
        UnaryOp::Neg => match &v {
            Value::Integer(n) => n
                .checked_neg()
                .map(Value::Integer)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Sub }),
            Value::BigInt(n) => n
                .checked_neg()
                .map(Value::BigInt)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Sub }),
            Value::Float(n) => Ok(Value::Float(-*n)),
            Value::Decimal(n) => n
                .checked_neg()
                .map(Value::Decimal)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Sub }),
            other => Err(EvalError::UnaryMismatch {
                op,
                operand: other.data_type(),
            }),
        },
        UnaryOp::Not => match &v {
            Value::Boolean(b) => Ok(Value::Boolean(!b)),
            other => Err(EvalError::UnaryMismatch {
                op,
                operand: other.data_type(),
            }),
        },
    }
}

fn eval_binary(
    op: BinOp,
    lhs: &Expr,
    rhs: &Expr,
    row: &dyn Row,
    decode_literal: &impl Fn(&Value) -> Result<Value, EvalError>,
) -> Result<Value, EvalError> {
    // Logical ops use SQL three-valued logic so we eval both sides
    // and short-circuit on Null *after* type-checking; arithmetic /
    // comparison / concat short-circuit before dispatch.
    let l = evaluate_with_literal_decoder(lhs, row, decode_literal)?;
    if op == BinOp::Eq {
        if let Some(array) = rhs.any_array_operand() {
            let array = evaluate_with_literal_decoder(array, row, decode_literal)?;
            if !matches!(array, Value::Null | Value::Array(_)) {
                return Err(EvalError::OperatorMismatch {
                    op,
                    lhs: l.data_type(),
                    rhs: array.data_type(),
                });
            }
            let result = super::runtime::values::equal_any(&l, &array, |left, right| {
                Ok::<_, EvalError>(super::runtime::values::runtime_values_equal(left, right))
            })?;
            return Ok(result.map_or(Value::Null, Value::Boolean));
        }
    }
    let r = evaluate_with_literal_decoder(rhs, row, decode_literal)?;

    match op {
        BinOp::And => return three_valued_and(&l, &r),
        BinOp::Or => return three_valued_or(&l, &r),
        _ => {}
    }

    if l.is_null() || r.is_null() {
        if op.is_distinctness_comparison() {
            let both_null = l.is_null() && r.is_null();
            return Ok(Value::Boolean(both_null != (op == BinOp::IsDistinctFrom)));
        }
        return Ok(Value::Null);
    }

    // Compare exact numerics before promotion can round large values or
    // reject an unsigned integer outside the signed range.
    if matches!(
        op,
        BinOp::Eq
            | BinOp::Ne
            | BinOp::Lt
            | BinOp::Le
            | BinOp::Gt
            | BinOp::Ge
            | BinOp::IsDistinctFrom
            | BinOp::IsNotDistinctFrom
    ) {
        if let Some(order) = runtime_exact_numeric_cmp(&l, &r) {
            return Ok(Value::Boolean(match op {
                BinOp::Eq | BinOp::IsNotDistinctFrom => order.is_eq(),
                BinOp::Ne | BinOp::IsDistinctFrom => !order.is_eq(),
                BinOp::Lt => order.is_lt(),
                BinOp::Le => !order.is_gt(),
                BinOp::Gt => order.is_gt(),
                BinOp::Ge => !order.is_lt(),
                _ => unreachable!("integer comparison operator was admitted"),
            }));
        }
    }

    let lhs_dt = l.data_type();
    let rhs_dt = r.data_type();
    let (entry, coercions) =
        coercion_spine::resolve_binop(op, lhs_dt, rhs_dt).ok_or(EvalError::OperatorMismatch {
            op,
            lhs: lhs_dt,
            rhs: rhs_dt,
        })?;

    let l = match coercions.at(0) {
        Some(target) => apply_implicit_cast(&l, lhs_dt, target)?,
        None => l,
    };
    let r = match coercions.at(1) {
        Some(target) => apply_implicit_cast(&r, rhs_dt, target)?,
        None => r,
    };

    dispatch_binop(op, entry, l, r)
}

fn dispatch_binop(
    op: BinOp,
    entry: &OperatorEntry,
    l: Value,
    r: Value,
) -> Result<Value, EvalError> {
    match op {
        BinOp::Add => arith_add_sub_mul(op, entry.return_type, l, r),
        BinOp::Sub => arith_add_sub_mul(op, entry.return_type, l, r),
        BinOp::Mul => arith_add_sub_mul(op, entry.return_type, l, r),
        BinOp::Div => arith_div(entry, l, r),
        BinOp::Mod => arith_mod(entry, l, r),
        BinOp::Concat => match (&l, &r) {
            (Value::Text(a), Value::Text(b)) => {
                let mut s = String::with_capacity(a.len() + b.len());
                s.push_str(a);
                s.push_str(b);
                Ok(Value::Text(Arc::from(s)))
            }
            _ => Err(EvalError::OperatorMismatch {
                op,
                lhs: l.data_type(),
                rhs: r.data_type(),
            }),
        },
        BinOp::Eq | BinOp::IsNotDistinctFrom => Ok(Value::Boolean(values_equal(&l, &r))),
        BinOp::Ne | BinOp::IsDistinctFrom => Ok(Value::Boolean(!values_equal(&l, &r))),
        BinOp::Lt => cmp_op(op, l, r, |o| o == std::cmp::Ordering::Less),
        BinOp::Le => cmp_op(op, l, r, |o| o != std::cmp::Ordering::Greater),
        BinOp::Gt => cmp_op(op, l, r, |o| o == std::cmp::Ordering::Greater),
        BinOp::Ge => cmp_op(op, l, r, |o| o != std::cmp::Ordering::Less),
        BinOp::And | BinOp::Or => unreachable!("handled before dispatch"),
    }
}

fn arith_mismatch(op: BinOp, dt: DataType) -> EvalError {
    EvalError::OperatorMismatch {
        op,
        lhs: dt,
        rhs: dt,
    }
}

fn arith_add_sub_mul(
    op: BinOp,
    return_type: DataType,
    l: Value,
    r: Value,
) -> Result<Value, EvalError> {
    let overflow = || EvalError::ArithmeticOverflow { op };
    match (return_type, op) {
        (DataType::Integer, _) => match (l, r) {
            (Value::Integer(a), Value::Integer(b)) => match op {
                BinOp::Add => a.checked_add(b),
                BinOp::Sub => a.checked_sub(b),
                BinOp::Mul => a.checked_mul(b),
                _ => unreachable!(),
            }
            .map(Value::Integer)
            .ok_or_else(overflow),
            _ => Err(arith_mismatch(op, DataType::Integer)),
        },
        (DataType::BigInt, _) => match (l, r) {
            (Value::BigInt(a), Value::BigInt(b)) => match op {
                BinOp::Add => a.checked_add(b),
                BinOp::Sub => a.checked_sub(b),
                BinOp::Mul => a.checked_mul(b),
                _ => unreachable!(),
            }
            .map(Value::BigInt)
            .ok_or_else(overflow),
            _ => Err(arith_mismatch(op, DataType::BigInt)),
        },
        (DataType::Float, _) => checked_float_binop(
            op,
            match op {
                BinOp::Add => as_f64(&l) + as_f64(&r),
                BinOp::Sub => as_f64(&l) - as_f64(&r),
                BinOp::Mul => as_f64(&l) * as_f64(&r),
                _ => unreachable!(),
            },
        ),
        (DataType::Decimal, BinOp::Add | BinOp::Sub) => match (l, r) {
            (Value::Decimal(a), Value::Decimal(b)) => match op {
                BinOp::Add => a.checked_add(b),
                BinOp::Sub => a.checked_sub(b),
                _ => unreachable!(),
            }
            .map(Value::Decimal)
            .ok_or_else(overflow),
            _ => Err(arith_mismatch(op, DataType::Decimal)),
        },
        (other, _) => Err(arith_mismatch(op, other)),
    }
}

fn arith_div(entry: &OperatorEntry, l: Value, r: Value) -> Result<Value, EvalError> {
    match entry.return_type {
        DataType::Integer | DataType::BigInt => divide_signed_integers(&l, &r)
            .expect("integer division overload must have signed integer operands"),
        DataType::Float => {
            let denom = as_f64(&r);
            if denom == 0.0 {
                return Err(EvalError::DivisionByZero);
            }
            checked_float_binop(BinOp::Div, as_f64(&l) / denom)
        }
        other => Err(arith_mismatch(BinOp::Div, other)),
    }
}

pub(crate) fn divide_signed_integers(l: &Value, r: &Value) -> Option<Result<Value, EvalError>> {
    let (numerator, denominator, result): (i64, i64, fn(i64) -> Value) = match (l, r) {
        (Value::Integer(a), Value::Integer(b)) => (*a, *b, Value::Integer),
        (Value::BigInt(a), Value::Integer(b) | Value::BigInt(b))
        | (Value::Integer(a), Value::BigInt(b)) => (*a, *b, Value::BigInt),
        _ => return None,
    };
    if denominator == 0 {
        return Some(Err(EvalError::DivisionByZero));
    }
    Some(
        numerator
            .checked_div(denominator)
            .map(result)
            .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Div }),
    )
}

fn arith_mod(entry: &OperatorEntry, l: Value, r: Value) -> Result<Value, EvalError> {
    match (entry.return_type, l, r) {
        (DataType::Integer, Value::Integer(_), Value::Integer(0))
        | (DataType::BigInt, Value::BigInt(_), Value::BigInt(0)) => Err(EvalError::DivisionByZero),
        (DataType::Integer, Value::Integer(a), Value::Integer(b)) => a
            .checked_rem(b)
            .map(Value::Integer)
            .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Mod }),
        (DataType::BigInt, Value::BigInt(a), Value::BigInt(b)) => a
            .checked_rem(b)
            .map(Value::BigInt)
            .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Mod }),
        (other, _, _) => Err(arith_mismatch(BinOp::Mod, other)),
    }
}

fn checked_float_binop(op: BinOp, value: f64) -> Result<Value, EvalError> {
    if value.is_finite() {
        Ok(Value::Float(value))
    } else {
        Err(EvalError::InvalidNumericResult {
            function: format!("{op:?}"),
            reason: "result is NaN or infinite".to_string(),
        })
    }
}

fn as_f64(v: &Value) -> f64 {
    match v {
        Value::Float(x) => *x,
        Value::Integer(x) | Value::BigInt(x) => *x as f64,
        Value::UnsignedInteger(x) => *x as f64,
        Value::Decimal(x) => reddb_types::types::decimal_to_f64(*x),
        _ => 0.0,
    }
}

fn cmp_op<F>(op: BinOp, l: Value, r: Value, pick: F) -> Result<Value, EvalError>
where
    F: Fn(std::cmp::Ordering) -> bool,
{
    let ord = compare_values(&l, &r).ok_or(EvalError::OperatorMismatch {
        op,
        lhs: l.data_type(),
        rhs: r.data_type(),
    })?;
    Ok(Value::Boolean(pick(ord)))
}

/// Total ordering for the numeric and text families that the
/// catalog declares comparison overloads for.
fn compare_values(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    if let Some(order) = runtime_exact_numeric_cmp(a, b) {
        return Some(order);
    }
    match (a, b) {
        (Value::Temperature(x), Value::Temperature(y)) => Some(x.cmp(y)),
        (Value::Integer(x), Value::Integer(y)) => Some(x.cmp(y)),
        (Value::BigInt(x), Value::BigInt(y)) => Some(x.cmp(y)),
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y),
        (Value::Text(x), Value::Text(y)) => Some(x.as_ref().cmp(y.as_ref())),
        (Value::Boolean(x), Value::Boolean(y)) => Some(x.cmp(y)),
        (Value::Timestamp(x), Value::Timestamp(y)) => Some(x.cmp(y)),
        (Value::TimestampMs(x), Value::TimestampMs(y)) => Some(x.cmp(y)),
        (Value::Date(x), Value::Date(y)) => Some(x.cmp(y)),
        (Value::Time(x), Value::Time(y)) => Some(x.cmp(y)),
        (Value::Uuid(x), Value::Uuid(y)) => Some(x.cmp(y)),
        (Value::Decimal(x), Value::Decimal(y)) => Some(x.cmp(y)),
        (Value::Integer(_) | Value::Float(_) | Value::BigInt(_), _) => {
            as_f64(a).partial_cmp(&as_f64(b))
        }
        _ => None,
    }
}

fn values_equal(a: &Value, b: &Value) -> bool {
    if let Some(order) = runtime_exact_numeric_cmp(a, b) {
        return order.is_eq();
    }
    match (a, b) {
        (Value::Float(x), Value::Float(y)) => x == y,
        _ => a == b,
    }
}

fn three_valued_logic(
    op: BinOp,
    absorbing: bool,
    l: &Value,
    r: &Value,
) -> Result<Value, EvalError> {
    match (l, r) {
        (Value::Boolean(b), _) | (_, Value::Boolean(b)) if *b == absorbing => {
            Ok(Value::Boolean(absorbing))
        }
        (Value::Boolean(_), Value::Boolean(_)) => Ok(Value::Boolean(!absorbing)),
        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
        _ => Err(EvalError::OperatorMismatch {
            op,
            lhs: l.data_type(),
            rhs: r.data_type(),
        }),
    }
}

fn three_valued_and(l: &Value, r: &Value) -> Result<Value, EvalError> {
    three_valued_logic(BinOp::And, false, l, r)
}

fn three_valued_or(l: &Value, r: &Value) -> Result<Value, EvalError> {
    three_valued_logic(BinOp::Or, true, l, r)
}

fn apply_implicit_cast(value: &Value, src: DataType, target: DataType) -> Result<Value, EvalError> {
    if src == target {
        return Ok(value.clone());
    }
    coerce_via_catalog(value, src, target, None).map_err(|reason| EvalError::ImplicitCastFailed {
        from: src,
        to: target,
        reason,
    })
}

fn eval_cast(
    inner: &Expr,
    target: DataType,
    row: &dyn Row,
    decode_literal: &impl Fn(&Value) -> Result<Value, EvalError>,
) -> Result<Value, EvalError> {
    let v = evaluate_with_literal_decoder(inner, row, decode_literal)?;
    if v.is_null() {
        return Ok(Value::Null);
    }
    let src = v.data_type();
    if src == target {
        return Ok(v);
    }
    let cast_err = |reason| EvalError::CastFailed {
        from: src,
        to: target,
        reason,
    };
    if let (Value::Text(text), DataType::Json) = (&v, target) {
        return reddb_types::coerce::cast_text_to_sql_json(text).map_err(cast_err);
    }
    if target == DataType::Text {
        if let Some(text) = reddb_types::coerce::sql_timestamp_text(&v) {
            return Ok(Value::text(text));
        }
    }
    coerce_via_catalog(&v, src, target, None).map_err(cast_err)
}

fn unknown_fn(name: &str, args: &[Value]) -> EvalError {
    EvalError::UnknownFunction {
        name: name.to_string(),
        args: args.iter().map(Value::data_type).collect(),
    }
}

fn eval_function(
    name: &str,
    args: &[Expr],
    row: &dyn Row,
    decode_literal: &impl Fn(&Value) -> Result<Value, EvalError>,
) -> Result<Value, EvalError> {
    if name == reddb_rql::ast::EXISTS_EXPR {
        let Some((Expr::Subquery { query, .. }, parameters)) = args.split_first() else {
            return Err(EvalError::ExistsFailed(
                "EXISTS requires a SELECT subquery".into(),
            ));
        };
        let parameters = parameters
            .iter()
            .map(|arg| evaluate_with_literal_decoder(arg, row, decode_literal))
            .collect::<Result<Vec<_>, _>>()?;
        return row
            .evaluate_exists(&query.query, &parameters)
            .map(Value::Boolean);
    }
    if name.eq_ignore_ascii_case("CRON_OCCURRENCES") {
        return Err(EvalError::CronFailed(
            "cron_occurrences requires a top-level SELECT projection".into(),
        ));
    }
    if name.eq_ignore_ascii_case("COALESCE") {
        for arg in args {
            let v = evaluate_with_literal_decoder(arg, row, decode_literal)?;
            if !v.is_null() {
                return Ok(v);
            }
        }
        return Ok(Value::Null);
    }

    let arg_values: Vec<Value> = args
        .iter()
        .map(|a| evaluate_with_literal_decoder(a, row, decode_literal))
        .collect::<Result<Vec<_>, _>>()?;
    let sql_name = name.to_ascii_uppercase();
    if reddb_rql::sql_lowering::is_sql_json_function(&sql_name) {
        return super::runtime::sql_json::evaluate(&sql_name, &arg_values)
            .ok_or_else(|| unknown_fn(name, &arg_values));
    }
    if reddb_rql::sql_lowering::is_sql_temporal_function(&sql_name) {
        return super::runtime::temporal::sql_temporal_function(&sql_name, &arg_values)
            .ok_or_else(|| unknown_fn(name, &arg_values));
    }
    if sql_name == "ILIKE" {
        return super::runtime::filter::evaluate_ilike(&arg_values)
            .ok_or_else(|| unknown_fn(name, &arg_values));
    }
    if sql_name == "__COLLATE_C" {
        return match arg_values.as_slice() {
            [value @ (Value::Text(_) | Value::Null)] => Ok(value.clone()),
            _ => Err(unknown_fn(name, &arg_values)),
        };
    }
    if reddb_types::sql_array::is_array_function(name) {
        return reddb_types::sql_array::evaluate_array_function(name, &arg_values)
            .map_err(EvalError::InvalidArrayFunctionArgument);
    }
    if let Some(function) = reddb_types::conditional::ConditionalFunction::from_name(name) {
        return function
            .evaluate(&arg_values)
            .ok_or_else(|| unknown_fn(name, &arg_values));
    }
    if name.eq_ignore_ascii_case("REGEXP_LIKE") {
        return match arg_values.as_slice() {
            [Value::Text(text), Value::Text(pattern)] => row
                .regex_cache()
                .map_or_else(
                    || regex_is_match(text, pattern),
                    |cache| cache.is_match(text, pattern),
                )
                .map(Value::Boolean)
                .map_err(|_| EvalError::InvalidRegularExpression),
            [Value::Null, Value::Null | Value::Text(_)] | [Value::Text(_), Value::Null] => {
                Ok(Value::Null)
            }
            _ => Err(EvalError::RegexArgumentType),
        };
    }
    let arg_types: Vec<DataType> = arg_values.iter().map(Value::data_type).collect();

    if arg_values.iter().any(Value::is_null)
        && FUNCTION_CATALOG
            .iter()
            .any(|e| e.name.eq_ignore_ascii_case(name))
        && FUNCTION_CATALOG
            .iter()
            .filter(|e| e.name.eq_ignore_ascii_case(name))
            .all(|e| !e.variadic)
    {
        return Ok(Value::Null);
    }

    let (entry, coercions) =
        coercion_spine::resolve_function(name, &arg_types).ok_or_else(|| {
            EvalError::UnknownFunction {
                name: name.to_string(),
                args: arg_types.clone(),
            }
        })?;

    let mut coerced = Vec::with_capacity(arg_values.len());
    for (idx, value) in arg_values.into_iter().enumerate() {
        let src = arg_types[idx];
        coerced.push(match coercions.at(idx) {
            Some(target) if src != target => apply_implicit_cast(&value, src, target)?,
            _ => value,
        });
    }

    if !entry.variadic && coerced.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    dispatch_function(entry.name, &coerced)
}

fn dispatch_function(name: &str, args: &[Value]) -> Result<Value, EvalError> {
    let err = || unknown_fn(name, args);
    match name {
        "CRON" | "CRON_NEXT" | "CRON_OVERLAPS" => {
            super::runtime::value_functions::evaluate_cron_function(name, args)
                .map_err(|reason| EvalError::CronFailed(format!("{name}: {reason}")))
        }
        "TEMPERATURE" | "TEMPERATURE_UNIT" | "TEMPERATURE_VALUE" => {
            super::runtime::value_functions::temperature_function(name, args).ok_or_else(err)
        }
        "UPPER" => match &args[0] {
            Value::Text(s) => Ok(Value::Text(Arc::from(s.to_uppercase()))),
            _ => Err(err()),
        },
        "LOWER" => match &args[0] {
            Value::Text(s) => Ok(Value::Text(Arc::from(s.to_lowercase()))),
            _ => Err(err()),
        },
        "TRIM" => trim_function(name, args, true, true),
        "LTRIM" => trim_function(name, args, true, false),
        "RTRIM" => trim_function(name, args, false, true),
        "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" => match &args[0] {
            Value::Text(s) => Ok(Value::Integer(s.chars().count() as i64)),
            _ => Err(err()),
        },
        "STARTS_WITH" | "STRPOS" => {
            super::runtime::text::postgres_text_search(name, args).ok_or_else(err)
        }
        "ASCII" | "CHR" | "TRANSLATE" | "SPLIT_PART" => {
            super::runtime::text::postgres_text_function(name, args)
                .map_err(EvalError::InvalidTextFunctionArgument)?
                .ok_or_else(err)
        }
        "OCTET_LENGTH" => match &args[0] {
            Value::Text(s) => Ok(Value::Integer(s.len() as i64)),
            Value::Blob(b) => Ok(Value::Integer(b.len() as i64)),
            _ => Err(err()),
        },
        "CONCAT" => {
            let mut out = String::new();
            for arg in args {
                match arg {
                    Value::Null => {}
                    Value::Text(value) => out.push_str(value),
                    _ => return Err(err()),
                }
            }
            Ok(Value::Text(Arc::from(out)))
        }
        "JSON_PARSE" => json_parse_value(&args[0]),
        "JSON_EXTRACT" => Ok(json_extract_value(&args[0], &args[1], false)),
        "JSON_EXTRACT_TEXT" => Ok(json_extract_value(&args[0], &args[1], true)),
        "CONTAINS" => Ok(contains_value(&args[0], &args[1])),
        "ABS" => match &args[0] {
            Value::Integer(n) => n
                .checked_abs()
                .map(Value::Integer)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Sub }),
            Value::BigInt(n) => n
                .checked_abs()
                .map(Value::BigInt)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Sub }),
            Value::Float(n) => Ok(Value::Float(n.abs())),
            Value::Decimal(n) => n
                .checked_abs()
                .map(Value::Decimal)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Sub }),
            _ => Err(err()),
        },
        "SQRT" => unary_math(name, args, |x| {
            (x >= 0.0)
                .then(|| x.sqrt())
                .ok_or("input must be greater than or equal to zero")
        }),
        "POWER" | "POW" => binary_math(name, args, |base, exp| Ok(base.powf(exp))),
        "EXP" => unary_math(name, args, |x| Ok(x.exp())),
        "LN" => unary_math(name, args, |x| {
            (x > 0.0)
                .then(|| x.ln())
                .ok_or("input must be greater than zero")
        }),
        "LOG10" => unary_math(name, args, |x| {
            (x > 0.0)
                .then(|| x.log10())
                .ok_or("input must be greater than zero")
        }),
        "LOG" if args.len() == 1 => unary_math(name, args, |x| {
            (x > 0.0)
                .then(|| x.log10())
                .ok_or("input must be greater than zero")
        }),
        "LOG" => binary_math(name, args, |base, x| {
            if base <= 0.0 {
                Err("base must be greater than zero")
            } else if base == 1.0 {
                Err("base must not equal one")
            } else if x <= 0.0 {
                Err("input must be greater than zero")
            } else {
                Ok(x.log(base))
            }
        }),
        "SIN" => unary_math(name, args, |x| Ok(x.sin())),
        "COS" => unary_math(name, args, |x| Ok(x.cos())),
        "TAN" => unary_math(name, args, |x| Ok(x.tan())),
        "ASIN" | "ARCSIN" => unary_math(name, args, |x| {
            (-1.0..=1.0)
                .contains(&x)
                .then(|| x.asin())
                .ok_or("input must be between -1 and 1")
        }),
        "ACOS" | "ARCCOS" => unary_math(name, args, |x| {
            (-1.0..=1.0)
                .contains(&x)
                .then(|| x.acos())
                .ok_or("input must be between -1 and 1")
        }),
        "ATAN" | "ARCTAN" => unary_math(name, args, |x| Ok(x.atan())),
        "ATAN2" => binary_math(name, args, |y, x| Ok(y.atan2(x))),
        "COT" => unary_math(name, args, |x| {
            let tan = x.tan();
            (tan != 0.0)
                .then(|| 1.0 / tan)
                .ok_or("input must not produce zero tangent")
        }),
        "DEGREES" => unary_math(name, args, |x| Ok(x.to_degrees())),
        "RADIANS" => unary_math(name, args, |x| Ok(x.to_radians())),
        "PI" => checked_math_result(name, std::f64::consts::PI),
        _ => Err(err()),
    }
}

fn trim_function(name: &str, args: &[Value], left: bool, right: bool) -> Result<Value, EvalError> {
    match args {
        [Value::Text(s)] => {
            let trimmed = match (left, right) {
                (true, true) => s.trim(),
                (true, false) => s.trim_start(),
                (false, true) => s.trim_end(),
                (false, false) => s,
            };
            Ok(Value::Text(Arc::from(trimmed)))
        }
        _ => Err(unknown_fn(name, args)),
    }
}

fn unary_math<F>(name: &str, args: &[Value], op: F) -> Result<Value, EvalError>
where
    F: FnOnce(f64) -> Result<f64, &'static str>,
{
    let input = math_arg(name, args.first(), 0)?;
    let value = op(input).map_err(|reason| EvalError::InvalidNumericResult {
        function: name.to_string(),
        reason: reason.to_string(),
    })?;
    checked_math_result(name, value)
}

fn binary_math<F>(name: &str, args: &[Value], op: F) -> Result<Value, EvalError>
where
    F: FnOnce(f64, f64) -> Result<f64, &'static str>,
{
    let left = math_arg(name, args.first(), 0)?;
    let right = math_arg(name, args.get(1), 1)?;
    let value = op(left, right).map_err(|reason| EvalError::InvalidNumericResult {
        function: name.to_string(),
        reason: reason.to_string(),
    })?;
    checked_math_result(name, value)
}

fn math_arg(name: &str, value: Option<&Value>, index: usize) -> Result<f64, EvalError> {
    let value = value.ok_or_else(|| EvalError::UnknownFunction {
        name: name.to_string(),
        args: Vec::new(),
    })?;
    let numeric = as_f64(value);
    if numeric.is_finite() {
        Ok(numeric)
    } else {
        Err(EvalError::InvalidNumericResult {
            function: name.to_string(),
            reason: format!("argument {index} is NaN or infinite"),
        })
    }
}

fn checked_math_result(name: &str, value: f64) -> Result<Value, EvalError> {
    if value.is_finite() {
        Ok(Value::Float(value))
    } else {
        Err(EvalError::InvalidNumericResult {
            function: name.to_string(),
            reason: "result is NaN or infinite".to_string(),
        })
    }
}

fn json_extract_value(input: &Value, path: &Value, as_text: bool) -> Value {
    let Value::Text(path) = path else {
        return Value::Null;
    };
    let Some(json) = value_to_json(input) else {
        return Value::Null;
    };
    let Some(steps) = parse_json_path(path) else {
        return Value::Null;
    };
    let Some(target) = json_path_get(&json, &steps) else {
        return Value::Null;
    };

    if as_text {
        match target {
            crate::serde_json::Value::String(value) => Value::text(value.clone()),
            crate::serde_json::Value::Null => Value::Null,
            crate::serde_json::Value::Bool(value) => Value::text(value.to_string()),
            crate::serde_json::Value::Integer(value) => Value::text(value.to_string()),
            crate::serde_json::Value::Number(value) => Value::text(value.to_string()),
            other => Value::text(other.to_string_compact()),
        }
    } else {
        Value::text(target.to_string_compact())
    }
}

fn json_parse_value(input: &Value) -> Result<Value, EvalError> {
    let Value::Text(text) = input else {
        return Err(EvalError::UnknownFunction {
            name: "JSON_PARSE".to_string(),
            args: vec![input.data_type()],
        });
    };
    crate::serde_json::from_str::<crate::serde_json::Value>(text)
        .map(|json| Value::Json(json.to_string_compact().into_bytes()))
        .map_err(|err| EvalError::JsonParseFailed {
            reason: err.to_string(),
        })
}

fn contains_value(input: &Value, needle: &Value) -> Value {
    let Value::Text(needle) = needle else {
        return Value::Null;
    };
    Value::Boolean(value_contains(input, needle))
}

fn value_contains(value: &Value, needle: &str) -> bool {
    match value {
        Value::Array(values) => values.iter().any(|value| value_contains(value, needle)),
        Value::Json(_) => value_to_json(value)
            .as_ref()
            .is_some_and(|json| json_value_contains(json, needle)),
        Value::Text(value) => value.contains(needle),
        other => other.display_string().contains(needle),
    }
}

fn json_value_contains(value: &crate::serde_json::Value, needle: &str) -> bool {
    match value {
        crate::serde_json::Value::Array(values) => values
            .iter()
            .any(|value| json_value_contains(value, needle)),
        // Recurse into object *values* so a needle nested inside a JSON
        // object matches — e.g. `CONTAINS(vision_detections, 'person')`
        // over a derived `[{"label":"person",...}]` array (#1275). Keys
        // are deliberately not matched: containment is about the data, not
        // the field names.
        crate::serde_json::Value::Object(map) => {
            map.values().any(|value| json_value_contains(value, needle))
        }
        crate::serde_json::Value::String(value) => value == needle,
        crate::serde_json::Value::Integer(value) => value.to_string() == needle,
        crate::serde_json::Value::Number(value) => value.to_string() == needle,
        crate::serde_json::Value::Decimal(value) => value == needle,
        crate::serde_json::Value::Bool(value) => value.to_string() == needle,
        crate::serde_json::Value::Null => false,
    }
}

fn value_to_json(value: &Value) -> Option<crate::serde_json::Value> {
    match value {
        Value::Null => Some(crate::serde_json::Value::Null),
        // A document body may be the native binary container (PRD-1398); decode
        // it to JSON so json_extract / CONTAINS see the same shape as a plain
        // JSON body.
        Value::Json(bytes) => reddb_types::document_body_codec::decode_container_to_json(bytes)
            .or_else(|| crate::serde_json::from_slice(bytes).ok()),
        Value::Text(value) => crate::serde_json::from_str(value).ok(),
        _ => None,
    }
}

enum JsonPathStep<'a> {
    Field(&'a str),
    Index(usize),
}

fn parse_json_path(path: &str) -> Option<Vec<JsonPathStep<'_>>> {
    let path = path.trim();
    let rest = path.strip_prefix('$').unwrap_or(path);
    let mut steps = Vec::new();
    let bytes = rest.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'.' => {
                index += 1;
                let start = index;
                while index < bytes.len() && bytes[index] != b'.' && bytes[index] != b'[' {
                    index += 1;
                }
                if start == index {
                    return None;
                }
                steps.push(JsonPathStep::Field(
                    std::str::from_utf8(&bytes[start..index]).ok()?,
                ));
            }
            b'[' => {
                index += 1;
                let start = index;
                while index < bytes.len() && bytes[index] != b']' {
                    index += 1;
                }
                if index >= bytes.len() {
                    return None;
                }
                steps.push(JsonPathStep::Index(
                    std::str::from_utf8(&bytes[start..index])
                        .ok()?
                        .parse()
                        .ok()?,
                ));
                index += 1;
            }
            _ => return None,
        }
    }
    Some(steps)
}

fn json_path_get<'a>(
    root: &'a crate::serde_json::Value,
    steps: &[JsonPathStep<'_>],
) -> Option<&'a crate::serde_json::Value> {
    let mut current = root;
    for step in steps {
        current = match (step, current) {
            (JsonPathStep::Field(name), crate::serde_json::Value::Object(map)) => map.get(*name)?,
            (JsonPathStep::Index(index), crate::serde_json::Value::Array(values)) => {
                values.get(*index)?
            }
            _ => return None,
        };
    }
    Some(current)
}

fn eval_case(
    branches: &[(Expr, Expr)],
    else_: Option<&Expr>,
    row: &dyn Row,
    decode_literal: &impl Fn(&Value) -> Result<Value, EvalError>,
) -> Result<Value, EvalError> {
    for (cond, value) in branches {
        let c = evaluate_with_literal_decoder(cond, row, decode_literal)?;
        if matches!(c, Value::Boolean(true)) {
            return evaluate_with_literal_decoder(value, row, decode_literal);
        }
    }
    match else_ {
        Some(e) => evaluate_with_literal_decoder(e, row, decode_literal),
        None => Ok(Value::Null),
    }
}

fn eval_in_list(
    target: &Expr,
    values: &[Expr],
    negated: bool,
    row: &dyn Row,
    decode_literal: &impl Fn(&Value) -> Result<Value, EvalError>,
) -> Result<Value, EvalError> {
    if values.is_empty() {
        return Err(EvalError::EmptyInList);
    }
    let needle = evaluate_with_literal_decoder(target, row, decode_literal)?;
    if needle.is_null() {
        return Ok(Value::Null);
    }
    let mut saw_null = false;
    for v in values {
        let candidate = evaluate_with_literal_decoder(v, row, decode_literal)?;
        if candidate.is_null() {
            saw_null = true;
            continue;
        }
        if values_equal(&needle, &candidate) {
            return Ok(Value::Boolean(!negated));
        }
    }
    if saw_null {
        return Ok(Value::Null);
    }
    Ok(Value::Boolean(negated))
}

fn eval_between(
    target: &Expr,
    low: &Expr,
    high: &Expr,
    negated: bool,
    row: &dyn Row,
    decode_literal: &impl Fn(&Value) -> Result<Value, EvalError>,
) -> Result<Value, EvalError> {
    let v = evaluate_with_literal_decoder(target, row, decode_literal)?;
    let lo = evaluate_with_literal_decoder(low, row, decode_literal)?;
    let hi = evaluate_with_literal_decoder(high, row, decode_literal)?;
    if v.is_null() || lo.is_null() || hi.is_null() {
        return Ok(Value::Null);
    }
    let lo_ok = compare_values(&v, &lo)
        .ok_or(EvalError::OperatorMismatch {
            op: BinOp::Ge,
            lhs: v.data_type(),
            rhs: lo.data_type(),
        })
        .map(|o| o != std::cmp::Ordering::Less)?;
    let hi_ok = compare_values(&v, &hi)
        .ok_or(EvalError::OperatorMismatch {
            op: BinOp::Le,
            lhs: v.data_type(),
            rhs: hi.data_type(),
        })
        .map(|o| o != std::cmp::Ordering::Greater)?;
    let inside = lo_ok && hi_ok;
    Ok(Value::Boolean(if negated { !inside } else { inside }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::ast::Span;

    fn lit(value: Value) -> Expr {
        Expr::Literal {
            value,
            span: Span::synthetic(),
        }
    }

    fn binop(op: BinOp, l: Expr, r: Expr) -> Expr {
        Expr::BinaryOp {
            op,
            lhs: Box::new(l),
            rhs: Box::new(r),
            span: Span::synthetic(),
        }
    }

    fn call(name: &str, args: Vec<Value>) -> Expr {
        Expr::FunctionCall {
            name: name.into(),
            args: args.into_iter().map(lit).collect(),
            span: Span::synthetic(),
        }
    }

    fn eval(expr: &Expr) -> Result<Value, EvalError> {
        evaluate(expr, &|_: &FieldRef| None)
    }

    fn eval_binop(op: BinOp, l: Value, r: Value) -> Result<Value, EvalError> {
        eval(&binop(op, lit(l), lit(r)))
    }

    #[test]
    fn contains_descends_into_json_object_values() {
        let detections = br#"[{"label":"person","confidence":0.9,"bbox":[0,0,1,1]},{"label":"car","confidence":0.7,"bbox":[1,1,2,2]}]"#;
        let json = Value::Json(detections.to_vec());
        assert!(value_contains(&json, "person") && value_contains(&json, "car"));
        assert!(!value_contains(&json, "bicycle") && !value_contains(&json, "label"));
    }

    #[test]
    fn integer_addition_overflow_surfaces_as_eval_error() {
        assert_eq!(
            eval_binop(BinOp::Add, Value::Integer(i64::MAX), Value::Integer(1)),
            Err(EvalError::ArithmeticOverflow { op: BinOp::Add })
        );
    }

    #[test]
    fn integer_multiplication_overflow_surfaces_as_eval_error() {
        assert_eq!(
            eval_binop(BinOp::Mul, Value::Integer(i64::MAX), Value::Integer(2)),
            Err(EvalError::ArithmeticOverflow { op: BinOp::Mul })
        );
    }

    #[test]
    fn integer_subtraction_overflow_surfaces_as_eval_error() {
        assert_eq!(
            eval_binop(BinOp::Sub, Value::Integer(i64::MIN), Value::Integer(1)),
            Err(EvalError::ArithmeticOverflow { op: BinOp::Sub })
        );
    }

    #[test]
    fn unary_neg_overflow_on_min_int_surfaces_as_eval_error() {
        let expr = Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand: Box::new(lit(Value::Integer(i64::MIN))),
            span: Span::synthetic(),
        };
        assert_eq!(
            eval(&expr),
            Err(EvalError::ArithmeticOverflow { op: BinOp::Sub })
        );
    }

    #[test]
    fn null_propagates_through_arithmetic() {
        assert_eq!(
            eval_binop(BinOp::Add, Value::Null, Value::Integer(7)),
            Ok(Value::Null)
        );
    }

    #[test]
    fn null_propagates_through_comparison() {
        assert_eq!(
            eval_binop(BinOp::Lt, Value::Integer(1), Value::Null),
            Ok(Value::Null)
        );
    }

    #[test]
    fn null_propagates_through_concat() {
        assert_eq!(
            eval_binop(BinOp::Concat, Value::Text(Arc::from("hi")), Value::Null),
            Ok(Value::Null)
        );
    }

    #[test]
    fn three_valued_and_returns_false_when_one_side_false_even_with_null() {
        assert_eq!(
            eval_binop(BinOp::And, Value::Null, Value::Boolean(false)),
            Ok(Value::Boolean(false))
        );
    }

    #[test]
    fn three_valued_or_returns_true_when_one_side_true_even_with_null() {
        assert_eq!(
            eval_binop(BinOp::Or, Value::Null, Value::Boolean(true)),
            Ok(Value::Boolean(true))
        );
    }

    #[test]
    fn three_valued_and_returns_null_for_null_and_true() {
        assert_eq!(
            eval_binop(BinOp::And, Value::Null, Value::Boolean(true)),
            Ok(Value::Null)
        );
    }

    #[test]
    fn implicit_cast_triggers_for_decimal_plus_integer() {
        assert_eq!(
            eval_binop(BinOp::Add, Value::Decimal(10000), Value::Integer(2)),
            Ok(Value::Decimal(30000))
        );
    }

    #[test]
    fn integer_plus_bigint_resolves_to_preferred_float_overload() {
        assert_eq!(
            eval_binop(BinOp::Add, Value::Integer(5), Value::BigInt(40_000_000_000)),
            Ok(Value::Float(40_000_000_005.0))
        );
    }

    #[test]
    fn integer_predicates_preserve_precision_across_signed_and_unsigned_boundaries() {
        let mut values = Vec::new();
        for n in [
            i64::MIN,
            -1,
            0,
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            i64::MAX,
        ] {
            values.push((Value::Integer(n), i128::from(n)));
            values.push((Value::BigInt(n), i128::from(n)));
        }
        for n in [
            0,
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            i64::MAX as u64,
            u64::MAX - 1,
            u64::MAX,
        ] {
            values.push((Value::UnsignedInteger(n), i128::from(n)));
        }
        for (left, le) in &values {
            for (right, re) in &values {
                for (op, expected) in [
                    (BinOp::Eq, le == re),
                    (BinOp::Ne, le != re),
                    (BinOp::Lt, le < re),
                    (BinOp::Le, le <= re),
                    (BinOp::Gt, le > re),
                    (BinOp::Ge, le >= re),
                ] {
                    assert_eq!(
                        eval_binop(op, left.clone(), right.clone()).expect("cmp"),
                        Value::Boolean(expected),
                        "{left:?} {op:?} {right:?}"
                    );
                }
                for negated in [false, true] {
                    let expected = (le == re) != negated;
                    let membership = Expr::InList {
                        target: Box::new(lit(left.clone())),
                        values: vec![lit(right.clone())],
                        negated,
                        span: Span::synthetic(),
                    };
                    let interval = Expr::Between {
                        target: Box::new(lit(left.clone())),
                        low: Box::new(lit(right.clone())),
                        high: Box::new(lit(right.clone())),
                        negated,
                        span: Span::synthetic(),
                    };
                    for expr in [membership, interval] {
                        assert_eq!(
                            eval(&expr).expect("predicate"),
                            Value::Boolean(expected),
                            "{expr:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn implicit_cast_promotes_integer_to_float_for_float_addition() {
        assert_eq!(
            eval_binop(BinOp::Add, Value::Integer(2), Value::Float(0.5)),
            Ok(Value::Float(2.5))
        );
    }

    #[test]
    fn integer_division_truncates_towards_zero() {
        for (lhs, rhs, expected) in [
            (Value::Integer(7), Value::Integer(2), Value::Integer(3)),
            (Value::Integer(-7), Value::Integer(2), Value::Integer(-3)),
            (Value::Integer(7), Value::BigInt(-2), Value::BigInt(-3)),
            (
                Value::BigInt(9_007_199_254_740_995),
                Value::Integer(2),
                Value::BigInt(4_503_599_627_370_497),
            ),
            (Value::BigInt(-7), Value::BigInt(-2), Value::BigInt(3)),
            (Value::Integer(7), Value::Float(2.0), Value::Float(3.5)),
            (Value::Float(7.0), Value::BigInt(2), Value::Float(3.5)),
            (Value::Null, Value::Integer(0), Value::Null),
        ] {
            assert_eq!(eval_binop(BinOp::Div, lhs, rhs), Ok(expected));
        }
    }

    #[test]
    fn integer_division_overflow_is_eval_error() {
        assert_eq!(
            eval_binop(BinOp::Div, Value::BigInt(i64::MIN), Value::Integer(-1)),
            Err(EvalError::ArithmeticOverflow { op: BinOp::Div })
        );
    }

    #[test]
    fn division_by_zero_is_eval_error() {
        assert_eq!(
            eval_binop(BinOp::Div, Value::Integer(7), Value::Integer(0)),
            Err(EvalError::DivisionByZero)
        );
    }

    #[test]
    fn unknown_function_surfaces_as_eval_error() {
        assert!(matches!(
            eval(&call("no_such_fn", vec![Value::Integer(1)])),
            Err(EvalError::UnknownFunction { name, args }) if name == "no_such_fn" && args == vec![DataType::Integer]
        ));
    }

    #[test]
    fn coalesce_returns_first_non_null() {
        assert_eq!(
            eval(&call(
                "COALESCE",
                vec![
                    Value::Null,
                    Value::Null,
                    Value::Integer(42),
                    Value::Integer(99)
                ]
            )),
            Ok(Value::Integer(42))
        );
    }

    #[test]
    fn coalesce_all_null_returns_null() {
        assert_eq!(
            eval(&call("COALESCE", vec![Value::Null, Value::Null])),
            Ok(Value::Null)
        );
    }

    #[test]
    fn variadic_concat_owns_null_semantics() {
        assert_eq!(
            eval(&call(
                "CONCAT",
                vec![
                    Value::Text(Arc::from("red")),
                    Value::Null,
                    Value::Text(Arc::from("db"))
                ]
            )),
            Ok(Value::Text(Arc::from("reddb")))
        );
    }

    #[test]
    fn upper_lower_dispatch_through_function_catalog() {
        assert_eq!(
            eval(&call("UPPER", vec![Value::Text(Arc::from("hello"))])),
            Ok(Value::Text(Arc::from("HELLO")))
        );
    }

    #[test]
    fn length_of_null_propagates() {
        assert_eq!(eval(&call("LENGTH", vec![Value::Null])), Ok(Value::Null));
    }

    #[test]
    fn case_when_picks_first_true_branch() {
        let expr = Expr::Case {
            branches: vec![
                (lit(Value::Boolean(false)), lit(Value::Integer(1))),
                (lit(Value::Boolean(true)), lit(Value::Integer(2))),
                (lit(Value::Boolean(true)), lit(Value::Integer(3))),
            ],
            else_: Some(Box::new(lit(Value::Integer(99)))),
            span: Span::synthetic(),
        };
        assert_eq!(eval(&expr), Ok(Value::Integer(2)));
    }

    #[test]
    fn case_falls_through_to_else_when_no_branch_matches() {
        let expr = Expr::Case {
            branches: vec![(lit(Value::Boolean(false)), lit(Value::Integer(1)))],
            else_: Some(Box::new(lit(Value::Integer(99)))),
            span: Span::synthetic(),
        };
        assert_eq!(eval(&expr), Ok(Value::Integer(99)));
    }

    #[test]
    fn case_returns_null_when_no_branch_matches_and_no_else() {
        let expr = Expr::Case {
            branches: vec![(lit(Value::Boolean(false)), lit(Value::Integer(1)))],
            else_: None,
            span: Span::synthetic(),
        };
        assert_eq!(eval(&expr), Ok(Value::Null));
    }

    #[test]
    fn is_null_handles_null_and_non_null() {
        for (val, expected) in [(Value::Null, true), (Value::Integer(7), false)] {
            let expr = Expr::IsNull {
                operand: Box::new(lit(val)),
                negated: false,
                span: Span::synthetic(),
            };
            assert_eq!(eval(&expr), Ok(Value::Boolean(expected)));
        }
    }

    #[test]
    fn between_inclusive_bounds() {
        let expr = Expr::Between {
            target: Box::new(lit(Value::Integer(5))),
            low: Box::new(lit(Value::Integer(1))),
            high: Box::new(lit(Value::Integer(10))),
            negated: false,
            span: Span::synthetic(),
        };
        assert_eq!(eval(&expr), Ok(Value::Boolean(true)));
    }

    #[test]
    fn in_list_match_and_miss() {
        for (target, vals, expected) in [(2, vec![1, 2, 3], true), (99, vec![1, 2], false)] {
            let expr = Expr::InList {
                target: Box::new(lit(Value::Integer(target))),
                values: vals.into_iter().map(|n| lit(Value::Integer(n))).collect(),
                negated: false,
                span: Span::synthetic(),
            };
            assert_eq!(eval(&expr), Ok(Value::Boolean(expected)));
        }
    }

    #[test]
    fn column_lookup_walks_field_ref() {
        let row = |field: &FieldRef| match field {
            FieldRef::TableColumn { table, column } if table == "t" && column == "x" => {
                Some(Value::Integer(11))
            }
            _ => None,
        };
        let expr = Expr::Column {
            field: FieldRef::TableColumn {
                table: "t".into(),
                column: "x".into(),
            },
            span: Span::synthetic(),
        };
        assert_eq!(evaluate(&expr, &row), Ok(Value::Integer(11)));
    }

    #[test]
    fn missing_column_surfaces_unknown_column() {
        let expr = Expr::Column {
            field: FieldRef::TableColumn {
                table: "t".into(),
                column: "missing".into(),
            },
            span: Span::synthetic(),
        };
        assert!(matches!(eval(&expr), Err(EvalError::UnknownColumn(_))));
    }

    #[test]
    fn parameter_without_bind_is_eval_error() {
        assert_eq!(
            eval(&Expr::Parameter {
                index: 1,
                span: Span::synthetic()
            }),
            Err(EvalError::UnboundParameter(1))
        );
    }

    #[test]
    fn cast_integer_to_text_uses_explicit_path() {
        let expr = Expr::Cast {
            inner: Box::new(lit(Value::Integer(42))),
            target: DataType::Text,
            span: Span::synthetic(),
        };
        assert_eq!(eval(&expr), Ok(Value::Text(Arc::from("42"))));
    }

    #[test]
    fn concat_returns_text() {
        assert_eq!(
            eval_binop(
                BinOp::Concat,
                Value::Text(Arc::from("foo")),
                Value::Text(Arc::from("bar"))
            ),
            Ok(Value::Text(Arc::from("foobar")))
        );
    }
}
