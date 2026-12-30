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
use reddb_types::rounding::OUT_OF_RANGE;
use reddb_types::{DataType, Value};

/// Pluggable row-binding lookup. The evaluator stays agnostic of
/// whether the caller has a slot vector indexed by planner-assigned
/// position, a flat `HashMap<String, Value>`, or a graph binding —
/// every consumer just provides a `Row` impl that resolves a
/// `FieldRef` to a `Value`.
pub trait Row {
    fn document_source(
        &self,
    ) -> Option<crate::query::runtime::field_resolution::DocumentSource<'_>> {
        None
    }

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
#[derive(Debug, Clone, PartialEq)]
pub enum EvalError {
    /// Column / property not present in the row binding.
    UnknownColumn(FieldRef),
    /// Query parameter placeholders are not resolved at this layer
    /// — the bind phase substitutes a concrete value before
    /// evaluation.
    UnboundParameter(usize),
    /// Operator catalog has no overload that accepts these operand
    /// types, even after considering implicit coercions.
    OperatorMismatch {
        op: BinOp,
        lhs: DataType,
        rhs: DataType,
    },
    /// Unary operator doesn't accept the operand type.
    UnaryMismatch {
        op: UnaryOp,
        operand: DataType,
    },
    /// Function catalog has no overload matching this call's
    /// argument types. Includes user-defined functions because
    /// today's catalog is the static built-in table only.
    UnknownFunction {
        name: String,
        args: Vec<DataType>,
    },
    /// Implicit cast required by the spine failed at runtime — the
    /// catalog said the conversion was legal at `Implicit` context
    /// but the value's bytes couldn't be converted (e.g. overflow on
    /// `BigInt` → `Integer`).
    ImplicitCastFailed {
        from: DataType,
        to: DataType,
        reason: String,
    },
    /// Explicit `CAST(x AS T)` failed at runtime.
    CastFailed {
        from: DataType,
        to: DataType,
        reason: String,
    },
    /// Signed-integer overflow during arithmetic.
    ArithmeticOverflow {
        op: BinOp,
    },
    /// `n / 0` or `n % 0`.
    DivisionByZero,
    /// Numeric scalar evaluation produced an undefined or non-finite
    /// float result (domain error, overflow, NaN, or infinity).
    InvalidNumericResult {
        function: String,
        reason: String,
    },
    /// JSON_PARSE input was not valid JSON text.
    JsonParseFailed {
        reason: String,
    },
    InvalidRegularExpression,
    InvalidTextFunctionArgument(&'static str),
    InvalidArrayFunctionArgument(&'static str),
    InvalidRoundingArgument(&'static str),
    RegexArgumentType,
    CronFailed(String),
    HistogramFailed(String),
    ExistsFailed(String),
    /// Decoding an expression input would exceed the host's read allowance.
    ReadLimitExceeded {
        required_bytes: usize,
        limit_bytes: usize,
    },
    /// `IN (...)` against an empty value list — preserves the legacy
    /// "always false" semantic but recorded explicitly so the
    /// optimiser can fold it.
    EmptyInList,
}

impl EvalError {
    /// Whether a value of another type could have worked.
    pub fn is_wrong_type(&self) -> bool {
        // An overflow is none.
        if matches!(self, Self::InvalidRoundingArgument(message) if *message != OUT_OF_RANGE) {
            return true;
        }
        matches!(
            self,
            Self::OperatorMismatch { .. }
                | Self::UnaryMismatch { .. }
                | Self::UnknownFunction { .. }
                | Self::ImplicitCastFailed { .. }
                | Self::CastFailed { .. }
                | Self::InvalidArrayFunctionArgument(_)
                | Self::RegexArgumentType
        )
    }

    /// What failed, without any part of the value.
    pub fn without_value(&self) -> String {
        match self {
            Self::ImplicitCastFailed { from, to, .. } => {
                format!("implicit cast {from:?} -> {to:?} failed")
            }
            Self::CastFailed { from, to, .. } => format!("cast {from:?} -> {to:?} failed"),
            Self::InvalidNumericResult { function, .. } => {
                format!("invalid numeric result in {function}")
            }
            Self::JsonParseFailed { .. } => "JSON_PARSE failed to parse JSON".to_string(),
            Self::CronFailed(_) => "a CRON function failed".to_string(),
            Self::HistogramFailed(_) => "a HISTOGRAM function failed".to_string(),
            Self::ExistsFailed(_) => "a nested SELECT failed".to_string(),
            // These name types, functions and columns.
            Self::UnknownColumn(_)
            | Self::UnboundParameter(_)
            | Self::OperatorMismatch { .. }
            | Self::UnaryMismatch { .. }
            | Self::UnknownFunction { .. }
            | Self::ArithmeticOverflow { .. }
            | Self::DivisionByZero
            | Self::InvalidRegularExpression
            | Self::InvalidTextFunctionArgument(_)
            | Self::InvalidArrayFunctionArgument(_)
            | Self::InvalidRoundingArgument(_)
            | Self::RegexArgumentType
            | Self::ReadLimitExceeded { .. }
            | Self::EmptyInList => self.to_string(),
        }
    }
}

impl std::fmt::Display for EvalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EvalError::UnknownColumn(field) => write!(f, "unknown column: {field:?}"),
            EvalError::InvalidArrayFunctionArgument(reason) => f.write_str(reason),
            EvalError::UnboundParameter(idx) => {
                write!(f, "unbound query parameter: ${idx}")
            }
            EvalError::OperatorMismatch { op, lhs, rhs } => {
                write!(f, "operator {op:?} not defined for ({lhs:?}, {rhs:?})")
            }
            EvalError::UnaryMismatch { op, operand } => {
                write!(f, "unary {op:?} not defined for {operand:?}")
            }
            EvalError::UnknownFunction { name, args } => {
                write!(f, "unknown function: {name}({args:?})")
            }
            EvalError::ImplicitCastFailed { from, to, reason } => {
                write!(f, "implicit cast {from:?} -> {to:?} failed: {reason}")
            }
            EvalError::CastFailed { from, to, reason } => {
                write!(f, "cast {from:?} -> {to:?} failed: {reason}")
            }
            EvalError::ArithmeticOverflow { op } => {
                write!(f, "numeric overflow in {op:?}")
            }
            EvalError::DivisionByZero => write!(f, "division by zero"),
            EvalError::InvalidNumericResult { function, reason } => {
                write!(f, "invalid numeric result in {function}: {reason}")
            }
            EvalError::CronFailed(message) => f.write_str(message),
            EvalError::HistogramFailed(message) => f.write_str(message),
            EvalError::ExistsFailed(message) => f.write_str(message),
            EvalError::JsonParseFailed { reason } => {
                write!(f, "JSON_PARSE failed to parse JSON: {reason}")
            }
            EvalError::InvalidRegularExpression => f.write_str("invalid regular expression"),
            EvalError::InvalidTextFunctionArgument(message)
            | EvalError::InvalidRoundingArgument(message) => f.write_str(message),
            EvalError::RegexArgumentType => f.write_str("operator ~ requires text operands"),
            EvalError::ReadLimitExceeded {
                required_bytes,
                limit_bytes,
            } => write!(
                f,
                "read memory limit exceeded: requires {required_bytes} bytes, limit {limit_bytes} bytes"
            ),
            EvalError::EmptyInList => write!(f, "IN list is empty"),
        }
    }
}

impl std::error::Error for EvalError {}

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
        // Not an unknown function: callers retry those with an evaluator that
        // reads a subquery as "no value", and NOT would accept the row.
        Expr::Subquery { .. } => Err(EvalError::ExistsFailed(
            "a subquery reached a row test before it ran".into(),
        )),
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
    let mut l = evaluate_with_literal_decoder(lhs, row, decode_literal)?;
    if op == BinOp::Eq {
        if let Some(array) = rhs.any_array_operand() {
            let array = evaluate_with_literal_decoder(array, row, decode_literal)?;
            let array = match &array {
                Value::Json(bytes) => {
                    super::runtime::values::decode_json_array(bytes).unwrap_or(array)
                }
                _ => array,
            };
            if !matches!(array, Value::Null | Value::Array(_)) {
                return Err(EvalError::OperatorMismatch {
                    op,
                    lhs: l.data_type(),
                    rhs: array.data_type(),
                });
            }
            let result = super::runtime::values::equal_any(&l, &array, |left, right| {
                refuse_unnamed_variant(left, right)?;
                Ok::<_, EvalError>(super::runtime::values::runtime_values_equal(left, right))
            })?;
            return Ok(result.map_or(Value::Null, Value::Boolean));
        }
    }
    let mut r = evaluate_with_literal_decoder(rhs, row, decode_literal)?;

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

    if let Some(result) = whole_number_arith(op, &l, &r) {
        return result;
    }

    // Projected || used CONCAT's plain text conversion before it gained its
    // own NULL semantics. Convert here, after NULL and before TEXT || TEXT
    // resolution, without adding implicit casts to unrelated operators.
    if op == BinOp::Concat {
        prepare_concat_operand(&mut l);
        prepare_concat_operand(&mut r);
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

fn prepare_concat_operand(value: &mut Value) {
    match value {
        // Reuse existing text. Raw protected inputs still require host handling.
        Value::Text(_) | Value::Secret(_) | Value::Password(_) => {}
        _ => *value = Value::text(value.plain_text()),
    }
}

fn dispatch_binop(
    op: BinOp,
    entry: &OperatorEntry,
    l: Value,
    r: Value,
) -> Result<Value, EvalError> {
    match op {
        BinOp::Add => arith_add(entry, l, r),
        BinOp::Sub => arith_sub(entry, l, r),
        BinOp::Mul => arith_mul(entry, l, r),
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

/// `+`, `-`, `*` and `%` of whole numbers, whatever their types. The operator
/// catalog has no entry for `BIGINT` with `INTEGER` and would take `FLOAT`,
/// which rounds above 2^53. A result above the `i64` range needs an unsigned
/// operand, otherwise it doesn't fit.
fn whole_number_arith(op: BinOp, l: &Value, r: &Value) -> Option<Result<Value, EvalError>> {
    let whole = |value: &Value| match value {
        Value::Integer(n) | Value::BigInt(n) => Some(i128::from(*n)),
        Value::UnsignedInteger(n) => Some(i128::from(*n)),
        _ => None,
    };
    let (a, b) = (whole(l)?, whole(r)?);
    let exact = match op {
        BinOp::Add => a.checked_add(b),
        BinOp::Sub => a.checked_sub(b),
        BinOp::Mul => a.checked_mul(b),
        BinOp::Mod if b == 0 => return Some(Err(EvalError::DivisionByZero)),
        BinOp::Mod => a.checked_rem(b),
        _ => return None,
    };
    let either = |test: fn(&Value) -> bool| test(l) || test(r);
    let value = exact.and_then(|exact| match i64::try_from(exact) {
        Ok(n) if either(|value| matches!(value, Value::BigInt(_))) => Some(Value::BigInt(n)),
        Ok(n) => Some(Value::Integer(n)),
        Err(_) if either(|value| matches!(value, Value::UnsignedInteger(_))) => {
            u64::try_from(exact).ok().map(Value::UnsignedInteger)
        }
        Err(_) => None,
    });
    Some(value.ok_or(EvalError::ArithmeticOverflow { op }))
}

fn arith_add(entry: &OperatorEntry, l: Value, r: Value) -> Result<Value, EvalError> {
    match entry.return_type {
        DataType::Integer => match (l, r) {
            (Value::Integer(a), Value::Integer(b)) => a
                .checked_add(b)
                .map(Value::Integer)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Add }),
            _ => unreachable_after_coercion("Add", DataType::Integer),
        },
        DataType::BigInt => match (l, r) {
            (Value::BigInt(a), Value::BigInt(b)) => a
                .checked_add(b)
                .map(Value::BigInt)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Add }),
            _ => unreachable_after_coercion("Add", DataType::BigInt),
        },
        DataType::Float => checked_float_binop(BinOp::Add, as_f64(&l) + as_f64(&r)),
        DataType::Decimal => match (l, r) {
            (Value::Decimal(a), Value::Decimal(b)) => a
                .checked_add(b)
                .map(Value::Decimal)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Add }),
            _ => unreachable_after_coercion("Add", DataType::Decimal),
        },
        other => Err(EvalError::OperatorMismatch {
            op: BinOp::Add,
            lhs: other,
            rhs: other,
        }),
    }
}

fn arith_sub(entry: &OperatorEntry, l: Value, r: Value) -> Result<Value, EvalError> {
    match entry.return_type {
        DataType::Integer => match (l, r) {
            (Value::Integer(a), Value::Integer(b)) => a
                .checked_sub(b)
                .map(Value::Integer)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Sub }),
            _ => unreachable_after_coercion("Sub", DataType::Integer),
        },
        DataType::BigInt => match (l, r) {
            (Value::BigInt(a), Value::BigInt(b)) => a
                .checked_sub(b)
                .map(Value::BigInt)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Sub }),
            _ => unreachable_after_coercion("Sub", DataType::BigInt),
        },
        DataType::Float => checked_float_binop(BinOp::Sub, as_f64(&l) - as_f64(&r)),
        DataType::Decimal => match (l, r) {
            (Value::Decimal(a), Value::Decimal(b)) => a
                .checked_sub(b)
                .map(Value::Decimal)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Sub }),
            _ => unreachable_after_coercion("Sub", DataType::Decimal),
        },
        other => Err(EvalError::OperatorMismatch {
            op: BinOp::Sub,
            lhs: other,
            rhs: other,
        }),
    }
}

fn arith_mul(entry: &OperatorEntry, l: Value, r: Value) -> Result<Value, EvalError> {
    match entry.return_type {
        DataType::Integer => match (l, r) {
            (Value::Integer(a), Value::Integer(b)) => a
                .checked_mul(b)
                .map(Value::Integer)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Mul }),
            _ => unreachable_after_coercion("Mul", DataType::Integer),
        },
        DataType::BigInt => match (l, r) {
            (Value::BigInt(a), Value::BigInt(b)) => a
                .checked_mul(b)
                .map(Value::BigInt)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Mul }),
            _ => unreachable_after_coercion("Mul", DataType::BigInt),
        },
        DataType::Float => checked_float_binop(BinOp::Mul, as_f64(&l) * as_f64(&r)),
        other => Err(EvalError::OperatorMismatch {
            op: BinOp::Mul,
            lhs: other,
            rhs: other,
        }),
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
        other => Err(EvalError::OperatorMismatch {
            op: BinOp::Div,
            lhs: other,
            rhs: other,
        }),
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
    match entry.return_type {
        DataType::Integer => match (l, r) {
            (Value::Integer(_), Value::Integer(0)) => Err(EvalError::DivisionByZero),
            (Value::Integer(a), Value::Integer(b)) => a
                .checked_rem(b)
                .map(Value::Integer)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Mod }),
            _ => unreachable_after_coercion("Mod", DataType::Integer),
        },
        DataType::BigInt => match (l, r) {
            (Value::BigInt(_), Value::BigInt(0)) => Err(EvalError::DivisionByZero),
            (Value::BigInt(a), Value::BigInt(b)) => a
                .checked_rem(b)
                .map(Value::BigInt)
                .ok_or(EvalError::ArithmeticOverflow { op: BinOp::Mod }),
            _ => unreachable_after_coercion("Mod", DataType::BigInt),
        },
        other => Err(EvalError::OperatorMismatch {
            op: BinOp::Mod,
            lhs: other,
            rhs: other,
        }),
    }
}

fn unreachable_after_coercion(op: &'static str, expected: DataType) -> Result<Value, EvalError> {
    Err(EvalError::OperatorMismatch {
        op: match op {
            "Add" => BinOp::Add,
            "Sub" => BinOp::Sub,
            "Mul" => BinOp::Mul,
            "Div" => BinOp::Div,
            "Mod" => BinOp::Mod,
            _ => BinOp::Add,
        },
        lhs: expected,
        rhs: expected,
    })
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
        Value::Integer(x) => *x as f64,
        Value::BigInt(x) => *x as f64,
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
/// catalog declares comparison overloads for. Returns `None` when
/// the values aren't comparable — callers surface this as
/// [`EvalError::OperatorMismatch`].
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
        // Cross-numeric — operand coercion should have homogenised
        // these but if a caller invokes the evaluator with mixed
        // numerics directly, fall back to f64 ordering.
        (
            Value::Integer(_) | Value::Float(_) | Value::BigInt(_),
            Value::Integer(_)
            | Value::Float(_)
            | Value::BigInt(_)
            | Value::UnsignedInteger(_)
            | Value::Decimal(_),
        ) => {
            let l = as_f64(a);
            let r = as_f64(b);
            l.partial_cmp(&r)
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

fn three_valued_and(l: &Value, r: &Value) -> Result<Value, EvalError> {
    match (l, r) {
        (Value::Boolean(false), _) | (_, Value::Boolean(false)) => Ok(Value::Boolean(false)),
        (Value::Boolean(true), Value::Boolean(true)) => Ok(Value::Boolean(true)),
        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
        _ => Err(EvalError::OperatorMismatch {
            op: BinOp::And,
            lhs: l.data_type(),
            rhs: r.data_type(),
        }),
    }
}

fn three_valued_or(l: &Value, r: &Value) -> Result<Value, EvalError> {
    match (l, r) {
        (Value::Boolean(true), _) | (_, Value::Boolean(true)) => Ok(Value::Boolean(true)),
        (Value::Boolean(false), Value::Boolean(false)) => Ok(Value::Boolean(false)),
        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
        _ => Err(EvalError::OperatorMismatch {
            op: BinOp::Or,
            lhs: l.data_type(),
            rhs: r.data_type(),
        }),
    }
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
    if let (Value::Text(text), DataType::Json) = (&v, target) {
        return reddb_types::coerce::cast_text_to_sql_json(text).map_err(|reason| {
            EvalError::CastFailed {
                from: src,
                to: target,
                reason,
            }
        });
    }
    if target == DataType::Text {
        if let Some(text) = reddb_types::coerce::sql_timestamp_text(&v) {
            return Ok(Value::text(text));
        }
    }
    if let (Value::Float(_), DataType::Integer | DataType::BigInt) = (&v, target) {
        return super::runtime::expression::runtime_cast(&v, target).map_err(|_| {
            EvalError::CastFailed {
                from: src,
                to: target,
                reason: "numeric overflow".to_string(),
            }
        });
    }
    coerce_via_catalog(&v, src, target, None).map_err(|reason| EvalError::CastFailed {
        from: src,
        to: target,
        reason,
    })
}

struct DocumentInputRow<'a> {
    row: &'a dyn Row,
    source: super::runtime::field_resolution::DocumentSource<'a>,
}

impl Row for DocumentInputRow<'_> {
    fn document_source(&self) -> Option<super::runtime::field_resolution::DocumentSource<'_>> {
        Some(self.source)
    }

    fn get(&self, field: &FieldRef) -> Option<Value> {
        self.row
            .get(field)
            .map(|value| super::runtime::sql_json::document_input(self.source, field, value))
    }

    fn try_get(&self, field: &FieldRef) -> Result<Option<Value>, EvalError> {
        Ok(self
            .row
            .try_get(field)?
            .map(|value| super::runtime::sql_json::document_input(self.source, field, value)))
    }

    fn regex_cache(&self) -> Option<&RegexCache> {
        self.row.regex_cache()
    }

    fn evaluate_exists(
        &self,
        query: &reddb_rql::ast::QueryExpr,
        parameters: &[Value],
    ) -> Result<bool, EvalError> {
        self.row.evaluate_exists(query, parameters)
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
    // COALESCE has SQL-special semantics that the catalog can't
    // express (variadic + uniform arg type unifies poorly with
    // first-non-null). Handle it before catalog dispatch so we
    // preserve `COALESCE(int, int) -> int` rather than coercing
    // every argument to Text.
    if name.eq_ignore_ascii_case("COALESCE") {
        for arg in args {
            let v = evaluate_with_literal_decoder(arg, row, decode_literal)?;
            if !v.is_null() {
                return Ok(v);
            }
        }
        return Ok(Value::Null);
    }

    let sql_name = name.to_ascii_uppercase();
    let document_row;
    let source = row.document_source();
    let input_row = match source {
        Some(source)
            if !source.record.document_numbers().is_empty()
                && super::runtime::sql_json::takes_document_input(&sql_name) =>
        {
            document_row = DocumentInputRow { row, source };
            &document_row as &dyn Row
        }
        _ => row,
    };
    let inputs =
        super::runtime::sql_json::function_inputs(&sql_name, args, source, 0, |arg, _| {
            evaluate_with_literal_decoder(arg, input_row, decode_literal)
        })?;
    if let Some(kind) = inputs.document_type {
        return Ok(kind);
    }
    let arg_values = inputs.values;
    if sql_name == "JSON_TYPEOF" || reddb_rql::sql_lowering::is_sql_json_function(&sql_name) {
        return super::runtime::sql_json::evaluate(&sql_name, &arg_values).ok_or_else(|| {
            EvalError::UnknownFunction {
                name: name.into(),
                args: arg_values.iter().map(Value::data_type).collect(),
            }
        });
    }
    if reddb_rql::sql_lowering::is_sql_temporal_function(&sql_name) {
        return super::runtime::temporal::sql_temporal_function(&sql_name, &arg_values).ok_or_else(
            || EvalError::UnknownFunction {
                name: name.into(),
                args: arg_values.iter().map(Value::data_type).collect(),
            },
        );
    }
    if matches!(
        sql_name.as_str(),
        "LIKE" | "ILIKE" | "STARTS_WITH" | "ENDS_WITH"
    ) {
        return super::runtime::filter::evaluate_text_predicate(&sql_name, &arg_values).ok_or_else(
            || EvalError::UnknownFunction {
                name: name.into(),
                args: arg_values.iter().map(Value::data_type).collect(),
            },
        );
    }
    if sql_name == "HLL_COUNT" {
        return match arg_values.as_slice() {
            [Value::Null] => Ok(Value::Null),
            [Value::Blob(bytes)] => Ok(super::runtime::sketches::HyperLogLog::from_bytes(
                bytes.clone(),
            )
            .map(|hll| Value::Integer(hll.count() as i64))
            .unwrap_or(Value::Null)),
            _ => Err(EvalError::UnknownFunction {
                name: name.into(),
                args: arg_values.iter().map(Value::data_type).collect(),
            }),
        };
    }
    if sql_name == "TDIGEST_QUANTILE" {
        return match arg_values.as_slice() {
            [Value::Null, ..] => Ok(Value::Null),
            [Value::Blob(bytes), rest @ ..] => {
                let q = rest
                    .first()
                    .and_then(super::runtime::aggregation::aggregate_value_to_f64)
                    .unwrap_or(0.5)
                    .clamp(0.0, 1.0);
                Ok(super::runtime::sketches::TDigest::from_bytes(bytes)
                    .and_then(|td| td.quantile(q))
                    .map(Value::Float)
                    .unwrap_or(Value::Null))
            }
            _ => Err(EvalError::UnknownFunction {
                name: name.into(),
                args: arg_values.iter().map(Value::data_type).collect(),
            }),
        };
    }
    if matches!(
        sql_name.as_str(),
        "HISTOGRAM_QUANTILE" | "HISTOGRAM_MEAN" | "HISTOGRAM_COUNT"
    ) {
        return super::runtime::value_functions::evaluate_histogram_function(
            &sql_name,
            &arg_values,
        )
        .map_err(EvalError::HistogramFailed);
    }
    if sql_name == "__COLLATE_C" {
        return match arg_values.as_slice() {
            [value @ (Value::Text(_) | Value::Null)] => Ok(value.clone()),
            _ => Err(EvalError::UnknownFunction {
                name: name.into(),
                args: arg_values.iter().map(Value::data_type).collect(),
            }),
        };
    }
    if reddb_types::sql_array::is_array_function(name) {
        return reddb_types::sql_array::evaluate_array_function(name, &arg_values)
            .map_err(EvalError::InvalidArrayFunctionArgument);
    }
    if let Some(function) = reddb_types::conditional::ConditionalFunction::from_name(name) {
        return function
            .evaluate(&arg_values)
            .ok_or_else(|| EvalError::UnknownFunction {
                name: name.to_owned(),
                args: arg_values.iter().map(Value::data_type).collect(),
            });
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
    if let Some(result) = reddb_types::rounding::evaluate(name, &arg_values) {
        return result.map_err(EvalError::InvalidRoundingArgument);
    }
    let arg_types: Vec<DataType> = arg_values.iter().map(|v| v.data_type()).collect();

    // Strict NULL propagation applies only to non-variadic built-ins.
    // Variadic functions such as CONCAT own their NULL semantics.
    // Unknown functions with NULL arguments must still surface as
    // `UnknownFunction` rather than silently returning NULL.
    if arg_values.iter().any(Value::is_null)
        && FUNCTION_CATALOG
            .iter()
            .any(|entry| entry.name.eq_ignore_ascii_case(name))
        && FUNCTION_CATALOG
            .iter()
            .filter(|entry| entry.name.eq_ignore_ascii_case(name))
            .all(|entry| !entry.variadic)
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

    // Apply per-arg implicit casts.
    let mut coerced: Vec<Value> = Vec::with_capacity(arg_values.len());
    for (idx, value) in arg_values.into_iter().enumerate() {
        let src = arg_types[idx];
        match coercions.at(idx) {
            Some(target) if src != target => {
                coerced.push(apply_implicit_cast(&value, src, target)?);
            }
            _ => coerced.push(value),
        }
    }

    // NULL propagation for built-ins: if any non-variadic argument
    // is null, return null. Variadic / aggregate semantics handle
    // null differently and aren't in scope for this slice.
    if !entry.variadic && coerced.iter().any(|v| v.is_null()) {
        return Ok(Value::Null);
    }

    dispatch_function(entry.name, &coerced)
}

fn dispatch_function(name: &str, args: &[Value]) -> Result<Value, EvalError> {
    match name {
        "CRON" | "CRON_NEXT" | "CRON_OVERLAPS" => {
            super::runtime::value_functions::evaluate_cron_function(name, args)
                .map_err(|reason| EvalError::CronFailed(format!("{name}: {reason}")))
        }
        "TEMPERATURE" | "TEMPERATURE_UNIT" | "TEMPERATURE_VALUE" => {
            super::runtime::value_functions::temperature_function(name, args).ok_or_else(|| {
                EvalError::UnknownFunction {
                    name: name.into(),
                    args: args.iter().map(Value::data_type).collect(),
                }
            })
        }
        "UPPER" => match &args[0] {
            Value::Text(s) => Ok(Value::Text(Arc::from(s.to_uppercase()))),
            other => Err(EvalError::UnknownFunction {
                name: name.to_string(),
                args: vec![other.data_type()],
            }),
        },
        "LOWER" => match &args[0] {
            Value::Text(s) => Ok(Value::Text(Arc::from(s.to_lowercase()))),
            other => Err(EvalError::UnknownFunction {
                name: name.to_string(),
                args: vec![other.data_type()],
            }),
        },
        "TRIM" => trim_function(name, args, true, true),
        "LTRIM" => trim_function(name, args, true, false),
        "RTRIM" => trim_function(name, args, false, true),
        "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" => match &args[0] {
            Value::Text(s) => Ok(Value::Integer(s.chars().count() as i64)),
            other => Err(EvalError::UnknownFunction {
                name: name.to_string(),
                args: vec![other.data_type()],
            }),
        },
        "STRPOS" => super::runtime::text::postgres_text_search(name, args).ok_or_else(|| {
            EvalError::UnknownFunction {
                name: name.into(),
                args: args.iter().map(Value::data_type).collect(),
            }
        }),
        "ASCII" | "CHR" | "TRANSLATE" | "SPLIT_PART" => {
            super::runtime::text::postgres_text_function(name, args)
                .map_err(EvalError::InvalidTextFunctionArgument)?
                .ok_or_else(|| EvalError::UnknownFunction {
                    name: name.into(),
                    args: args.iter().map(Value::data_type).collect(),
                })
        }
        "OCTET_LENGTH" => match &args[0] {
            Value::Text(s) => Ok(Value::Integer(s.len() as i64)),
            Value::Blob(b) => Ok(Value::Integer(b.len() as i64)),
            other => Err(EvalError::UnknownFunction {
                name: name.to_string(),
                args: vec![other.data_type()],
            }),
        },
        "CONCAT" => {
            let mut out = String::new();
            for arg in args {
                match arg {
                    Value::Null => {}
                    Value::Text(value) => out.push_str(value),
                    _ => {
                        return Err(EvalError::UnknownFunction {
                            name: name.to_string(),
                            args: args.iter().map(Value::data_type).collect(),
                        })
                    }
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
            other => Err(EvalError::UnknownFunction {
                name: name.to_string(),
                args: vec![other.data_type()],
            }),
        },
        "SQRT" => unary_math(name, args, |x| {
            if x < 0.0 {
                return Err("input must be greater than or equal to zero");
            }
            Ok(x.sqrt())
        }),
        "POWER" | "POW" => binary_math(name, args, |base, exp| Ok(base.powf(exp))),
        "EXP" => unary_math(name, args, |x| Ok(x.exp())),
        "LN" => unary_math(name, args, |x| {
            if x <= 0.0 {
                return Err("input must be greater than zero");
            }
            Ok(x.ln())
        }),
        "LOG" if args.len() == 1 => unary_math(name, args, |x| {
            if x <= 0.0 {
                return Err("input must be greater than zero");
            }
            Ok(x.log10())
        }),
        "LOG" => binary_math(name, args, |base, x| {
            if base <= 0.0 {
                return Err("base must be greater than zero");
            }
            if base == 1.0 {
                return Err("base must not equal one");
            }
            if x <= 0.0 {
                return Err("input must be greater than zero");
            }
            Ok(x.log(base))
        }),
        "LOG10" => unary_math(name, args, |x| {
            if x <= 0.0 {
                return Err("input must be greater than zero");
            }
            Ok(x.log10())
        }),
        "SIN" => unary_math(name, args, |x| Ok(x.sin())),
        "COS" => unary_math(name, args, |x| Ok(x.cos())),
        "TAN" => unary_math(name, args, |x| Ok(x.tan())),
        "ASIN" | "ARCSIN" => unary_math(name, args, |x| {
            if !(-1.0..=1.0).contains(&x) {
                return Err("input must be between -1 and 1");
            }
            Ok(x.asin())
        }),
        "ACOS" | "ARCCOS" => unary_math(name, args, |x| {
            if !(-1.0..=1.0).contains(&x) {
                return Err("input must be between -1 and 1");
            }
            Ok(x.acos())
        }),
        "ATAN" | "ARCTAN" => unary_math(name, args, |x| Ok(x.atan())),
        "ATAN2" => binary_math(name, args, |y, x| Ok(y.atan2(x))),
        "COT" => unary_math(name, args, |x| {
            let tan = x.tan();
            if tan == 0.0 {
                return Err("input must not produce zero tangent");
            }
            Ok(1.0 / tan)
        }),
        "DEGREES" => unary_math(name, args, |x| Ok(x.to_degrees())),
        "RADIANS" => unary_math(name, args, |x| Ok(x.to_radians())),
        "ROUND" => unary_math(name, args, |x| Ok(x.round())),
        "FLOOR" => unary_math(name, args, |x| Ok(x.floor())),
        "CEIL" => unary_math(name, args, |x| Ok(x.ceil())),
        "GEO_DISTANCE" | "HAVERSINE" => {
            let coords = match args {
                [Value::GeoPoint(lat1, lon1), Value::GeoPoint(lat2, lon2)] => Some((
                    crate::geo::micro_to_deg(*lat1),
                    crate::geo::micro_to_deg(*lon1),
                    crate::geo::micro_to_deg(*lat2),
                    crate::geo::micro_to_deg(*lon2),
                )),
                [a, b, c, d] => {
                    let f = |v: &Value| match v {
                        Value::Float(x) => Some(*x),
                        Value::Integer(x) | Value::BigInt(x) => Some(*x as f64),
                        Value::UnsignedInteger(x) => Some(*x as f64),
                        _ => None,
                    };
                    match (f(a), f(b), f(c), f(d)) {
                        (Some(lat1), Some(lon1), Some(lat2), Some(lon2)) => {
                            Some((lat1, lon1, lat2, lon2))
                        }
                        _ => None,
                    }
                }
                _ => None,
            };
            match coords {
                Some((lat1, lon1, lat2, lon2)) => Ok(Value::Float(crate::geo::haversine_km(
                    lat1, lon1, lat2, lon2,
                ))),
                None => Err(EvalError::UnknownFunction {
                    name: name.to_string(),
                    args: args.iter().map(Value::data_type).collect(),
                }),
            }
        }
        "PI" => checked_math_result(name, std::f64::consts::PI),
        // Functions whose runtime body the slice doesn't yet cover
        // surface as UnknownFunction with the resolved arg types so
        // callers can see the catalog matched but the dispatch
        // didn't. Subsequent slices fill in CONCAT, time functions, …
        other => Err(EvalError::UnknownFunction {
            name: other.to_string(),
            args: args.iter().map(|v| v.data_type()).collect(),
        }),
    }
}

fn trim_function(name: &str, args: &[Value], left: bool, right: bool) -> Result<Value, EvalError> {
    if args.len() != 1 {
        return Err(EvalError::UnknownFunction {
            name: name.to_string(),
            args: args.iter().map(|v| v.data_type()).collect(),
        });
    }

    match &args[0] {
        Value::Text(s) => {
            let trimmed = match (left, right) {
                (true, true) => s.trim(),
                (true, false) => s.trim_start(),
                (false, true) => s.trim_end(),
                (false, false) => s,
            };
            Ok(Value::Text(Arc::from(trimmed)))
        }
        other => Err(EvalError::UnknownFunction {
            name: name.to_string(),
            args: vec![other.data_type()],
        }),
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
        if equals_list_value(&needle, candidate)? {
            return Ok(Value::Boolean(!negated));
        }
    }
    if saw_null {
        return Ok(Value::Null);
    }
    Ok(Value::Boolean(negated))
}

/// The equality of `IN` in a filter: `7` equals `7.0`, and a date equals its
/// text. With `NOT IN`, a value that is not found selects the row.
fn equals_list_value(needle: &Value, candidate: Value) -> Result<bool, EvalError> {
    let is_hidden = |value: &Value| matches!(value, Value::Secret(_) | Value::Password(_));
    if is_hidden(needle) || is_hidden(&candidate) {
        return Ok(*needle == candidate);
    }
    refuse_unnamed_variant(needle, &candidate)?;
    let candidate = text_beside_number(needle, candidate);
    Ok(super::runtime::values::runtime_values_equal(
        needle, &candidate,
    ))
}

/// An ENUM value is a place in the list of its type. Without the names, `NOT IN`
/// would select every row.
fn refuse_unnamed_variant(left: &Value, right: &Value) -> Result<(), EvalError> {
    let is_variant = |value: &Value| matches!(value, Value::EnumValue(_));
    if is_variant(left) == is_variant(right) {
        return Ok(());
    }
    Err(EvalError::OperatorMismatch {
        op: BinOp::Eq,
        lhs: left.data_type(),
        rhs: right.data_type(),
    })
}

/// Text next to a number, as the number that it says.
fn text_beside_number(number: &Value, value: Value) -> Value {
    let read = match (number, &value) {
        (
            Value::Integer(_) | Value::UnsignedInteger(_) | Value::BigInt(_) | Value::Float(_),
            Value::Text(text),
        ) => reddb_types::value_compare::text_as_type(text, number.data_type()),
        _ => None,
    };
    read.unwrap_or(value)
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
    if v.is_null() || (lo.is_null() && hi.is_null()) {
        return Ok(Value::Null);
    }
    if lo.is_null() || hi.is_null() {
        if ![target, low, high]
            .into_iter()
            .any(super::runtime::filter::contains_json_function)
        {
            return Ok(Value::Null);
        }
        let (bound, op, outside) = if lo.is_null() {
            (hi, BinOp::Le, std::cmp::Ordering::Greater)
        } else {
            (lo, BinOp::Ge, std::cmp::Ordering::Less)
        };
        let bound = text_beside_number(&v, bound);
        let order = compare_values(&v, &bound).ok_or(EvalError::OperatorMismatch {
            op,
            lhs: v.data_type(),
            rhs: bound.data_type(),
        })?;
        return Ok(if order == outside {
            Value::Boolean(negated)
        } else {
            Value::Null
        });
    }
    let lo = text_beside_number(&v, lo);
    let hi = text_beside_number(&v, hi);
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

    fn lit(v: Value) -> Expr {
        Expr::Literal {
            value: v,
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

    fn empty_row() -> impl Row {
        |_field: &FieldRef| -> Option<Value> { None }
    }

    #[test]
    fn contains_descends_into_json_object_values() {
        // A derived component-detections array (#1275): CONTAINS must find
        // a label nested inside the object elements, not just top-level
        // array strings.
        let detections = br#"[{"label":"person","confidence":0.9,"bbox":[0,0,1,1]},
                              {"label":"car","confidence":0.7,"bbox":[1,1,2,2]}]"#;
        let json = Value::Json(detections.to_vec());
        assert!(value_contains(&json, "person"));
        assert!(value_contains(&json, "car"));
        assert!(!value_contains(&json, "bicycle"));
        // Keys are not matched — only the data.
        assert!(!value_contains(&json, "label"));
    }

    #[test]
    fn integer_addition_overflow_surfaces_as_eval_error() {
        let expr = binop(
            BinOp::Add,
            lit(Value::Integer(i64::MAX)),
            lit(Value::Integer(1)),
        );
        let err = evaluate(&expr, &empty_row()).unwrap_err();
        assert_eq!(err, EvalError::ArithmeticOverflow { op: BinOp::Add });
    }

    #[test]
    fn integer_multiplication_overflow_surfaces_as_eval_error() {
        let expr = binop(
            BinOp::Mul,
            lit(Value::Integer(i64::MAX)),
            lit(Value::Integer(2)),
        );
        let err = evaluate(&expr, &empty_row()).unwrap_err();
        assert_eq!(err, EvalError::ArithmeticOverflow { op: BinOp::Mul });
    }

    #[test]
    fn integer_subtraction_overflow_surfaces_as_eval_error() {
        let expr = binop(
            BinOp::Sub,
            lit(Value::Integer(i64::MIN)),
            lit(Value::Integer(1)),
        );
        let err = evaluate(&expr, &empty_row()).unwrap_err();
        assert_eq!(err, EvalError::ArithmeticOverflow { op: BinOp::Sub });
    }

    #[test]
    fn unary_neg_overflow_on_min_int_surfaces_as_eval_error() {
        let expr = Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand: Box::new(lit(Value::Integer(i64::MIN))),
            span: Span::synthetic(),
        };
        let err = evaluate(&expr, &empty_row()).unwrap_err();
        assert_eq!(err, EvalError::ArithmeticOverflow { op: BinOp::Sub });
    }

    #[test]
    fn null_propagates_through_arithmetic() {
        let expr = binop(BinOp::Add, lit(Value::Null), lit(Value::Integer(7)));
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Null);
    }

    #[test]
    fn null_propagates_through_comparison() {
        let expr = binop(BinOp::Lt, lit(Value::Integer(1)), lit(Value::Null));
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Null);
    }

    #[test]
    fn null_propagates_through_concat() {
        let expr = binop(
            BinOp::Concat,
            lit(Value::Text(Arc::from("hi"))),
            lit(Value::Null),
        );
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Null);
    }

    #[test]
    fn three_valued_and_returns_false_when_one_side_false_even_with_null() {
        let expr = binop(BinOp::And, lit(Value::Null), lit(Value::Boolean(false)));
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Boolean(false));
    }

    #[test]
    fn three_valued_or_returns_true_when_one_side_true_even_with_null() {
        let expr = binop(BinOp::Or, lit(Value::Null), lit(Value::Boolean(true)));
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Boolean(true));
    }

    #[test]
    fn three_valued_and_returns_null_for_null_and_true() {
        let expr = binop(BinOp::And, lit(Value::Null), lit(Value::Boolean(true)));
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Null);
    }

    #[test]
    fn implicit_cast_triggers_for_decimal_plus_integer() {
        // Operator catalog has +(Decimal, Decimal) -> Decimal as
        // the only overload that survives coercion (no Decimal ->
        // numeric implicit casts exist in the cast catalog). The
        // spine therefore inserts an Integer -> Decimal cast on
        // the rhs and dispatches the Decimal addition.
        // parse_decimal scales by 10^4, so Integer(2) coerces to
        // Decimal(20000) and Decimal(10000) + Decimal(20000) =
        // Decimal(30000) (fixed-point 3.0000).
        let expr = binop(
            BinOp::Add,
            lit(Value::Decimal(10000)),
            lit(Value::Integer(2)),
        );
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Decimal(30000));
    }

    #[test]
    fn whole_numbers_of_different_types_are_calculated_exactly() {
        let edge = 1i64 << 53;
        let int = Value::Integer;
        let big = Value::BigInt;
        let unsigned = Value::UnsignedInteger;
        for (op, l, r, expected) in [
            (BinOp::Add, int(1), big(edge), Some(big(edge + 1))),
            (BinOp::Sub, big(-edge), int(1), Some(big(-edge - 1))),
            (BinOp::Mul, big(edge + 1), int(3), Some(big(3 * edge + 3))),
            (BinOp::Mod, big(edge + 1), int(2), Some(big(1))),
            (BinOp::Mod, big(i64::MIN), int(-1), Some(big(0))),
            (BinOp::Add, unsigned(1), int(edge), Some(int(edge + 1))),
            (
                BinOp::Sub,
                unsigned(u64::MAX),
                int(1),
                Some(unsigned(u64::MAX - 1)),
            ),
            (BinOp::Sub, unsigned(1), unsigned(2), Some(int(-1))),
            (BinOp::Add, big(i64::MAX), int(1), None),
            (BinOp::Mul, unsigned(u64::MAX), unsigned(u64::MAX), None),
        ] {
            let result = evaluate(&binop(op, lit(l.clone()), lit(r.clone())), &empty_row());
            let expected = expected.ok_or(EvalError::ArithmeticOverflow { op });
            assert_eq!(result, expected, "{l:?} {op:?} {r:?}");
        }
    }

    #[test]
    fn integer_predicates_preserve_precision_across_signed_and_unsigned_boundaries() {
        let mut values = Vec::new();
        for number in [
            i64::MIN,
            -1,
            0,
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            i64::MAX,
        ] {
            values.push((Value::Integer(number), i128::from(number)));
            values.push((Value::BigInt(number), i128::from(number)));
        }
        for number in [
            0,
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            i64::MAX as u64,
            u64::MAX - 1,
            u64::MAX,
        ] {
            values.push((Value::UnsignedInteger(number), i128::from(number)));
        }
        for (left, left_exact) in &values {
            for (right, right_exact) in &values {
                for (operator, expected) in [
                    (BinOp::Eq, left_exact == right_exact),
                    (BinOp::Ne, left_exact != right_exact),
                    (BinOp::Lt, left_exact < right_exact),
                    (BinOp::Le, left_exact <= right_exact),
                    (BinOp::Gt, left_exact > right_exact),
                    (BinOp::Ge, left_exact >= right_exact),
                ] {
                    let expression = binop(operator, lit(left.clone()), lit(right.clone()));
                    assert_eq!(
                        evaluate(&expression, &empty_row())
                            .expect("integer comparison is supported"),
                        Value::Boolean(expected),
                        "{left:?} {operator:?} {right:?}"
                    );
                }
                for negated in [false, true] {
                    let expected = (*left_exact == *right_exact) != negated;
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
                    for expression in [membership, interval] {
                        assert_eq!(
                            evaluate(&expression, &empty_row())
                                .expect("integer predicate is supported"),
                            Value::Boolean(expected),
                            "{expression:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn implicit_cast_promotes_integer_to_float_for_float_addition() {
        // The catalog has +(Integer, Float) -> Float as a direct
        // entry, so no actual coercion is inserted, but the result
        // must still be Float.
        let expr = binop(BinOp::Add, lit(Value::Integer(2)), lit(Value::Float(0.5)));
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Float(2.5));
    }

    #[test]
    fn integer_division_truncates_towards_zero() {
        let cases = [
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
        ];
        for (lhs, rhs, expected) in cases {
            let expr = binop(BinOp::Div, lit(lhs), lit(rhs));
            assert_eq!(evaluate(&expr, &empty_row()), Ok(expected));
        }
    }

    #[test]
    fn integer_division_overflow_is_eval_error() {
        let expr = binop(
            BinOp::Div,
            lit(Value::BigInt(i64::MIN)),
            lit(Value::Integer(-1)),
        );
        assert_eq!(
            evaluate(&expr, &empty_row()),
            Err(EvalError::ArithmeticOverflow { op: BinOp::Div })
        );
    }

    #[test]
    fn division_by_zero_is_eval_error() {
        let expr = binop(BinOp::Div, lit(Value::Integer(7)), lit(Value::Integer(0)));
        let err = evaluate(&expr, &empty_row()).unwrap_err();
        assert_eq!(err, EvalError::DivisionByZero);
    }

    #[test]
    fn unknown_function_surfaces_as_eval_error() {
        let expr = Expr::FunctionCall {
            name: "no_such_fn".to_string(),
            args: vec![lit(Value::Integer(1))],
            span: Span::synthetic(),
        };
        let err = evaluate(&expr, &empty_row()).unwrap_err();
        match err {
            EvalError::UnknownFunction { name, args } => {
                assert_eq!(name, "no_such_fn");
                assert_eq!(args, vec![DataType::Integer]);
            }
            other => panic!("expected UnknownFunction, got {other:?}"),
        }
    }

    #[test]
    fn coalesce_returns_first_non_null() {
        let expr = Expr::FunctionCall {
            name: "COALESCE".to_string(),
            args: vec![
                lit(Value::Null),
                lit(Value::Null),
                lit(Value::Integer(42)),
                lit(Value::Integer(99)),
            ],
            span: Span::synthetic(),
        };
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Integer(42));
    }

    #[test]
    fn coalesce_all_null_returns_null() {
        let expr = Expr::FunctionCall {
            name: "COALESCE".to_string(),
            args: vec![lit(Value::Null), lit(Value::Null)],
            span: Span::synthetic(),
        };
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Null);
    }

    #[test]
    fn variadic_concat_owns_null_semantics() {
        let expr = Expr::FunctionCall {
            name: "CONCAT".to_string(),
            args: vec![
                lit(Value::Text(Arc::from("red"))),
                lit(Value::Null),
                lit(Value::Text(Arc::from("db"))),
            ],
            span: Span::synthetic(),
        };
        let value = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(value, Value::Text(Arc::from("reddb")));
    }

    #[test]
    fn upper_lower_dispatch_through_function_catalog() {
        let expr = Expr::FunctionCall {
            name: "UPPER".to_string(),
            args: vec![lit(Value::Text(Arc::from("hello")))],
            span: Span::synthetic(),
        };
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Text(Arc::from("HELLO")));
    }

    #[test]
    fn length_of_null_propagates() {
        let expr = Expr::FunctionCall {
            name: "LENGTH".to_string(),
            args: vec![lit(Value::Null)],
            span: Span::synthetic(),
        };
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Null);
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
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Integer(2));
    }

    #[test]
    fn case_falls_through_to_else_when_no_branch_matches() {
        let expr = Expr::Case {
            branches: vec![(lit(Value::Boolean(false)), lit(Value::Integer(1)))],
            else_: Some(Box::new(lit(Value::Integer(99)))),
            span: Span::synthetic(),
        };
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Integer(99));
    }

    #[test]
    fn case_returns_null_when_no_branch_matches_and_no_else() {
        let expr = Expr::Case {
            branches: vec![(lit(Value::Boolean(false)), lit(Value::Integer(1)))],
            else_: None,
            span: Span::synthetic(),
        };
        let v = evaluate(&expr, &empty_row()).unwrap();
        assert_eq!(v, Value::Null);
    }

    #[test]
    fn is_null_handles_null_and_non_null() {
        let null_expr = Expr::IsNull {
            operand: Box::new(lit(Value::Null)),
            negated: false,
            span: Span::synthetic(),
        };
        assert_eq!(
            evaluate(&null_expr, &empty_row()).unwrap(),
            Value::Boolean(true)
        );

        let non_null_expr = Expr::IsNull {
            operand: Box::new(lit(Value::Integer(7))),
            negated: false,
            span: Span::synthetic(),
        };
        assert_eq!(
            evaluate(&non_null_expr, &empty_row()).unwrap(),
            Value::Boolean(false)
        );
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
        assert_eq!(evaluate(&expr, &empty_row()).unwrap(), Value::Boolean(true));
    }

    #[test]
    fn in_list_match_and_miss() {
        let hit = Expr::InList {
            target: Box::new(lit(Value::Integer(2))),
            values: vec![
                lit(Value::Integer(1)),
                lit(Value::Integer(2)),
                lit(Value::Integer(3)),
            ],
            negated: false,
            span: Span::synthetic(),
        };
        assert_eq!(evaluate(&hit, &empty_row()).unwrap(), Value::Boolean(true));

        let miss = Expr::InList {
            target: Box::new(lit(Value::Integer(99))),
            values: vec![lit(Value::Integer(1)), lit(Value::Integer(2))],
            negated: false,
            span: Span::synthetic(),
        };
        assert_eq!(
            evaluate(&miss, &empty_row()).unwrap(),
            Value::Boolean(false)
        );
    }

    #[test]
    fn column_lookup_walks_field_ref() {
        let row = |field: &FieldRef| -> Option<Value> {
            match field {
                FieldRef::TableColumn { table, column } if table == "t" && column == "x" => {
                    Some(Value::Integer(11))
                }
                _ => None,
            }
        };
        let expr = Expr::Column {
            field: FieldRef::TableColumn {
                table: "t".to_string(),
                column: "x".to_string(),
            },
            span: Span::synthetic(),
        };
        assert_eq!(evaluate(&expr, &row).unwrap(), Value::Integer(11));
    }

    #[test]
    fn missing_column_surfaces_unknown_column() {
        let row = |_: &FieldRef| -> Option<Value> { None };
        let expr = Expr::Column {
            field: FieldRef::TableColumn {
                table: "t".to_string(),
                column: "missing".to_string(),
            },
            span: Span::synthetic(),
        };
        let err = evaluate(&expr, &row).unwrap_err();
        match err {
            EvalError::UnknownColumn(_) => {}
            other => panic!("expected UnknownColumn, got {other:?}"),
        }
    }

    #[test]
    fn parameter_without_bind_is_eval_error() {
        let expr = Expr::Parameter {
            index: 1,
            span: Span::synthetic(),
        };
        let err = evaluate(&expr, &empty_row()).unwrap_err();
        assert_eq!(err, EvalError::UnboundParameter(1));
    }

    #[test]
    fn a_subquery_that_did_not_run_is_an_error_in_every_condition() {
        let subquery = Expr::Subquery {
            query: reddb_rql::ast::ExprSubquery {
                query: Box::new(reddb_rql::ast::QueryExpr::Table(
                    reddb_rql::ast::TableQuery::new("orders"),
                )),
            },
            span: Span::synthetic(),
        };
        let in_list = |negated| Expr::InList {
            target: Box::new(lit(Value::Integer(1))),
            values: vec![subquery.clone()],
            negated,
            span: Span::synthetic(),
        };
        for condition in [
            subquery.clone(),
            in_list(false),
            in_list(true),
            binop(BinOp::Ne, lit(Value::Integer(1)), subquery.clone()),
            Expr::UnaryOp {
                op: UnaryOp::Not,
                operand: Box::new(in_list(false)),
                span: Span::synthetic(),
            },
        ] {
            assert!(
                matches!(
                    evaluate(&condition, &empty_row()),
                    Err(EvalError::ExistsFailed(_))
                ),
                "{condition:?}"
            );
        }
    }

    #[test]
    fn cast_integer_to_text_uses_explicit_path() {
        let expr = Expr::Cast {
            inner: Box::new(lit(Value::Integer(42))),
            target: DataType::Text,
            span: Span::synthetic(),
        };
        assert_eq!(
            evaluate(&expr, &empty_row()).unwrap(),
            Value::Text(Arc::from("42"))
        );
    }

    #[test]
    fn concat_formats_values_without_changing_other_operators() {
        for (value, text) in [
            (Value::BigInt(9_007_199_254_740_993), "9007199254740993"),
            (Value::UnsignedInteger(u64::MAX), "18446744073709551615"),
            (Value::Float(2.5), "2.5"),
            (Value::Decimal(-12_300), "-1.2300"),
            (Value::Boolean(false), "false"),
            (Value::Date(0), "1970-01-01"),
            (Value::Blob(vec![1]), "<blob 1 bytes>"),
            (Value::Array(vec![Value::Integer(7)]), "[7]"),
        ] {
            let expr = binop(
                BinOp::Concat,
                lit(value.clone()),
                binop(BinOp::Concat, lit(Value::text("/")), lit(value)),
            );
            assert_eq!(
                evaluate(&expr, &empty_row()).unwrap(),
                Value::text(format!("{text}/{text}"))
            );
        }
        for (op, value) in [
            (BinOp::Add, Value::Integer(7)),
            (BinOp::Concat, Value::Secret(Vec::new())),
            (BinOp::Concat, Value::Password(String::new())),
        ] {
            let expr = binop(op, lit(Value::text("x")), lit(value));
            assert!(matches!(
                evaluate(&expr, &empty_row()),
                Err(EvalError::OperatorMismatch { .. })
            ));
        }
    }

    #[test]
    fn concat_returns_text() {
        let expr = binop(
            BinOp::Concat,
            lit(Value::Text(Arc::from("foo"))),
            lit(Value::Text(Arc::from("bar"))),
        );
        assert_eq!(
            evaluate(&expr, &empty_row()).unwrap(),
            Value::Text(Arc::from("foobar"))
        );
    }

    #[test]
    fn histogram_scalar_functions_validate_and_preserve_empty_nulls() {
        use super::super::runtime::histogram::ExplicitBucketHistogram;

        let call = |name: &str, args: Vec<Expr>| Expr::FunctionCall {
            name: name.to_string(),
            args,
            span: Span::synthetic(),
        };

        // Empty histogram returns NULL for quantile/mean (never 0.0) and 0 for count.
        let empty = ExplicitBucketHistogram::new(vec![10.0, 50.0, 100.0]).expect("empty hist");
        let empty_blob = Value::Blob(empty.encode_binary());
        assert_eq!(
            evaluate(
                &call(
                    "HISTOGRAM_QUANTILE",
                    vec![lit(empty_blob.clone()), lit(Value::Float(0.5))]
                ),
                &empty_row(),
            )
            .expect("empty quantile"),
            Value::Null
        );
        assert_eq!(
            evaluate(
                &call("HISTOGRAM_MEAN", vec![lit(empty_blob.clone())]),
                &empty_row()
            )
            .expect("empty mean"),
            Value::Null
        );
        assert_eq!(
            evaluate(
                &call("HISTOGRAM_COUNT", vec![lit(empty_blob.clone())]),
                &empty_row()
            )
            .expect("empty count"),
            Value::Integer(0)
        );

        // NULL inputs propagate NULL.
        assert_eq!(
            evaluate(
                &call(
                    "HISTOGRAM_QUANTILE",
                    vec![lit(Value::Null), lit(Value::Float(0.5))]
                ),
                &empty_row(),
            )
            .expect("null blob quantile"),
            Value::Null
        );
        assert_eq!(
            evaluate(
                &call("HISTOGRAM_MEAN", vec![lit(Value::Null)]),
                &empty_row()
            )
            .expect("null mean"),
            Value::Null
        );
        assert_eq!(
            evaluate(
                &call("HISTOGRAM_COUNT", vec![lit(Value::Null)]),
                &empty_row()
            )
            .expect("null count"),
            Value::Null
        );

        // Populated histogram returns exact mean, count, and interpolated quantile.
        let mut populated =
            ExplicitBucketHistogram::new(vec![10.0, 50.0, 100.0]).expect("populated hist");
        for obs in [5.0, 10.0, 30.0, 80.0] {
            populated.observe(obs).expect("observe");
        }
        let blob = Value::Blob(populated.encode_binary());
        assert_eq!(
            evaluate(
                &call("HISTOGRAM_COUNT", vec![lit(blob.clone())]),
                &empty_row()
            )
            .expect("count"),
            Value::Integer(4)
        );
        assert_eq!(
            evaluate(
                &call("HISTOGRAM_MEAN", vec![lit(blob.clone())]),
                &empty_row()
            )
            .expect("mean"),
            Value::Float(31.25)
        );
        assert_eq!(
            evaluate(
                &call(
                    "HISTOGRAM_QUANTILE",
                    vec![lit(blob.clone()), lit(Value::Float(0.5))]
                ),
                &empty_row(),
            )
            .expect("p50"),
            Value::Float(populated.quantile(0.5).expect("q").expect("some"))
        );

        // Fail-closed on corrupt RHB1 bytes, out-of-range q, NaN q, and non-blob inputs.
        let corrupt = Value::Blob(b"NOPE_BAD_HIST".to_vec());
        for bad_expr in [
            call(
                "HISTOGRAM_QUANTILE",
                vec![lit(corrupt.clone()), lit(Value::Float(0.5))],
            ),
            call("HISTOGRAM_MEAN", vec![lit(corrupt.clone())]),
            call("HISTOGRAM_COUNT", vec![lit(corrupt)]),
            call(
                "HISTOGRAM_QUANTILE",
                vec![lit(blob.clone()), lit(Value::Float(-0.01))],
            ),
            call(
                "HISTOGRAM_QUANTILE",
                vec![lit(blob.clone()), lit(Value::Float(1.01))],
            ),
            call(
                "HISTOGRAM_QUANTILE",
                vec![lit(blob), lit(Value::Float(f64::NAN))],
            ),
            call("HISTOGRAM_MEAN", vec![lit(Value::Integer(7))]),
            call("HISTOGRAM_COUNT", vec![lit(Value::Text(Arc::from("x")))]),
        ] {
            assert!(
                matches!(
                    evaluate(&bad_expr, &empty_row()),
                    Err(EvalError::HistogramFailed(_))
                ),
                "expected HistogramFailed for {bad_expr:?}"
            );
        }
    }
}
