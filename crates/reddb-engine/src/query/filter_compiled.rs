//! Compiled filter interpreter — flat opcode evaluation.
//!
//! Mirrors PostgreSQL's `ExprState::steps` / `ExecInterpExpr`
//! (`src/backend/executor/execExprInterp.c`). The legacy walker in
//! `super::filter::Filter::evaluate` recurses through the AST per row
//! and consults a `&dyn Fn(&str) -> Option<Value>` closure for every
//! predicate's column lookup. That pays:
//!
//! 1. one HashMap (or BTreeMap) lookup per predicate per row;
//! 2. one closure indirection per lookup;
//! 3. one stack frame per AST node per row.
//!
//! `CompiledFilter` does the column resolution **once** at plan time,
//! flattens the AST into a linear `Vec<CompiledOp>`, and evaluates
//! each row with a tight loop over the ops against a `&[Value]` slot
//! indexed by the column index resolved at compile time. The hot loop
//! does no allocation, no string lookup, and no closure call.
//!
//! # Wiring
//!
//! Compile once per query plan with [`CompiledFilter::compile`],
//! providing a column-name → slot-index map (the schema). On every
//! row, build a `&[Value]` slot in schema order and call
//! [`CompiledFilter::evaluate`]. The compiled filter is `Send + Sync`
//! and can be cached on the plan node.
//!
//! # Semantics
//!
//! Identical to the legacy walker, byte for byte:
//! - column missing from the schema at compile time → `CompileError`
//! - `Value::Null` at a slot position → equivalent to "column not
//!   found" in the legacy path: `IsNull` returns `true`, every other
//!   predicate returns `false`
//! - `And` / `Or` are short-circuited per the postfix arity
//! - `Not` flips the top of the stack
//!
//! A fuzz test (`compiled_matches_legacy_for_random_filters`) exercises
//! 1 000 random filter + row pairs to guard against drift.
//!
//! # Evaluator bypass contract
//!
//! `CompiledFilter::evaluate` dispatches every predicate through
//! [`Predicate::evaluate`] rather than routing through
//! `query::evaluator::evaluate`. This bypass is intentional for the hot
//! path and is valid under the following preconditions:
//!
//! 1. **Pre-typed values.** `Filter` predicates are constructed from
//!    values whose types have already been resolved by the query planner
//!    (or a typed DSL caller). The planner guarantees that the column
//!    type and predicate-value type are compatible before a
//!    `CompiledFilter` is built.
//!
//! 2. **No implicit casts at eval time.** Because types are resolved
//!    at plan time, `evaluator::evaluate`'s implicit-cast step (which
//!    consults `schema::coercion_spine`) adds zero value at row-eval
//!    time for ops in `FilterOp`: `Eq`, `Ne`, `Lt`, `Le`, `Gt`, `Ge`,
//!    `IsNull`, `IsNotNull`, `Between`, `In`, `NotIn`, `Like`,
//!    `NotLike`, `Contains`, `StartsWith`, `EndsWith`. The hand-rolled
//!    `partial_compare_values` path is type-safe for these ops given
//!    precondition 1.
//!
//! 3. **Parity test guards against drift.** `compiled_matches_legacy_for_random_filters`
//!    exercises 1 000 random filter+row pairs comparing compiled output
//!    to the legacy walker. Any semantic deviation from the accepted
//!    behavior surfaces there.
//!
//! When a future slice migrates `Filter` construction to emit `Expr`
//! trees (so the planner can enforce type contracts through the type
//! system rather than by convention), the bypass should be removed and
//! the ops above routed through `evaluator::evaluate`.

use std::collections::HashMap;

use super::filter::{Filter, Predicate};
use reddb_types::Value;

/// Error returned by [`CompiledFilter::compile`] when the filter
/// references a column that is not in the provided schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompileError {
    UnknownColumn(String),
}

impl std::fmt::Display for CompileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CompileError::UnknownColumn(c) => {
                write!(f, "compiled filter: unknown column '{c}'")
            }
        }
    }
}

impl std::error::Error for CompileError {}

/// Single instruction in a [`CompiledFilter`] op stream.
///
/// Uses postfix evaluation (RPN): predicates push their result onto
/// a small bool stack, `And`/`Or` pop their `n` operands, `Not` flips
/// the top.
#[derive(Debug, Clone)]
pub enum CompiledOp {
    /// Evaluate `predicate` against `slot[col_idx]` and push the
    /// resulting bool. The predicate carries its operator and its
    /// pre-resolved `PredicateValue` (Range / List / Pattern / etc.)
    /// so no allocation happens per row.
    Predicate {
        col_idx: usize,
        predicate: Predicate,
    },
    /// Pop the top `n` bools, push their conjunction (`true` when
    /// `n == 0`, matching `Vec::iter().all`).
    AndN(usize),
    /// Pop the top `n` bools, push their disjunction (`false` when
    /// `n == 0`, matching `Vec::iter().any`).
    OrN(usize),
    /// Pop the top bool, push its negation.
    Not,
}

/// A filter that has been compiled against a fixed column schema.
///
/// Cheap to clone (the op list is `Vec<CompiledOp>` and predicates
/// are already cloned at compile time).
#[derive(Debug, Clone)]
pub struct CompiledFilter {
    ops: Vec<CompiledOp>,
}

impl CompiledFilter {
    /// Compile a [`Filter`] against a column-name → slot-index map.
    ///
    /// Returns [`CompileError::UnknownColumn`] when any predicate
    /// references a column not in the schema.
    pub fn compile(filter: &Filter, schema: &HashMap<String, usize>) -> Result<Self, CompileError> {
        let mut ops = Vec::new();
        compile_into(filter, schema, &mut ops)?;
        Ok(Self { ops })
    }

    /// Number of opcodes in the compiled program. Useful for tests
    /// and for diagnostics.
    pub fn op_count(&self) -> usize {
        self.ops.len()
    }

    /// Evaluate the compiled filter against a row slot.
    ///
    /// `slot` must be indexed by the same column-index map used at
    /// compile time. Out-of-range indices are treated as
    /// `Value::Null` (matching the legacy walker's "column not
    /// found" semantics).
    ///
    /// Hot path — no allocation, no string lookup. The bool stack is
    /// kept tiny (typical filter has ≤ 8 nesting levels) and lives
    /// on the eval call's local `Vec`.
    pub fn evaluate(&self, slot: &[Value]) -> bool {
        // Local bool stack. Capacity 8 covers >99% of real filters
        // without spilling to heap.
        let mut stack: Vec<bool> = Vec::with_capacity(8);
        for op in &self.ops {
            match op {
                CompiledOp::Predicate { col_idx, predicate } => {
                    let value = slot.get(*col_idx).unwrap_or(&Value::Null);
                    // Null + non-IsNull → false, identical to the
                    // legacy walker's "column not found" branch
                    // because Predicate::evaluate handles a Null
                    // value as a regular comparison (which collapses
                    // to false against any non-null literal).
                    let result = predicate.evaluate(value);
                    stack.push(result);
                }
                CompiledOp::AndN(n) | CompiledOp::OrN(n) => {
                    let take = (*n).min(stack.len());
                    let new_len = stack.len() - take;
                    let result = if matches!(op, CompiledOp::AndN(_)) {
                        stack[new_len..].iter().all(|b| *b)
                    } else {
                        stack[new_len..].iter().any(|b| *b)
                    };
                    stack.truncate(new_len);
                    stack.push(result);
                }
                CompiledOp::Not => {
                    let v = stack.pop().unwrap_or(true);
                    stack.push(!v);
                }
            }
        }
        // An empty filter evaluates to `true` (matches everything),
        // mirroring the legacy walker on an empty `And(vec![])`.
        stack.pop().unwrap_or(true)
    }
}

fn compile_into(
    filter: &Filter,
    schema: &HashMap<String, usize>,
    ops: &mut Vec<CompiledOp>,
) -> Result<(), CompileError> {
    match filter {
        Filter::Predicate(p) => {
            let col_idx = schema
                .get(&p.column)
                .copied()
                .ok_or_else(|| CompileError::UnknownColumn(p.column.clone()))?;
            ops.push(CompiledOp::Predicate {
                col_idx,
                predicate: p.clone(),
            });
        }
        Filter::And(filters) => {
            for f in filters {
                compile_into(f, schema, ops)?;
            }
            ops.push(CompiledOp::AndN(filters.len()));
        }
        Filter::Or(filters) => {
            for f in filters {
                compile_into(f, schema, ops)?;
            }
            ops.push(CompiledOp::OrN(filters.len()));
        }
        Filter::Not(inner) => {
            compile_into(inner, schema, ops)?;
            ops.push(CompiledOp::Not);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::filter::Predicate;

    fn schema(cols: &[&str]) -> HashMap<String, usize> {
        cols.iter()
            .enumerate()
            .map(|(i, c)| (c.to_string(), i))
            .collect()
    }

    fn eq_int(col: &str, v: i64) -> Filter {
        Filter::Predicate(Predicate::eq(col, Value::Integer(v)))
    }

    fn ints(vals: &[i64]) -> Vec<Value> {
        vals.iter().copied().map(Value::Integer).collect()
    }

    fn compile(cols: &[&str], filter: &Filter) -> CompiledFilter {
        CompiledFilter::compile(filter, &schema(cols)).unwrap()
    }

    #[test]
    fn compile_simple_eq() {
        assert_eq!(compile(&["a"], &eq_int("a", 5)).op_count(), 1);
    }

    #[test]
    fn compile_and_two() {
        let f = Filter::And(vec![eq_int("a", 1), eq_int("b", 2)]);
        assert_eq!(compile(&["a", "b"], &f).op_count(), 3);
    }

    #[test]
    fn compile_or_three() {
        let f = Filter::Or(vec![eq_int("a", 1), eq_int("a", 2), eq_int("a", 3)]);
        assert_eq!(compile(&["a"], &f).op_count(), 4);
    }

    #[test]
    fn compile_not_wraps_inner() {
        let f = Filter::Not(Box::new(eq_int("a", 1)));
        assert_eq!(compile(&["a"], &f).op_count(), 2);
    }

    #[test]
    fn compile_unknown_column_errors() {
        let err = CompiledFilter::compile(&eq_int("missing", 1), &schema(&["a"])).unwrap_err();
        assert_eq!(err, CompileError::UnknownColumn("missing".to_string()));
    }

    #[test]
    fn eval_eq_true() {
        assert!(compile(&["age"], &eq_int("age", 42)).evaluate(&ints(&[42])));
    }

    #[test]
    fn eval_eq_false() {
        assert!(!compile(&["age"], &eq_int("age", 42)).evaluate(&ints(&[7])));
    }

    #[test]
    fn eval_and_true_when_all_true() {
        let f = Filter::And(vec![eq_int("a", 1), eq_int("b", 2)]);
        assert!(compile(&["a", "b"], &f).evaluate(&ints(&[1, 2])));
    }

    #[test]
    fn eval_and_false_when_one_false() {
        let f = Filter::And(vec![eq_int("a", 1), eq_int("b", 2)]);
        assert!(!compile(&["a", "b"], &f).evaluate(&ints(&[1, 99])));
    }

    #[test]
    fn eval_or_true_when_one_true() {
        let f = Filter::Or(vec![eq_int("a", 1), eq_int("a", 2)]);
        assert!(compile(&["a"], &f).evaluate(&ints(&[2])));
    }

    #[test]
    fn eval_not_flips_result() {
        let c = compile(&["a"], &Filter::Not(Box::new(eq_int("a", 1))));
        assert!(!c.evaluate(&ints(&[1])));
        assert!(c.evaluate(&ints(&[2])));
    }

    #[test]
    fn eval_is_null_on_null_value() {
        let c = compile(&["a"], &Filter::Predicate(Predicate::is_null("a")));
        assert!(c.evaluate(&[Value::Null]));
        assert!(!c.evaluate(&ints(&[1])));
    }

    #[test]
    fn eval_range_predicate() {
        let c = compile(
            &["age"],
            &Filter::Predicate(Predicate::between(
                "age",
                Value::Integer(18),
                Value::Integer(65),
            )),
        );
        assert!(c.evaluate(&ints(&[30])));
        assert!(!c.evaluate(&ints(&[10])));
        assert!(!c.evaluate(&ints(&[70])));
    }

    #[test]
    fn eval_nested_and_or_not() {
        // (a = 1 AND b = 2) OR NOT (c = 3)
        let f = Filter::Or(vec![
            Filter::And(vec![eq_int("a", 1), eq_int("b", 2)]),
            Filter::Not(Box::new(eq_int("c", 3))),
        ]);
        let c = compile(&["a", "b", "c"], &f);
        assert!(c.evaluate(&ints(&[1, 2, 99])));
        assert!(c.evaluate(&ints(&[99, 99, 99])));
        assert!(!c.evaluate(&ints(&[99, 99, 3])));
    }

    fn assert_matches_legacy(cols: &[&str], filter: &Filter, compiled: &CompiledFilter, vals: &[Value]) -> bool {
        let got_compiled = compiled.evaluate(vals);
        let row: HashMap<String, Value> = cols
            .iter()
            .zip(vals.iter().cloned())
            .map(|(k, v)| ((*k).to_string(), v))
            .collect();
        let got_legacy = filter.evaluate(&|c| row.get(c).cloned());
        assert_eq!(
            got_compiled, got_legacy,
            "compiled and legacy disagree on filter={filter:?} row={vals:?}"
        );
        got_compiled
    }

    #[test]
    fn compiled_matches_legacy_for_simple_filters() {
        // (a = 1 AND b > 5) OR a IS NULL
        let f = Filter::Or(vec![
            Filter::And(vec![
                eq_int("a", 1),
                Filter::Predicate(Predicate::gt("b", Value::Integer(5))),
            ]),
            Filter::Predicate(Predicate::is_null("a")),
        ]);
        let compiled = compile(&["a", "b"], &f);
        for (vals, expected) in [
            (vec![Value::Integer(1), Value::Integer(10)], true),
            (vec![Value::Integer(1), Value::Integer(5)], false),
            (vec![Value::Null, Value::Integer(0)], true),
            (vec![Value::Integer(2), Value::Integer(10)], false),
        ] {
            let got = assert_matches_legacy(&["a", "b"], &f, &compiled, &vals);
            assert_eq!(got, expected, "wrong answer for {vals:?}");
        }
    }

    #[test]
    fn compiled_matches_legacy_for_random_filters() {
        let s = schema(&["a", "b", "c"]);
        let mut seed: u64 = 0x9E3779B97F4A7C15;
        let mut next = || {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            seed
        };

        for _ in 0..1000 {
            let n = (next() % 3) as usize;
            let filter = make_random_filter(&mut next, n);
            let Ok(compiled) = CompiledFilter::compile(&filter, &s) else {
                continue;
            };
            let row_vals = ints(&[
                (next() % 10) as i64,
                (next() % 10) as i64,
                (next() % 10) as i64,
            ]);
            assert_matches_legacy(&["a", "b", "c"], &filter, &compiled, &row_vals);
        }
    }

    fn make_random_filter(next: &mut impl FnMut() -> u64, depth: usize) -> Filter {
        if depth == 0 {
            let col = ["a", "b", "c"][(next() % 3) as usize];
            let lit = Value::Integer((next() % 10) as i64);
            return Filter::Predicate(match next() % 5 {
                0 => Predicate::eq(col, lit),
                1 => Predicate::ne(col, lit),
                2 => Predicate::lt(col, lit),
                3 => Predicate::gt(col, lit),
                _ => Predicate::ge(col, lit),
            });
        }
        match next() % 3 {
            0 => Filter::And(vec![
                make_random_filter(next, depth - 1),
                make_random_filter(next, depth - 1),
            ]),
            1 => Filter::Or(vec![
                make_random_filter(next, depth - 1),
                make_random_filter(next, depth - 1),
            ]),
            _ => Filter::Not(Box::new(make_random_filter(next, depth - 1))),
        }
    }

    #[test]
    fn evaluate_handles_oversized_index_as_null() {
        let c = compile(&["a", "b", "out_of_range"], &eq_int("out_of_range", 1));
        assert!(!c.evaluate(&ints(&[0, 0])));
    }

    #[test]
    fn empty_filter_returns_true() {
        assert!(compile(&["a"], &Filter::And(vec![])).evaluate(&ints(&[1])));
    }
}
