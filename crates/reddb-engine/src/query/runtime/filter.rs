//! Canonical WHERE traversal. The host owns expression effects and secret admission.
use super::field_resolution::*;
use super::is_universal_entity_source;
use super::values::{
    literal_beside_number, runtime_value_text, runtime_value_text_cow, table_column_name,
};
use crate::query::unified::UnifiedRecord;
use reddb_rql::ast::{CompareOp, Expr, FieldRef, Filter};
use reddb_types::{json::Value as JsonValue, Value};
use std::borrow::Cow;

/// Callbacks retain the native typed-evaluator fallback and secret policy.
/// Records/candidates must already have passed host visibility and authorization.
pub trait FilterHost {
    type Error;
    fn secret_query_input(&self, value: Value) -> Option<Value>;
    fn try_secret_query_input(&self, value: Value) -> Result<Option<Value>, Self::Error> {
        Ok(self.secret_query_input(value))
    }
    fn try_compare_values(
        &self,
        left: &Value,
        right: &Value,
        op: CompareOp,
    ) -> Result<bool, Self::Error> {
        Ok(super::values::compare_runtime_values(
            left,
            right,
            op,
            &|value| self.secret_query_input(value),
        ))
    }
    fn evaluate_expression(&self, expression: &Expr) -> Result<Option<Value>, Self::Error>;
    fn reject_non_boolean_predicate(&self) -> Result<Option<bool>, Self::Error> {
        Ok(None)
    }
}

pub fn evaluate_runtime_filter_result_with_host<H: FilterHost>(
    host: &H,
    record: &UnifiedRecord,
    filter: &Filter,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> Result<bool, H::Error> {
    evaluate_conditions(filter, &|filter| {
        if let Some((column, expected)) = reddb_rql::sql_lowering::boolean_column_test(filter) {
            return match host.evaluate_expression(column)? {
                Some(Value::Boolean(value)) => Ok(Some(value == expected)),
                Some(Value::Null) | None => Ok(None),
                Some(_) => host.reject_non_boolean_predicate(),
            };
        }
        match filter {
            Filter::CompareExpr {
                lhs,
                op: CompareOp::Eq,
                rhs,
            } if rhs.any_array_operand().is_some() => {
                let array = rhs.any_array_operand().expect("ANY operand checked");
                let left = host.evaluate_expression(lhs)?.unwrap_or(Value::Null);
                let array = host.evaluate_expression(array)?.unwrap_or(Value::Null);
                super::values::equal_any(&left, &array, |left, right| {
                    host.try_compare_values(left, right, CompareOp::Eq)
                })
            }
            // A side without a value makes the comparison unknown, so that a
            // NOT around it does not match every row.
            Filter::CompareExpr { lhs, op, rhs } => {
                let left = host.evaluate_expression(lhs)?;
                let right = host.evaluate_expression(rhs)?;
                let (Some(left), Some(right)) = (left, right) else {
                    return Ok(None);
                };
                if left.is_null() || right.is_null() {
                    return Ok(None);
                }
                let Some(left) = literal_beside_number(lhs, left, (rhs, &right)) else {
                    return Ok(Some(*op == CompareOp::Ne));
                };
                let Some(right) = literal_beside_number(rhs, right, (lhs, &left)) else {
                    return Ok(Some(*op == CompareOp::Ne));
                };
                host.try_compare_values(&left, &right, *op).map(Some)
            }
            _ => evaluate_column_condition(
                filter,
                &|field| {
                    let value = resolve_runtime_field(record, field, table_name, table_alias);
                    let value = value.map(|value| host.try_secret_query_input(value));
                    let value = value.transpose();
                    value.map(|value| value.flatten().map(Cow::Owned))
                },
                &|left, right, op| host.try_compare_values(left, right, op),
            ),
        }
    })
}

/// Whether a row passes the conditions that an outer `AND` joins. They are
/// tested in order, and the first that is not true ends the test, also when it
/// is unknown.
pub fn evaluate_conditions<E>(
    filter: &Filter,
    evaluate_leaf: &impl Fn(&Filter) -> Result<Option<bool>, E>,
) -> Result<bool, E> {
    match filter {
        Filter::And(left, right) => {
            Ok(evaluate_conditions(left, evaluate_leaf)?
                && evaluate_conditions(right, evaluate_leaf)?)
        }
        _ => Ok(evaluate_filter_truth(filter, evaluate_leaf)? == Some(true)),
    }
}

pub fn evaluate_filter_truth<E>(
    filter: &Filter,
    evaluate_leaf: &impl Fn(&Filter) -> Result<Option<bool>, E>,
) -> Result<Option<bool>, E> {
    let evaluate = |child| evaluate_filter_truth(child, evaluate_leaf);
    match filter {
        Filter::And(left, right) | Filter::Or(left, right) => {
            let decisive = matches!(filter, Filter::Or(..));
            let left = evaluate(left)?;
            if left == Some(decisive) {
                return Ok(left);
            }
            let right = evaluate(right)?;
            Ok(join_truths(decisive, left, right))
        }
        Filter::Not(inner) => evaluate(inner).map(|truth| truth.map(|value| !value)),
        _ => evaluate_leaf(filter),
    }
}

/// Join the truths of two conditions as SQL does: `decisive` is `true` for OR
/// and `false` for AND.
pub fn join_truths(decisive: bool, left: Option<bool>, right: Option<bool>) -> Option<bool> {
    if left == Some(decisive) || right == Some(decisive) {
        Some(decisive)
    } else {
        left.and(right)
    }
}

/// Whether a condition on columns holds. It is unknown when the row has no
/// value in a column, or when the condition compares with NULL. NOT keeps it
/// unknown, so such a row passes neither the condition nor its opposite.
///
/// `compare` never gets NULL.
pub fn evaluate_column_condition<'a, E>(
    filter: &Filter,
    column: &impl Fn(&FieldRef) -> Result<Option<Cow<'a, Value>>, E>,
    compare: &impl Fn(&Value, &Value, CompareOp) -> Result<bool, E>,
) -> Result<Option<bool>, E> {
    let known = |field: &FieldRef| -> Result<Option<Cow<'a, Value>>, E> {
        Ok(column(field)?.filter(|value| !value.is_null()))
    };
    let text = |field: &FieldRef, matches: &dyn Fn(&str) -> bool| -> Result<Option<bool>, E> {
        Ok(known(field)?
            .map(|value| runtime_value_text_cow(&value).is_some_and(|value| matches(&value))))
    };
    match filter {
        Filter::Compare { field, op, value } => {
            let Some(candidate) = known(field)?.filter(|_| !value.is_null()) else {
                return Ok(None);
            };
            match evaluate_metadata_field_compare(field, &candidate, *op, value) {
                Some(verdict) => Ok(Some(verdict)),
                None => compare(&candidate, value, *op).map(Some),
            }
        }
        Filter::CompareFields { left, op, right } => match (known(left)?, known(right)?) {
            (Some(left), Some(right)) => compare(&left, &right, *op).map(Some),
            _ => Ok(None),
        },
        Filter::IsNull(field) => Ok(Some(known(field)?.is_none())),
        Filter::IsNotNull(field) => Ok(Some(known(field)?.is_some())),
        // `NOT IN` of a subquery without rows accepts every row, NULL too.
        Filter::In { values, .. } if values.is_empty() => Ok(Some(false)),
        Filter::In { field, values } => {
            let Some(candidate) = known(field)? else {
                return Ok(None);
            };
            match evaluate_metadata_field_in(field, &candidate, values) {
                Some(verdict) => Ok(Some(verdict)),
                None => is_in_list(&candidate, values, compare),
            }
        }
        Filter::Between { field, low, high } => match known(field)? {
            Some(candidate) => is_between(&candidate, low, high, compare),
            None => Ok(None),
        },
        Filter::Like { field, pattern } => text(field, &|value| like_matches(value, pattern)),
        Filter::StartsWith { field, prefix } => text(field, &|value| value.starts_with(prefix)),
        Filter::EndsWith { field, suffix } => text(field, &|value| value.ends_with(suffix)),
        Filter::Contains { field, substring } => {
            Ok(known(field)?.map(|value| runtime_value_contains(&value, substring)))
        }
        Filter::And(..) | Filter::Or(..) | Filter::Not(..) | Filter::CompareExpr { .. } => {
            unreachable!("not a condition on columns")
        }
    }
}

/// `candidate IN (values)` for a value that is not NULL. NULL in the list could
/// be the value, so without a match the answer is unknown.
pub fn is_in_list<E>(
    candidate: &Value,
    values: &[Value],
    compare: &impl Fn(&Value, &Value, CompareOp) -> Result<bool, E>,
) -> Result<Option<bool>, E> {
    let mut has_null = false;
    for value in values {
        if value.is_null() {
            has_null = true;
        } else if compare(candidate, value, CompareOp::Eq)? {
            return Ok(Some(true));
        }
    }
    Ok((!has_null).then_some(false))
}

/// `candidate BETWEEN low AND high` for a value that is not NULL.
pub fn is_between<E>(
    candidate: &Value,
    low: &Value,
    high: &Value,
    compare: &impl Fn(&Value, &Value, CompareOp) -> Result<bool, E>,
) -> Result<Option<bool>, E> {
    let holds = |bound: &Value, op| {
        if bound.is_null() {
            return Ok(None);
        }
        compare(candidate, bound, op).map(Some)
    };
    let above = holds(low, CompareOp::Ge)?;
    if above == Some(false) {
        return Ok(above);
    }
    Ok(join_truths(false, above, holds(high, CompareOp::Le)?))
}

fn runtime_value_contains(value: &Value, needle: &str) -> bool {
    match value {
        Value::Array(values) => values
            .iter()
            .any(|value| runtime_value_contains(value, needle)),
        Value::Json(bytes) => {
            crate::serde_json::from_slice::<JsonValue>(bytes)
                .ok()
                .is_some_and(|json| json_value_contains(&json, needle))
                || String::from_utf8_lossy(bytes).contains(needle)
        }
        other => runtime_value_text(other).is_some_and(|value| value.contains(needle)),
    }
}

fn json_value_contains(value: &JsonValue, needle: &str) -> bool {
    match value {
        JsonValue::Array(values) => values
            .iter()
            .any(|value| json_value_contains(value, needle)),
        JsonValue::String(value) => value == needle,
        JsonValue::Integer(value) => value.to_string() == needle,
        JsonValue::Number(value) => value.to_string() == needle,
        JsonValue::Decimal(value) => value == needle,
        JsonValue::Bool(value) => value.to_string() == needle,
        JsonValue::Null | JsonValue::Object(_) => false,
    }
}

/// Map a legacy public-identity column name to its canonical rid-envelope
/// field. The rid-envelope refactor exposes identity under `rid` /
/// `collection` / `kind`, but WHERE/ORDER predicates written against the
/// older `entity_id` / `red_collection` / `red_kind` names must still
/// resolve. We only consult this alias when the literal column is absent
/// from the materialized record, so it never shadows a real user column and
/// never adds these names to `SELECT *` output (that stays envelope-clean).
pub fn evaluate_metadata_field_compare(
    field: &FieldRef,
    candidate: &Value,
    op: CompareOp,
    value: &Value,
) -> Option<bool> {
    let column = table_column_name(field)?;
    if !column.eq_ignore_ascii_case("red_capabilities") {
        if column.eq_ignore_ascii_case("red_entity_type") {
            let candidate = runtime_value_text(candidate).map(|item| item.to_ascii_lowercase())?;
            let value = runtime_value_text(value).map(|item| item.to_ascii_lowercase())?;
            return Some(match op {
                CompareOp::Eq => candidate == value,
                CompareOp::Ne => candidate != value,
                _ => false,
            });
        }

        return None;
    }

    let capability = runtime_value_text(value)?;
    let capabilities = runtime_value_text(candidate)?;
    let capabilities = capabilities
        .split(',')
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>();
    let target = capability.trim().to_ascii_lowercase();

    match op {
        CompareOp::Eq => Some(capabilities.iter().any(|value| value == &target)),
        CompareOp::Ne => Some(!capabilities.iter().any(|value| value == &target)),
        _ => None,
    }
}

pub fn evaluate_metadata_field_in(
    field: &FieldRef,
    candidate: &Value,
    values: &[Value],
) -> Option<bool> {
    let column = table_column_name(field)?;
    if !column.eq_ignore_ascii_case("red_capabilities") {
        if !column.eq_ignore_ascii_case("red_entity_type") {
            return None;
        }

        let candidate = runtime_value_text(candidate).map(|item| item.to_ascii_lowercase())?;

        for value in values {
            let Some(value) = runtime_value_text(value) else {
                continue;
            };
            if value.to_ascii_lowercase() == candidate {
                return Some(true);
            }
        }

        return Some(false);
    }

    let capabilities = runtime_value_text(candidate)?
        .split(',')
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>();

    if capabilities.is_empty() {
        return Some(false);
    }

    for value in values {
        let Some(value) = runtime_value_text(value) else {
            continue;
        };
        let value = value.trim().to_ascii_lowercase();
        if capabilities.iter().any(|candidate| candidate == &value) {
            return Some(true);
        }
    }
    Some(false)
}

/// Text conditions as functions, for the places that evaluate a condition as an
/// expression. They compare like the typed filters above, and NULL gives NULL.
pub(in crate::query) fn evaluate_text_predicate(name: &str, args: &[Value]) -> Option<Value> {
    let [value, pattern] = args else { return None };
    if value.is_null() || pattern.is_null() {
        return Some(Value::Null);
    }
    let (Some(value), Some(pattern)) = (
        runtime_value_text_cow(value),
        runtime_value_text_cow(pattern),
    ) else {
        return None;
    };
    let matched = match name {
        "LIKE" => like_matches(&value, &pattern),
        "ILIKE" => ilike_matches(&value, &pattern)?,
        "STARTS_WITH" => value.starts_with(pattern.as_ref()),
        "ENDS_WITH" => value.ends_with(pattern.as_ref()),
        _ => return None,
    };
    Some(Value::Boolean(matched))
}

fn ilike_matches(text: &str, pattern: &str) -> Option<bool> {
    let text: Vec<_> = text.to_lowercase().chars().collect();
    let pattern = pattern.to_lowercase();
    #[derive(PartialEq)]
    enum Pattern {
        Literal(char),
        One,
        Many,
    }
    let mut parts = Vec::new();
    let mut chars = pattern.chars();
    while let Some(character) = chars.next() {
        parts.push(match character {
            '%' => Pattern::Many,
            '_' => Pattern::One,
            '\\' => Pattern::Literal(chars.next().unwrap_or('\\')),
            other => Pattern::Literal(other),
        });
    }

    let (mut text_index, mut pattern_index) = (0, 0);
    let mut wildcard = None;
    let mut comparisons_left = 1_000_000usize;
    while let Some(&character) = text.get(text_index) {
        comparisons_left = comparisons_left.checked_sub(1)?;
        match parts.get(pattern_index) {
            Some(Pattern::One) => {
                text_index += 1;
                pattern_index += 1;
            }
            Some(Pattern::Literal(expected)) if *expected == character => {
                text_index += 1;
                pattern_index += 1;
            }
            Some(Pattern::Many) => {
                pattern_index += 1;
                wildcard = Some((text_index, pattern_index));
            }
            _ => {
                let Some((matched, resume)) = &mut wildcard else {
                    return Some(false);
                };
                *matched += 1;
                text_index = *matched;
                pattern_index = *resume;
            }
        }
    }
    Some(
        parts[pattern_index..]
            .iter()
            .all(|part| *part == Pattern::Many),
    )
}

pub fn like_matches(value: &str, pattern: &str) -> bool {
    like_matches_bytes(value.as_bytes(), pattern.as_bytes())
}

/// O(m × n) iterative LIKE matching — mirrors the Wildcards/Leetcode-44 DP
/// approach but without heap allocation. Replaces the recursive version which
/// was exponential on patterns with many `%` wildcards.
///
/// `%` matches any sequence of zero or more characters.
/// `_` matches exactly one character.
/// `\` takes the next character as it is, so `\%` is a percent sign. At the end of
/// the pattern it stands for itself.
/// All other bytes are literal.
pub fn like_matches_bytes(value: &[u8], pattern: &[u8]) -> bool {
    let (mut vi, mut pi) = (0usize, 0usize);
    // `star_vi` / `star_pi`: position after the last `%` wildcard seen.
    let (mut star_vi, mut star_pi) = (usize::MAX, usize::MAX);
    let literal = |pi: usize| match pattern.get(pi..)? {
        [b'\\', escaped, ..] => Some((*escaped, 2)),
        [byte, ..] => Some((*byte, 1)),
        [] => None,
    };

    while vi < value.len() {
        if pi < pattern.len() && pattern[pi] == b'%' {
            // Record position right after `%`; the `%` matches empty for now.
            // Checked first, because the value can contain a `%` too.
            star_vi = vi;
            star_pi = pi;
            pi += 1;
        } else if pi < pattern.len() && pattern[pi] == b'_' {
            // One character, which can take several bytes in UTF-8.
            vi += 1;
            while vi < value.len() && value[vi] & 0xC0 == 0x80 {
                vi += 1;
            }
            pi += 1;
        } else if let Some((_, length)) = literal(pi).filter(|(byte, _)| *byte == value[vi]) {
            vi += 1;
            pi += length;
        } else if star_pi != usize::MAX {
            // Backtrack: the `%` consumes one more value character.
            star_vi += 1;
            vi = star_vi;
            pi = star_pi + 1;
        } else {
            return false;
        }
    }

    // Consume trailing `%` wildcards in pattern.
    while pi < pattern.len() && pattern[pi] == b'%' {
        pi += 1;
    }

    pi == pattern.len()
}

pub fn resolve_filter_field(
    record: &UnifiedRecord,
    field: &FieldRef,
    table_name: Option<&str>,
    table_alias: Option<&str>,
    secret_input: &impl Fn(Value) -> Option<Value>,
) -> Option<Value> {
    resolve_runtime_field(record, field, table_name, table_alias).and_then(secret_input)
}

/// Resolve a typed evaluator field. Contract lookup runs only after a miss and
/// after document/foreign-alias handling, exactly as on the native read path.
pub fn resolve_filter_row_value(
    record: &UnifiedRecord,
    field: &FieldRef,
    table_name: Option<&str>,
    table_alias: Option<&str>,
    secret_input: &impl Fn(Value) -> Option<Value>,
    is_nullable: impl Fn(&str, &str) -> bool,
) -> Option<Value> {
    resolve_filter_field(record, field, table_name, table_alias, secret_input).or_else(|| {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if runtime_record_has_document_capability(record) {
            return Some(Value::Null);
        }
        if !table.is_empty() && !runtime_table_context_matches(table, table_name, table_alias) {
            return None;
        }
        let collection = table_name
            .filter(|name| !is_universal_entity_source(name))
            .or_else(|| match record.get("collection") {
                Some(Value::Text(name)) => Some(name.as_ref()),
                _ => None,
            })?;
        is_nullable(collection, column).then_some(Value::Null)
    })
}
