//! Constants of a select list.
//!
//! A constant is a column named `LIT:` and its text, and is read back by its
//! looks: `LIT:7` is an integer and `LIT:` is NULL. A value that would come back
//! different names its type: the text `'007'` is `LIT:@T:007` and the number
//! `2.0` is `LIT:@F:2`. Other types travel as a typed expression.
use crate::ast::{CompareOp, Expr, Filter, Projection};
use crate::sql_lowering::{case_condition_projection, render_projection_literal};
use reddb_types::Value;

const LITERAL: &str = "LIT:";
const TEXT: &str = "@T:";
const FLOAT: &str = "@F:";
const TYPED: &str = "__TYPED_LITERAL";

/// The projection of a constant that isn't a secret or a boolean.
pub(crate) fn projection_of(value: &Value) -> Projection {
    let text = render_projection_literal(value);
    let column = format!("{LITERAL}{text}");
    let same = match value {
        // These have always been read back as `Integer`.
        Value::UnsignedInteger(number) => i64::try_from(*number).is_ok(),
        Value::BigInt(_) => true,
        _ => decode_projection_literal(&column).as_ref() == Some(value),
    };
    match value {
        _ if same => Projection::Column(column),
        Value::Text(_) => Projection::Column(format!("{LITERAL}{TEXT}{text}")),
        Value::Float(_) => Projection::Column(format!("{LITERAL}{FLOAT}{text}")),
        _ => Projection::Function(
            TYPED.into(),
            vec![case_condition_projection(Expr::lit(value.clone()))],
        ),
    }
}

/// The value of a constant that travels as a typed expression.
pub fn typed_literal(projection: &Projection) -> Option<&Value> {
    let Projection::Function(name, args) = projection else {
        return None;
    };
    if name.split(':').next() != Some(TYPED) {
        return None;
    }
    let [Projection::Expression(filter, None)] = args.as_slice() else {
        return None;
    };
    match filter.as_ref() {
        Filter::CompareExpr {
            lhs: Expr::Literal { value, .. },
            op: CompareOp::Eq,
            rhs:
                Expr::Literal {
                    value: Value::Boolean(true),
                    ..
                },
        } if !matches!(value, Value::Secret(_)) => Some(value),
        _ => None,
    }
}

/// The text that names a constant which travels as a typed expression. Dates
/// have always been named after the expression instead.
pub fn literal_label(projection: &Projection) -> Option<String> {
    match typed_literal(projection)? {
        Value::Timestamp(_) | Value::TimestampMs(_) | Value::Cron(_) => None,
        value => Some(render_projection_literal(value)),
    }
}

/// The text of a constant column, without the name of its type.
pub fn literal_text(column: &str) -> Option<&str> {
    let literal = column.strip_prefix(LITERAL)?;
    let typed = literal
        .strip_prefix(TEXT)
        .or_else(|| literal.strip_prefix(FLOAT));
    Some(typed.unwrap_or(literal))
}

/// Decode the native legacy projection sentinel, including its text fallback.
/// This is intentionally not a JSON parser; quoted comma/bracket quirks remain
/// compatible with the native dispatcher. Composite nesting is bounded by the
/// canonical RQL JSON depth cap (root at depth zero).
pub fn decode_projection_literal(column: &str) -> Option<Value> {
    let literal = column.strip_prefix(LITERAL)?;
    if let Some(text) = literal.strip_prefix(TEXT) {
        return Some(Value::text(text));
    }
    if let Some(number) = literal.strip_prefix(FLOAT) {
        return number.parse().ok().map(Value::Float);
    }
    if literal.is_empty() {
        return Some(Value::Null);
    }
    if let Some(payload) = literal.strip_prefix("@RL:") {
        if let Some(value) = parse_rl_literal(payload, 0) {
            return Some(value);
        }
    }
    if let Ok(number) = literal.parse::<i64>() {
        return Some(Value::Integer(number));
    }
    if let Ok(number) = literal.parse::<f64>() {
        return Some(Value::Float(number));
    }
    Some(Value::text(literal.to_string()))
}

/// Parse the `@RL:` sentinel payload written by
/// `crate::sql_lowering::serialize_value_json`. Handles arrays `[...]`, vectors
/// `V[...]`, and scalar fallbacks. Not a full JSON parser — only
/// covers the shapes the serializer emits.
fn parse_rl_literal(payload: &str, depth: u32) -> Option<Value> {
    if depth > crate::limits::JSON_LITERAL_MAX_DEPTH {
        return None;
    }
    let trimmed = payload.trim();
    if let Some(inner) = trimmed.strip_prefix("V[").and_then(|s| s.strip_suffix(']')) {
        let mut out = Vec::new();
        if !inner.trim().is_empty() {
            for part in inner.split(',') {
                out.push(part.trim().parse::<f32>().ok()?);
            }
        }
        return Some(Value::Vector(out));
    }
    if let Some(inner) = trimmed.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        let mut out = Vec::new();
        if !inner.trim().is_empty() {
            for part in split_top_level(inner) {
                out.push(parse_rl_atom(part.trim(), depth + 1)?);
            }
        }
        return Some(Value::Array(out));
    }
    // An incomplete composite must not bounce between literal/atom parsing
    // without consuming input or increasing depth.
    if trimmed.starts_with('[') || trimmed.starts_with("V[") {
        return None;
    }
    parse_rl_atom(trimmed, depth)
}

fn parse_rl_atom(s: &str, depth: u32) -> Option<Value> {
    if depth > crate::limits::JSON_LITERAL_MAX_DEPTH {
        return None;
    }
    if s == "null" {
        return Some(Value::Null);
    }
    if s == "true" {
        return Some(Value::Boolean(true));
    }
    if s == "false" {
        return Some(Value::Boolean(false));
    }
    if let Some(inner) = s.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
        return Some(Value::text(
            inner.replace("\\\"", "\"").replace("\\\\", "\\"),
        ));
    }
    if s.starts_with('[') || s.starts_with("V[") {
        return parse_rl_literal(s, depth);
    }
    if let Ok(n) = s.parse::<i64>() {
        return Some(Value::Integer(n));
    }
    if let Ok(f) = s.parse::<f64>() {
        return Some(Value::Float(f));
    }
    None
}

fn split_top_level(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0i32;
    let mut start = 0usize;
    let bytes = s.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'[' => depth += 1,
            b']' => depth -= 1,
            b',' if depth == 0 => {
                out.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if start <= s.len() {
        out.push(&s[start..]);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql_lowering::{projection_from_literal, projection_to_expr};

    #[test]
    fn constants_keep_their_value_and_type() {
        for (value, column) in [
            (Value::Null, "LIT:"),
            (Value::text(""), "LIT:@T:"),
            (Value::text("007"), "LIT:@T:007"),
            (Value::text("+55"), "LIT:@T:+55"),
            (Value::text("1e3"), "LIT:@T:1e3"),
            (Value::text("nan"), "LIT:@T:nan"),
            (Value::text("@RL:[1]"), "LIT:@T:@RL:[1]"),
            (Value::text("@T:x"), "LIT:@T:@T:x"),
            (Value::text("@F:2"), "LIT:@T:@F:2"),
            (Value::text("abc"), "LIT:abc"),
            (Value::Float(2.0), "LIT:@F:2"),
            (Value::Float(2.5), "LIT:2.5"),
            (Value::Float(1e-17), "LIT:0.00000000000000001"),
            (Value::Float(1e20), "LIT:100000000000000000000"),
            (Value::Float(f64::MAX), &format!("LIT:{}", f64::MAX)),
            (Value::Integer(2), "LIT:2"),
        ] {
            let projection = projection_from_literal(&value).unwrap();
            assert_eq!(projection, Projection::Column(column.into()), "{value:?}");
            assert_eq!(decode_projection_literal(column).as_ref(), Some(&value));
            let (expr, _) = projection_to_expr(&projection).unwrap();
            assert_eq!(expr, Expr::lit(value));
        }
    }

    #[test]
    fn other_types_travel_as_a_typed_expression() {
        for value in [
            Value::Array(vec![Value::Float(1.0)]),
            Value::Array(vec![Value::text("a,b")]),
            Value::UnsignedInteger(u64::MAX),
            Value::Blob(vec![1, 2, 3]),
            Value::Json(b"{\"a\":1}".to_vec()),
        ] {
            let projection = projection_from_literal(&value).unwrap();
            assert_eq!(typed_literal(&projection), Some(&value));
            let (expr, _) = projection_to_expr(&projection).unwrap();
            assert_eq!(expr, Expr::lit(value));
        }
    }

    #[test]
    fn the_text_of_a_constant_leaves_out_its_type() {
        for (column, text) in [
            ("LIT:@T:007", Some("007")),
            ("LIT:@F:2", Some("2")),
            ("LIT:abc", Some("abc")),
            ("abc", None),
        ] {
            assert_eq!(literal_text(column), text);
        }
    }
}
