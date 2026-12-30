use reddb_rql::limits::JSON_LITERAL_MAX_DEPTH;
use reddb_types::Value;

const JSON_SET_ARRAY_GROWTH_MAX: usize = reddb_rql::lexer::JSON_LITERAL_MAX_BYTES / 5;

pub(super) fn value_to_json(value: &Value) -> Option<crate::json::Value> {
    match value {
        Value::Null => Some(crate::json::Value::Null),
        Value::Json(bytes) => {
            if let Some(body) = reddb_types::document_body_codec::decode_container_to_json(bytes) {
                return Some(body);
            }
            let text = String::from_utf8_lossy(bytes);
            crate::json::from_str(&text).ok()
        }
        Value::Text(s) => crate::json::from_str(s).ok(),
        _ => None,
    }
}

pub(super) fn json_parse_impl(input: &Value) -> Option<Value> {
    let Value::Text(text) = input else {
        return Some(Value::Null);
    };
    crate::json::from_str::<crate::json::Value>(text)
        .ok()
        .map(|json| Value::Json(json.to_string_compact().into_bytes()))
        .or(Some(Value::Null))
}

pub(super) fn value_contains(value: &Value, needle: &str) -> bool {
    value_contains_at_depth(value, needle, 0)
}

fn value_contains_at_depth(value: &Value, needle: &str, depth: u32) -> bool {
    if depth > JSON_LITERAL_MAX_DEPTH {
        return false;
    }
    match value {
        Value::Array(values) => values
            .iter()
            .any(|value| value_contains_at_depth(value, needle, depth + 1)),
        Value::Json(_) => value_to_json(value)
            .as_ref()
            .is_some_and(|json| json_value_contains(json, needle, depth)),
        Value::Text(text) => text.contains(needle),
        other => other.display_string().contains(needle),
    }
}

fn json_value_contains(value: &crate::json::Value, needle: &str, depth: u32) -> bool {
    if depth > JSON_LITERAL_MAX_DEPTH {
        return false;
    }
    match value {
        crate::json::Value::Array(values) => values
            .iter()
            .any(|value| json_value_contains(value, needle, depth + 1)),
        crate::json::Value::Object(map) => map
            .values()
            .any(|value| json_value_contains(value, needle, depth + 1)),
        crate::json::Value::String(value) => value == needle,
        crate::json::Value::Integer(value) => value.to_string() == needle,
        crate::json::Value::Number(value) => value.to_string() == needle,
        crate::json::Value::Decimal(value) => value == needle,
        crate::json::Value::Bool(value) => value.to_string() == needle,
        crate::json::Value::Null => false,
    }
}

pub(super) fn value_as_json(value: &Value) -> crate::json::Value {
    match value {
        Value::Null => crate::json::Value::Null,
        Value::Boolean(b) => crate::json::Value::Bool(*b),
        Value::Integer(n) => crate::json::Value::Number(*n as f64),
        Value::UnsignedInteger(n) => crate::json::Value::Number(*n as f64),
        Value::BigInt(n) => crate::json::Value::Number(*n as f64),
        Value::Float(n) => crate::json::Value::Number(*n),
        Value::Text(s) => crate::json::Value::String(s.to_string()),
        Value::Json(bytes) => {
            if let Some(body) = reddb_types::document_body_codec::decode_container_to_json(bytes) {
                return body;
            }
            let text = String::from_utf8_lossy(bytes);
            crate::json::from_str(&text)
                .unwrap_or_else(|_| crate::json::Value::String(text.into_owned()))
        }
        other => crate::json::Value::String(other.display_string()),
    }
}

enum JsonPathStep<'a> {
    Field(&'a str),
    Index(u64),
}

fn parse_json_path(path: &str) -> Option<Vec<JsonPathStep<'_>>> {
    let path = path.trim();
    let rest = path.strip_prefix('$').unwrap_or(path);
    let mut steps = Vec::new();
    let bytes = rest.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if steps.len() >= JSON_LITERAL_MAX_DEPTH as usize {
            return None;
        }
        match bytes[i] {
            b'.' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i] != b'.' && bytes[i] != b'[' {
                    i += 1;
                }
                if start == i {
                    return None;
                }
                let field = std::str::from_utf8(&bytes[start..i]).ok()?;
                steps.push(JsonPathStep::Field(field));
            }
            b'[' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i] != b']' {
                    i += 1;
                }
                if i >= bytes.len() {
                    return None;
                }
                let idx: u64 = std::str::from_utf8(&bytes[start..i]).ok()?.parse().ok()?;
                i += 1;
                steps.push(JsonPathStep::Index(idx));
            }
            _ => return None,
        }
    }
    Some(steps)
}

fn json_path_get<'a>(
    root: &'a crate::json::Value,
    steps: &[JsonPathStep<'_>],
) -> Option<&'a crate::json::Value> {
    let mut cur = root;
    for step in steps {
        match (step, cur) {
            (JsonPathStep::Field(name), crate::json::Value::Object(map)) => {
                cur = map.get(*name)?;
            }
            (JsonPathStep::Index(idx), crate::json::Value::Array(arr)) => {
                cur = arr.get(usize::try_from(*idx).ok()?)?;
            }
            _ => return None,
        }
    }
    Some(cur)
}

pub(super) fn json_valid_impl(input: &Value) -> Option<Value> {
    match input {
        Value::Null => Some(Value::Null),
        Value::Text(text) => Some(Value::Boolean(
            crate::json::from_str::<crate::json::Value>(text).is_ok(),
        )),
        Value::Json(bytes) => {
            let valid = reddb_types::document_body_codec::decode_container_to_json(bytes).is_some()
                || std::str::from_utf8(bytes)
                    .ok()
                    .is_some_and(|text| crate::json::from_str::<crate::json::Value>(text).is_ok());
            Some(Value::Boolean(valid))
        }
        _ => Some(Value::Boolean(false)),
    }
}

pub(super) fn json_array_length_impl(input: &Value, path: Option<&Value>) -> Option<Value> {
    if input.is_null() {
        return Some(Value::Null);
    }
    let Some(path) = path else {
        if let Value::Array(values) = input {
            return Some(Value::Integer(values.len() as i64));
        }
        let json = value_to_json(input)?;
        return match json {
            crate::json::Value::Array(items) => Some(Value::Integer(items.len() as i64)),
            _ => Some(Value::Null),
        };
    };
    if path.is_null() {
        return Some(Value::Null);
    }
    let Value::Text(path_str) = path else {
        return None;
    };
    let json = match input {
        Value::Array(_) => value_as_json(input),
        other => value_to_json(other)?,
    };
    let steps = parse_json_path(path_str)?;
    let Some(target) = json_path_get(&json, &steps) else {
        return Some(Value::Null);
    };
    match target {
        crate::json::Value::Array(items) => Some(Value::Integer(items.len() as i64)),
        _ => Some(Value::Null),
    }
}

pub(super) fn json_type_impl(input: &Value, path: Option<&Value>) -> Option<Value> {
    if input.is_null() {
        return Some(Value::Null);
    }
    let Some(path) = path else {
        if matches!(input, Value::Array(_)) {
            return Some(Value::text("array"));
        }
        let json = value_to_json(input)?;
        return Some(Value::text(sqlite_json_type_name(&json)));
    };
    if path.is_null() {
        return Some(Value::Null);
    }
    let Value::Text(path_str) = path else {
        return None;
    };
    let json = match input {
        Value::Array(_) => value_as_json(input),
        other => value_to_json(other)?,
    };
    let steps = parse_json_path(path_str)?;
    let Some(target) = json_path_get(&json, &steps) else {
        return Some(Value::Null);
    };
    Some(Value::text(sqlite_json_type_name(target)))
}

fn sqlite_json_type_name(value: &crate::json::Value) -> &'static str {
    match value {
        crate::json::Value::Null => "null",
        crate::json::Value::Bool(true) => "true",
        crate::json::Value::Bool(false) => "false",
        crate::json::Value::Integer(_) => "integer",
        crate::json::Value::Number(number) => {
            if number.is_finite()
                && number.fract() == 0.0
                && *number >= i64::MIN as f64
                && *number < 9_223_372_036_854_775_808.0
            {
                "integer"
            } else {
                "real"
            }
        }
        crate::json::Value::Decimal(text) => {
            if text.contains(['.', 'e', 'E']) {
                "real"
            } else {
                "integer"
            }
        }
        crate::json::Value::String(_) => "text",
        crate::json::Value::Array(_) => "array",
        crate::json::Value::Object(_) => "object",
    }
}

pub(super) fn json_extract_impl(input: &Value, path: &Value, as_text: bool) -> Option<Value> {
    let path_str = match path {
        Value::Text(s) => s.clone(),
        _ => return Some(Value::Null),
    };
    let json = value_to_json(input)?;
    let steps = parse_json_path(&path_str)?;
    let Some(target) = json_path_get(&json, &steps) else {
        return Some(Value::Null);
    };
    if as_text {
        match target {
            crate::json::Value::String(s) => Some(Value::text(s.clone())),
            crate::json::Value::Null => Some(Value::Null),
            crate::json::Value::Bool(b) => Some(Value::text(b.to_string())),
            crate::json::Value::Integer(n) => Some(Value::text(n.to_string())),
            crate::json::Value::Number(n) => Some(Value::text(n.to_string())),
            other => Some(Value::text(other.to_string_compact())),
        }
    } else {
        Some(Value::text(target.to_string_compact()))
    }
}

pub(super) fn json_set_impl(input: &Value, path: &Value, new_value: &Value) -> Option<Value> {
    let path_str = match path {
        Value::Text(s) => s.clone(),
        _ => return Some(Value::Null),
    };
    let mut json = value_to_json(input).unwrap_or(crate::json::Value::Null);
    let steps = parse_json_path(&path_str)?;
    if steps.is_empty() {
        let replaced = value_as_json(new_value);
        return Some(Value::Json(replaced.to_string_compact().into_bytes()));
    }
    fn walk(
        node: &mut crate::json::Value,
        steps: &[JsonPathStep<'_>],
        idx: usize,
        new_value: &crate::json::Value,
        array_growth_remaining: &mut usize,
    ) -> bool {
        if idx > JSON_LITERAL_MAX_DEPTH as usize {
            return false;
        }
        if idx == steps.len() {
            *node = new_value.clone();
            return true;
        }
        match (&steps[idx], node) {
            (JsonPathStep::Field(name), crate::json::Value::Object(map)) => {
                let entry = map
                    .entry(name.to_string())
                    .or_insert(crate::json::Value::Null);
                walk(entry, steps, idx + 1, new_value, array_growth_remaining)
            }
            (JsonPathStep::Field(name), other) => {
                let mut new_map = crate::json::Map::new();
                new_map.insert(name.to_string(), crate::json::Value::Null);
                *other = crate::json::Value::Object(new_map);
                if let crate::json::Value::Object(map) = other {
                    let entry = map.get_mut(*name).expect("path field was just inserted");
                    walk(entry, steps, idx + 1, new_value, array_growth_remaining)
                } else {
                    false
                }
            }
            (JsonPathStep::Index(i), crate::json::Value::Array(arr)) => {
                let Some(index) = grow_json_array(arr, *i, array_growth_remaining) else {
                    return false;
                };
                walk(
                    &mut arr[index],
                    steps,
                    idx + 1,
                    new_value,
                    array_growth_remaining,
                )
            }
            (JsonPathStep::Index(i), other) => {
                let mut arr = Vec::new();
                let Some(index) = grow_json_array(&mut arr, *i, array_growth_remaining) else {
                    return false;
                };
                *other = crate::json::Value::Array(arr);
                if let crate::json::Value::Array(arr) = other {
                    walk(
                        &mut arr[index],
                        steps,
                        idx + 1,
                        new_value,
                        array_growth_remaining,
                    )
                } else {
                    false
                }
            }
        }
    }
    let new_json = value_as_json(new_value);
    let mut array_growth_remaining = JSON_SET_ARRAY_GROWTH_MAX;
    if !walk(&mut json, &steps, 0, &new_json, &mut array_growth_remaining) {
        return Some(Value::Null);
    }
    Some(Value::Json(json.to_string_compact().into_bytes()))
}

pub(super) fn json_remove_impl(input: &Value, paths: &[Value]) -> Option<Value> {
    if input.is_null() {
        return Some(Value::Null);
    }
    let mut json = value_to_json(input)?;
    let mut parsed_paths = Vec::with_capacity(paths.len());
    for path in paths {
        if path.is_null() {
            continue;
        }
        let Value::Text(path_str) = path else {
            return None;
        };
        parsed_paths.push(parse_json_path(path_str)?);
    }
    for steps in &parsed_paths {
        if steps.is_empty() {
            return Some(Value::Null);
        }
        remove_json_path(&mut json, steps, 0);
    }
    Some(Value::Json(json.to_string_compact().into_bytes()))
}

fn remove_json_path(node: &mut crate::json::Value, steps: &[JsonPathStep<'_>], idx: usize) {
    if idx > JSON_LITERAL_MAX_DEPTH as usize {
        return;
    }
    let Some((head, tail)) = steps.get(idx..).and_then(|slice| slice.split_first()) else {
        return;
    };
    if tail.is_empty() {
        match (head, node) {
            (JsonPathStep::Field(name), crate::json::Value::Object(map)) => {
                map.remove(*name);
            }
            (JsonPathStep::Index(i), crate::json::Value::Array(arr)) => {
                if let Ok(index) = usize::try_from(*i) {
                    if index < arr.len() {
                        arr.remove(index);
                    }
                }
            }
            _ => {}
        }
        return;
    }
    match (head, node) {
        (JsonPathStep::Field(name), crate::json::Value::Object(map)) => {
            if let Some(child) = map.get_mut(*name) {
                remove_json_path(child, steps, idx + 1);
            }
        }
        (JsonPathStep::Index(i), crate::json::Value::Array(arr)) => {
            if let Some(child) = usize::try_from(*i)
                .ok()
                .and_then(|index| arr.get_mut(index))
            {
                remove_json_path(child, steps, idx + 1);
            }
        }
        _ => {}
    }
}

fn grow_json_array(
    array: &mut Vec<crate::json::Value>,
    index: u64,
    growth_remaining: &mut usize,
) -> Option<usize> {
    let index = usize::try_from(index).ok()?;
    let len = index.checked_add(1)?;
    let growth = len.saturating_sub(array.len());
    if growth > *growth_remaining {
        return None;
    }
    array.try_reserve_exact(growth).ok()?;
    *growth_remaining -= growth;
    if growth != 0 {
        array.resize(len, crate::json::Value::Null);
    }
    Some(index)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn array_growth_budget_is_shared_and_rejection_keeps_arrays_intact() {
        let mut remaining = 3;
        let mut first = vec![];
        assert_eq!(grow_json_array(&mut first, 1, &mut remaining), Some(1));
        assert_eq!(remaining, 1);
        let mut second = vec![];
        assert_eq!(grow_json_array(&mut second, 1, &mut remaining), None);
        assert!(second.is_empty());
        assert_eq!(remaining, 1);
        assert_eq!(grow_json_array(&mut first, u64::MAX, &mut remaining), None);
        assert_eq!(first.len(), 2);
        assert_eq!(grow_json_array(&mut first, 0, &mut remaining), Some(0));
        assert_eq!(remaining, 1, "an existing slot consumes no growth budget");
    }

    #[test]
    fn sqlite_json_valid_type_and_array_length_semantics() {
        assert_eq!(
            json_valid_impl(&Value::text(r#"{"a":1}"#)),
            Some(Value::Boolean(true))
        );
        assert_eq!(
            json_valid_impl(&Value::text("not-json")),
            Some(Value::Boolean(false))
        );
        assert_eq!(json_valid_impl(&Value::Null), Some(Value::Null));
        assert_eq!(
            json_valid_impl(&Value::Json(br#"[1,2]"#.to_vec())),
            Some(Value::Boolean(true))
        );

        assert_eq!(
            json_type_impl(&Value::text("null"), None),
            Some(Value::text("null"))
        );
        assert_eq!(
            json_type_impl(&Value::text("true"), None),
            Some(Value::text("true"))
        );
        assert_eq!(
            json_type_impl(&Value::text("false"), None),
            Some(Value::text("false"))
        );
        assert_eq!(
            json_type_impl(&Value::text("42"), None),
            Some(Value::text("integer"))
        );
        assert_eq!(
            json_type_impl(&Value::text("3.5"), None),
            Some(Value::text("real"))
        );
        assert_eq!(
            json_type_impl(&Value::text(r#""hello""#), None),
            Some(Value::text("text"))
        );
        assert_eq!(
            json_type_impl(&Value::text("[1,2]"), None),
            Some(Value::text("array"))
        );
        assert_eq!(
            json_type_impl(&Value::text(r#"{"k":1}"#), None),
            Some(Value::text("object"))
        );
        assert_eq!(
            json_type_impl(
                &Value::text(r#"{"nested":{"flag":true,"vals":[1,2,3]}}"#),
                Some(&Value::text("$.nested.flag"))
            ),
            Some(Value::text("true"))
        );
        assert_eq!(
            json_type_impl(
                &Value::text(r#"{"nested":{"flag":true}}"#),
                Some(&Value::text("$.nested.missing"))
            ),
            Some(Value::Null)
        );
        assert_eq!(json_type_impl(&Value::Null, None), Some(Value::Null));

        let payload = Value::text(r#"{"items":[10,20,30],"name":"x"}"#);
        assert_eq!(
            json_array_length_impl(&Value::text("[1,2,3,4]"), None),
            Some(Value::Integer(4))
        );
        assert_eq!(
            json_array_length_impl(&payload, Some(&Value::text("$.items"))),
            Some(Value::Integer(3))
        );
        assert_eq!(
            json_array_length_impl(&payload, Some(&Value::text("$.name"))),
            Some(Value::Null)
        );
        assert_eq!(
            json_array_length_impl(&payload, Some(&Value::text("$.missing"))),
            Some(Value::Null)
        );
        assert_eq!(
            json_array_length_impl(&Value::Null, None),
            Some(Value::Null)
        );
    }

    #[test]
    fn sqlite_json_remove_semantics() {
        let doc = Value::text(r#"{"a":1,"b":{"x":10,"y":20},"arr":[10,20,30,40]}"#);
        let parse_out = |value: Option<Value>| -> crate::json::Value {
            match value {
                Some(Value::Json(bytes)) => {
                    crate::json::from_slice(&bytes).expect("valid compact json")
                }
                other => panic!("expected Value::Json, got {other:?}"),
            }
        };

        let removed_multi = parse_out(json_remove_impl(
            &doc,
            &[Value::text("$.a"), Value::text("$.b.x")],
        ));
        assert!(removed_multi.get("a").is_none());
        assert!(removed_multi["b"].get("x").is_none());
        assert_eq!(removed_multi["b"]["y"].as_i64(), Some(20));

        // Sequential removal shifts array indices just like SQLite.
        let removed_arr = parse_out(json_remove_impl(
            &Value::text("[10,20,30,40]"),
            &[Value::text("$[1]"), Value::text("$[1]")],
        ));
        assert_eq!(removed_arr.to_string_compact(), "[10,40]");

        // Zero paths or missing/wide/null paths keep the JSON intact.
        assert_eq!(
            parse_out(json_remove_impl(&Value::text(r#"{"k":1}"#), &[])).to_string_compact(),
            r#"{"k":1}"#
        );
        assert_eq!(
            parse_out(json_remove_impl(
                &Value::text(r#"{"k":1}"#),
                &[
                    Value::Null,
                    Value::text("$.missing.nested"),
                    Value::text("$[4294967296]"),
                ],
            ))
            .to_string_compact(),
            r#"{"k":1}"#
        );

        // Removing the root '$' or passing NULL input yields NULL.
        assert_eq!(
            json_remove_impl(&Value::text(r#"{"k":1}"#), &[Value::text("$")]),
            Some(Value::Null)
        );
        assert_eq!(
            json_remove_impl(&Value::Null, &[Value::text("$.k")]),
            Some(Value::Null)
        );

        // Invalid JSON, non-text path, or malformed path errors (None).
        assert_eq!(
            json_remove_impl(&Value::text("not-json"), &[Value::text("$.k")]),
            None
        );
        assert_eq!(
            json_remove_impl(&Value::text(r#"{"k":1}"#), &[Value::Integer(1)]),
            None
        );
        assert_eq!(
            json_remove_impl(&Value::text(r#"{"k":1}"#), &[Value::text("$.a[")]),
            None
        );
        assert_eq!(
            json_remove_impl(
                &Value::text(r#"{"k":1}"#),
                &[Value::text("$"), Value::text("$.a[")]
            ),
            None
        );
    }
}
