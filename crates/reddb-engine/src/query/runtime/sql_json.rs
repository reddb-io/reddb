//! PostgreSQL JSON operators, separate from the native JSON path helpers.

use super::json_functions::{value_as_json, value_to_json};
use crate::json::Value as Json;
use reddb_rql::ast::{Expr, FieldRef};
use reddb_rql::limits::JSON_LITERAL_MAX_DEPTH;
use reddb_types::{value_compare::partial_compare_values, Value};

pub(in crate::query) fn takes_document_input(name: &str) -> bool {
    matches!(
        name,
        "JSON_EXTRACT_PATH_TEXT"
            | "JSONB_EXTRACT_PATH_TEXT"
            | "JSON_BUILD_ARRAY"
            | "JSON_BUILD_OBJECT"
            | "JSON_TYPEOF"
            | "JSONB_TYPEOF"
    )
}

fn body_path<'a>(
    context: super::field_resolution::DocumentSource<'_>,
    field: &'a reddb_rql::ast::FieldRef,
) -> Option<&'a str> {
    use super::field_resolution::runtime_table_context_matches;
    let reddb_rql::ast::FieldRef::TableColumn { table, column } = field else {
        return None;
    };
    let source = context.record;
    if !table.is_empty() && source.contains_column(&format!("{table}.{column}")) {
        return None;
    }
    if table.is_empty()
        || runtime_table_context_matches(table, context.table_name, context.table_alias)
        || (context.table_name.is_none()
            && context.table_alias.is_none()
            && source.contains_column(column))
    {
        if column == "body" {
            return Some("");
        }
        if source.contains_column(column) {
            return None;
        }
        return column.strip_prefix("body.");
    }
    (table == "body").then_some(column.as_str())
}

pub(super) fn normalized_document_field(expr: &Expr) -> Option<(&Expr, &str)> {
    let Expr::FunctionCall { name, args, span } = expr else {
        return None;
    };
    if name != reddb_rql::ast::DOCUMENT_FIELD_EXPR || !span.is_synthetic() {
        return None;
    }
    let [arg @ Expr::Column {
        field: FieldRef::TableColumn { column, .. },
        ..
    }] = args.as_slice()
    else {
        return None;
    };
    Some((arg, column))
}

fn selected_input<'a, E>(
    context: super::field_resolution::DocumentSource<'_>,
    expr: &'a Expr,
    depth: u32,
    evaluate: &impl Fn(&Expr, u32) -> Result<Value, E>,
) -> Result<(Value, Option<&'a str>), E> {
    if depth > JSON_LITERAL_MAX_DEPTH {
        return Ok((evaluate(expr, depth)?, None));
    }
    match expr {
        Expr::Column { field, .. } => Ok((evaluate(expr, depth)?, body_path(context, field))),
        Expr::FunctionCall { name, args, .. } if name.eq_ignore_ascii_case("COALESCE") => {
            for arg in args {
                let selected = selected_input(context, arg, depth + 1, evaluate)?;
                if !selected.0.is_null() {
                    return Ok(selected);
                }
            }
            Ok((Value::Null, None))
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (condition, result) in branches {
                if matches!(evaluate(condition, depth + 1)?, Value::Boolean(true)) {
                    return selected_input(context, result, depth + 1, evaluate);
                }
            }
            match else_ {
                Some(result) => selected_input(context, result, depth + 1, evaluate),
                None => Ok((Value::Null, None)),
            }
        }
        _ => Ok((
            evaluate(expr, depth)?,
            normalized_document_field(expr).map(|(_, path)| path),
        )),
    }
}

pub(in crate::query) struct FunctionInputs {
    pub values: Vec<Value>,
    pub document_type: Option<Value>,
}

pub(in crate::query) fn function_inputs<E>(
    name: &str,
    args: &[Expr],
    source: Option<super::field_resolution::DocumentSource<'_>>,
    depth: u32,
    evaluate: impl Fn(&Expr, u32) -> Result<Value, E>,
) -> Result<FunctionInputs, E> {
    let mut values = Vec::with_capacity(args.len());
    let mut document_type = None;
    let inspect = matches!(name, "JSON_TYPEOF" | "JSONB_TYPEOF") && args.len() == 1;
    let extract =
        matches!(name, "JSON_EXTRACT_PATH_TEXT" | "JSONB_EXTRACT_PATH_TEXT") && args.len() >= 2;
    let mut remaining = args.iter();
    if let Some(context) = source.filter(|ctx| {
        (inspect || extract) && matches!(ctx.record.get("body"), Some(Value::Json(_)))
    }) {
        if let Some(arg) = remaining.next() {
            let (mut value, path) = selected_input(context, arg, depth, &evaluate)?;
            if let Some(path) = path {
                if inspect {
                    document_type = document_scalar_type(context, path, &value);
                } else if !matches!(value, Value::Json(_) | Value::Array(_) | Value::Null)
                    && !path.is_empty()
                {
                    value = Value::Null;
                }
            } else if inspect
                && value.is_null()
                && (matches!(arg, Expr::Case { .. })
                    || matches!(arg, Expr::FunctionCall {name,..} if name.eq_ignore_ascii_case("COALESCE")))
            {
                document_type = Some(Value::Null);
            }
            values.push(value);
        }
    }
    for arg in remaining {
        values.push(evaluate(arg, depth)?);
    }
    Ok(FunctionInputs {
        values,
        document_type,
    })
}

fn document_scalar_type(
    context: super::field_resolution::DocumentSource<'_>,
    path: &str,
    value: &Value,
) -> Option<Value> {
    use super::field_resolution::{
        parse_runtime_document_path, resolve_runtime_document_path_from_value,
    };
    let body = context.record.get("body")?;
    if path.is_empty() {
        return None;
    }
    let kind = match value {
        Value::Boolean(_) => "boolean",
        Value::Integer(_)
        | Value::BigInt(_)
        | Value::UnsignedInteger(_)
        | Value::Float(_)
        | Value::Decimal(_)
        | Value::DecimalText(_) => "number",
        Value::Text(_) => "string",
        Value::Null => {
            let path = parse_runtime_document_path(path);
            if !matches!(
                resolve_runtime_document_path_from_value(body, &path),
                Some(Value::Null)
            ) {
                return Some(Value::Null);
            }
            "null"
        }
        _ => return None,
    };
    Some(Value::text(kind))
}

pub(in crate::query) fn document_input(
    context: super::field_resolution::DocumentSource<'_>,
    field: &reddb_rql::ast::FieldRef,
    mut value: Value,
) -> Value {
    let source = context.record;
    let numbers = source.document_numbers();
    if numbers.is_empty() {
        return value;
    }
    let Some(key) = body_path(context, field) else {
        return value;
    };
    if key.is_empty() && source.get("body") != Some(&value) {
        return value;
    }
    let Value::Json(bytes) = &mut value else {
        return value;
    };
    if !key.is_empty() {
        if key.contains(['.', '[']) {
            return value;
        }
        let number = numbers.iter().find(|(name, _)| name == key).or_else(|| {
            if !numbers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case(key))
            {
                return None;
            }
            let Json::Object(fields) = value_to_json(source.get("body")?)? else {
                return None;
            };
            if fields.contains_key(key) {
                return None;
            }
            let actual = fields.keys().find(|name| name.eq_ignore_ascii_case(key))?;
            numbers.iter().find(|(name, _)| name == actual)
        });
        if let Some((_, number)) = number {
            if bytes.as_slice() == number.to_json().to_string_compact().as_bytes() {
                *bytes = number.to_stored_json().to_string_compact().into_bytes();
            }
        }
        return value;
    }
    let Ok(Json::Object(mut fields)) = crate::json::from_slice(bytes) else {
        return value;
    };
    for (key, number) in numbers {
        if let Some(field) = fields.get_mut(key.as_str()) {
            if *field == number.to_json() {
                *field = number.to_stored_json();
            }
        }
    }
    if let Ok(stored) = crate::json::to_vec(&Json::Object(fields)) {
        *bytes = stored;
    }
    value
}

pub(in crate::query) fn evaluate(name: &str, args: &[Value]) -> Option<Value> {
    if matches!(name, "JSON_BUILD_ARRAY" | "JSON_BUILD_OBJECT") {
        return build_json(name == "JSON_BUILD_OBJECT", args);
    }
    if let ("__SQL_JSON_ARRAY_TEXT_VALUES", [input]) = (name, args) {
        return json_array_text_values(input);
    }
    if matches!(name, "JSON_EXTRACT_PATH_TEXT" | "JSONB_EXTRACT_PATH_TEXT")
        && args
            .iter()
            .skip(1)
            .any(|v| !v.is_null() && v.as_text().is_none())
    {
        return None;
    }
    if args.iter().any(Value::is_null) {
        return Some(Value::Null);
    }
    match (name, args) {
        (reddb_rql::ast::MASKED_EXPR, [value, Value::Text(mask)]) => {
            let mask = reddb_types::catalog::ColumnMaskingFunction::from_spec(mask).ok()?;
            Some(mask.mask_value(value))
        }
        ("__SQL_JSON_GET" | "__SQL_JSON_GET_TEXT", [input, key]) => {
            get_json(&value_to_json(input)?, key, name == "__SQL_JSON_GET_TEXT")
        }
        ("__SQL_ARRAY_OVERLAP", [Value::Array(left), Value::Array(right)]) => {
            compare_sql_arrays(left, right, true).map(Value::Boolean)
        }
        ("__SQL_CONTAINED_BY", [contents, container]) => sql_contains(container, contents),
        ("__SQL_JSONB_CONTAINS", [container, contents]) => sql_contains(container, contents),
        ("__SQL_JSONB_TEXT_PATH", [input, Value::Array(path)]) => {
            let json = value_to_json(input)?;
            Some(json_text_at_path(&json, path))
        }
        ("JSON_EXTRACT_PATH_TEXT" | "JSONB_EXTRACT_PATH_TEXT", [input, path @ ..])
            if !path.is_empty() =>
        {
            if let Value::Array(values) = input {
                let index = path[0].as_text()?.parse::<i64>().ok();
                let item = index
                    .and_then(|n| json_index(values.len(), n))
                    .and_then(|i| values.get(i));
                return Some(
                    item.map_or(Value::Null, |v| json_text_at_path(&element(v), &path[1..])),
                );
            }
            Some(json_text_at_path(&value_to_json(input)?, path))
        }
        ("JSON_TYPEOF" | "JSONB_TYPEOF", [input]) => json_typeof(input),
        ("__SQL_JSONB_TEXT", [input]) => Some(Value::text(render_jsonb(&value_to_json(input)?))),
        ("JSONB_SET", [input, Value::Array(path), replacement, options @ ..]) => {
            let create = match options {
                [] => true,
                [Value::Boolean(create)] => *create,
                _ => return None,
            };
            let mut json = value_to_json(input)?;
            if path.len() > JSON_LITERAL_MAX_DEPTH as usize {
                return None;
            }
            let steps = path
                .iter()
                .map(Value::as_text)
                .collect::<Option<Vec<_>>>()?;
            if !steps.is_empty() {
                set_path(&mut json, &steps, value_to_json(replacement)?, create)?;
            }
            Some(Value::Json(render_jsonb(&json).into_bytes()))
        }
        _ => None,
    }
}

pub(super) fn json_typeof(input: &Value) -> Option<Value> {
    if matches!(input, Value::Array(_)) {
        return Some(Value::text("array"));
    }
    Some(Value::text(match value_to_json(input)? {
        Json::Null => "null",
        Json::Bool(_) => "boolean",
        Json::Integer(_) | Json::Number(_) | Json::Decimal(_) => "number",
        Json::String(_) => "string",
        Json::Array(_) => "array",
        Json::Object(_) => "object",
    }))
}

fn element(value: &Value) -> Json {
    match value {
        Value::Integer(n) | Value::BigInt(n) => Json::Integer(*n),
        Value::UnsignedInteger(n) => Json::Decimal(n.to_string()),
        Value::Decimal(_) | Value::DecimalText(_) => Json::Decimal(value.display_string()),
        Value::Array(values) => Json::Array(values.iter().map(element).collect()),
        Value::Float(n) if !n.is_finite() => Json::String(n.to_string()),
        other => value_as_json(other),
    }
}

fn build_json(object: bool, args: &[Value]) -> Option<Value> {
    let mut out = String::new();
    if object {
        if !args.len().is_multiple_of(2) {
            return None;
        }
        let mut fields = crate::json::Map::new();
        for pair in args.chunks_exact(2) {
            if matches!(pair[0], Value::Null | Value::Json(_) | Value::Array(_)) {
                return None;
            }
            let key = match &pair[0] {
                Value::Text(key) => key.to_string(),
                other => other.display_string(),
            };
            fields.insert(key, element(&pair[1]));
        }
        Json::Object(fields).write_compact_to(&mut out).ok()?;
    } else {
        out.push('[');
        for (i, value) in args.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            element(value).write_compact_to(&mut out).ok()?;
        }
        out.push(']');
    }
    Some(Value::Json(out.into_bytes()))
}

fn sql_contains(container: &Value, contents: &Value) -> Option<Value> {
    if let (Value::Array(container), Value::Array(contents)) = (container, contents) {
        return compare_sql_arrays(container, contents, false).map(Value::Boolean);
    }
    let container = value_to_json(container)?;
    let contents = value_to_json(contents)?;
    // Nested array containment can revisit a subtree. Count misses as well.
    let mut comparisons_left = 1_000_000;
    let matched = match (&container, &contents) {
        (Json::Array(items), candidate)
            if !matches!(candidate, Json::Array(_) | Json::Object(_)) =>
        {
            any_contains(items, candidate, &mut comparisons_left)?
        }
        _ => contains(&container, &contents, &mut comparisons_left)?,
    };
    Some(Value::Boolean(matched))
}

fn compare_sql_arrays(container: &[Value], contents: &[Value], any: bool) -> Option<bool> {
    let mut comparisons_left = 1_000_000usize;
    for item in contents {
        let mut matches = false;
        if !item.is_null() {
            for candidate in container {
                comparisons_left = comparisons_left.checked_sub(1)?;
                if !candidate.is_null() && super::values::runtime_values_equal(item, candidate) {
                    matches = true;
                    break;
                }
            }
        }
        if matches == any {
            return Some(any);
        }
    }
    Some(!any)
}

fn json_text_at_path(root: &Json, path: &[Value]) -> Value {
    let walk = || {
        let mut current = root;
        for step in path {
            let key = step.as_text()?;
            current = match current {
                Json::Object(entries) => entries.get(key)?,
                Json::Array(items) => {
                    let index = json_index(items.len(), key.parse::<i64>().ok()?)?;
                    items.get(index)?
                }
                _ => return None,
            };
        }
        Some(current)
    };
    match walk() {
        None | Some(Json::Null) => Value::Null,
        Some(Json::String(text)) => Value::text(text.clone()),
        Some(json) => Value::text(render_jsonb(json)),
    }
}

fn json_array_text_values(input: &Value) -> Option<Value> {
    if input.is_null() {
        return Some(Value::Array(Vec::new()));
    }
    let Json::Array(elements) = value_to_json(input)? else {
        return None;
    };
    Some(Value::Array(
        elements
            .into_iter()
            .map(|element| match element {
                Json::Null => Value::Null,
                Json::String(text) => Value::text(text),
                other => Value::text(other.to_string_compact()),
            })
            .collect(),
    ))
}

fn get_json(json: &Json, key: &Value, as_text: bool) -> Option<Value> {
    let found = match (json, key) {
        (Json::Object(entries), Value::Text(key)) => entries.get(key.as_ref()),
        (Json::Array(values), Value::Integer(index) | Value::BigInt(index)) => {
            json_index(values.len(), *index).and_then(|index| values.get(index))
        }
        (Json::Object(_) | Json::Array(_), _) => None,
        (scalar, Value::Integer(0 | -1) | Value::BigInt(0 | -1)) => Some(scalar),
        (_, Value::Text(_) | Value::Integer(_) | Value::BigInt(_)) => None,
        _ => return None,
    };
    Some(match (found, as_text) {
        (None, _) | (Some(Json::Null), true) => Value::Null,
        (Some(Json::String(text)), true) => Value::text(text.clone()),
        (Some(json), true) => Value::text(render_jsonb(json)),
        (Some(json), false) => Value::Json(render_jsonb(json).into_bytes()),
    })
}

fn json_index(len: usize, index: i64) -> Option<usize> {
    if index >= 0 {
        usize::try_from(index).ok()
    } else {
        len.checked_sub(usize::try_from(index.unsigned_abs()).ok()?)
    }
}

fn any_contains(items: &[Json], candidate: &Json, comparisons: &mut usize) -> Option<bool> {
    for item in items {
        if contains(item, candidate, comparisons)? {
            return Some(true);
        }
    }
    Some(false)
}

fn contains(left: &Json, right: &Json, comparisons: &mut usize) -> Option<bool> {
    *comparisons = comparisons.checked_sub(1)?;
    match (left, right) {
        (Json::Object(left), Json::Object(right)) => {
            if left.len() < right.len() {
                return Some(false);
            }
            for (key, value) in right {
                let Some(found) = left.get(key) else {
                    return Some(false);
                };
                if !contains(found, value, comparisons)? {
                    return Some(false);
                }
            }
            Some(true)
        }
        (Json::Array(left), Json::Array(right)) => {
            for value in right {
                if !any_contains(left, value, comparisons)? {
                    return Some(false);
                }
            }
            Some(true)
        }
        (
            Json::Integer(_) | Json::Number(_) | Json::Decimal(_),
            Json::Integer(_) | Json::Number(_) | Json::Decimal(_),
        ) => {
            let left = Value::DecimalText(left.to_string_compact());
            let right = Value::DecimalText(right.to_string_compact());
            Some(partial_compare_values(&left, &right) == Some(std::cmp::Ordering::Equal))
        }
        _ => Some(left == right),
    }
}

fn set_path(json: &mut Json, path: &[&str], replacement: Json, create: bool) -> Option<()> {
    let (key, remaining) = path.split_first()?;
    match json {
        Json::Object(entries) => {
            if remaining.is_empty() && create {
                entries.insert((*key).to_string(), replacement);
            } else if let Some(child) = entries.get_mut(*key) {
                if remaining.is_empty() {
                    *child = replacement;
                } else {
                    set_path(child, remaining, replacement, create)?;
                }
            }
        }
        Json::Array(items) => {
            let index = key.parse::<i32>().ok()?;
            let position = json_index(items.len(), i64::from(index));
            if let Some(child) = position.and_then(|position| items.get_mut(position)) {
                if remaining.is_empty() {
                    *child = replacement;
                } else {
                    set_path(child, remaining, replacement, create)?;
                }
            } else if remaining.is_empty() && create {
                if index < 0 {
                    items.insert(0, replacement);
                } else {
                    items.push(replacement);
                }
            }
        }
        _ => {}
    }
    Some(())
}

fn render_jsonb(json: &Json) -> String {
    fn write(json: &Json, out: &mut String) {
        match json {
            Json::Array(items) => {
                out.push('[');
                for (index, value) in items.iter().enumerate() {
                    if index > 0 {
                        out.push_str(", ");
                    }
                    write(value, out);
                }
                out.push(']');
            }
            Json::Object(entries) => {
                let mut entries = entries.iter().collect::<Vec<_>>();
                entries.sort_unstable_by(|(a, _), (b, _)| a.len().cmp(&b.len()).then(a.cmp(b)));
                out.push('{');
                for (index, (key, value)) in entries.into_iter().enumerate() {
                    if index > 0 {
                        out.push_str(", ");
                    }
                    write(&Json::String(key.clone()), out);
                    out.push_str(": ");
                    write(value, out);
                }
                out.push('}');
            }
            scalar => out.push_str(&scalar.to_string_compact()),
        }
    }
    let mut out = String::new();
    write(json, &mut out);
    out
}
