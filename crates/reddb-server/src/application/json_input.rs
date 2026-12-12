use std::collections::BTreeMap;

use crate::json::{to_string as json_to_string, Value as JsonValue};
use crate::{RedDBError, RedDBResult};

pub(crate) fn json_string_field(payload: &JsonValue, field: &str) -> Option<String> {
    payload
        .get(field)
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

pub(crate) fn json_trimmed_string_field(payload: &JsonValue, field: &str) -> Option<String> {
    payload
        .get(field)
        .and_then(JsonValue::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

pub(crate) fn json_required_str<'a>(payload: &'a JsonValue, field: &str) -> RedDBResult<&'a str> {
    payload
        .get(field)
        .and_then(JsonValue::as_str)
        .ok_or_else(|| RedDBError::Query(format!("field '{field}' must be a string")))
}

pub(crate) fn json_required_nonempty_str(payload: &JsonValue, field: &str) -> RedDBResult<String> {
    let value = json_required_str(payload, field)?.trim();
    if value.is_empty() {
        return Err(RedDBError::Query(format!("field '{field}' cannot be empty")));
    }
    Ok(value.to_string())
}

pub(crate) fn normalize_ascii_token(value: &str) -> String {
    value
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .flat_map(char::to_lowercase)
        .collect()
}

pub(crate) fn parse_u64_json_value(value: &JsonValue, field: &str) -> RedDBResult<u64> {
    let Some(value) = value.as_f64() else {
        return Err(RedDBError::Query(format!(
            "field '{field}' must be a number"
        )));
    };
    if value.is_sign_negative() {
        return Err(RedDBError::Query(format!(
            "field '{field}' cannot be negative"
        )));
    }
    if value.fract().abs() > f64::EPSILON {
        return Err(RedDBError::Query(format!(
            "field '{field}' must be an integer"
        )));
    }
    if value > u64::MAX as f64 {
        return Err(RedDBError::Query(format!("field '{field}' is too large")));
    }
    Ok(value as u64)
}

pub(crate) fn parse_f32_array_json_value(
    value: &JsonValue,
    field: &str,
    non_empty: bool,
) -> RedDBResult<Vec<f32>> {
    let values = value
        .as_array()
        .ok_or_else(|| RedDBError::Query(format!("field '{field}' must be an array")))?;
    if non_empty && values.is_empty() {
        return Err(RedDBError::Query(format!("field '{field}' cannot be empty")));
    }
    values
        .iter()
        .map(|item| {
            item.as_f64().map(|v| v as f32).ok_or_else(|| {
                RedDBError::Query(format!("field '{field}' must contain only numbers"))
            })
        })
        .collect()
}

pub(crate) fn json_string_or_array(
    value: Option<&JsonValue>,
    field: &str,
) -> Result<Option<Vec<String>>, String> {
    match value {
        None => Ok(None),
        Some(JsonValue::Null) => Ok(Some(Vec::new())),
        Some(JsonValue::String(s)) => Ok(Some(vec![s.clone()])),
        Some(JsonValue::Array(values)) => values
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| format!("field '{field}' must be an array of strings"))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some),
        Some(_) => Err(format!(
            "field '{field}' must be an array, a string, or omitted"
        )),
    }
}

pub(crate) fn json_object_string_map_field(
    payload: &JsonValue,
    field: &str,
) -> Option<BTreeMap<String, String>> {
    let object = payload.get(field)?.as_object()?;
    Some(
        object
            .iter()
            .map(|(key, value)| (key.to_string(), json_metadata_value_to_string(value)))
            .collect(),
    )
}

pub(crate) fn json_metadata_value_to_string(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "null".to_string(),
        JsonValue::Bool(value) => value.to_string(),
        JsonValue::Integer(value) => value.to_string(),
        JsonValue::Number(value) => value.to_string(),
        JsonValue::Decimal(value) | JsonValue::String(value) => value.clone(),
        JsonValue::Array(_) | JsonValue::Object(_) => {
            json_to_string(value).unwrap_or_default()
        }
    }
}

pub(crate) fn json_string_list_field(payload: &JsonValue, field: &str) -> Option<Vec<String>> {
    let out: Vec<String> = payload
        .get(field)?
        .as_array()?
        .iter()
        .filter_map(JsonValue::as_str)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .collect();
    (!out.is_empty()).then_some(out)
}

pub(crate) fn json_bool_field(payload: &JsonValue, field: &str) -> Option<bool> {
    payload.get(field).and_then(JsonValue::as_bool)
}

pub(crate) fn json_usize_field(payload: &JsonValue, field: &str) -> Option<usize> {
    payload
        .get(field)
        .and_then(JsonValue::as_i64)
        .and_then(|value| usize::try_from(value).ok())
}

pub(crate) fn json_f32_field(payload: &JsonValue, field: &str) -> Option<f32> {
    payload
        .get(field)
        .and_then(JsonValue::as_f64)
        .map(|value| value as f32)
}
