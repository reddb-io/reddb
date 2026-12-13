use super::{ManifestEventKind, PhysicalPageLocation};
use crate::{RdbFileError, RdbFileResult};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::str::FromStr;

macro_rules! json_map {
    ($($k:literal => $v:expr),* $(,)?) => {{
        let mut object = serde_json::Map::new();
        $(object.insert($k.to_string(), serde_json::Value::from($v));)*
        object
    }};
}

macro_rules! json_obj {
    ($($k:literal => $v:expr),* $(,)?) => {{
        let mut object = serde_json::Map::new();
        $(object.insert($k.to_string(), serde_json::Value::from($v));)*
        serde_json::Value::Object(object)
    }};
}

pub(super) use {json_map, json_obj};

pub(super) fn parse_json_value(json: &str, label: &'static str) -> RdbFileResult<Value> {
    serde_json::from_str(json)
        .map_err(|err| RdbFileError::InvalidOperation(format!("invalid {label}: {err}")))
}

pub(super) fn parse_json_fragment_array(
    label: &'static str,
    fragments: &[String],
) -> RdbFileResult<Value> {
    fragments
        .iter()
        .map(|fragment| parse_json_value(fragment, label))
        .collect::<RdbFileResult<Vec<_>>>()
        .map(Value::Array)
}

pub(super) fn expect_object<'a>(
    value: &'a Value,
    context: &'static str,
) -> RdbFileResult<&'a Map<String, Value>> {
    value
        .as_object()
        .ok_or_else(|| invalid(format!("{context} must be an object")))
}

pub(super) fn required<'a>(object: &'a Map<String, Value>, key: &str) -> RdbFileResult<&'a Value> {
    object
        .get(key)
        .ok_or_else(|| invalid(format!("missing field '{key}'")))
}

pub(super) fn required_json_fragment(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<String> {
    serde_json::to_string(required(object, key)?)
        .map_err(|err| invalid(format!("encode field '{key}' JSON fragment: {err}")))
}

pub(super) fn required_json_fragment_array(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<Vec<String>> {
    let values = required(object, key)?
        .as_array()
        .ok_or_else(|| invalid(format!("field '{key}' must be an array")))?;
    values
        .iter()
        .map(|value| {
            serde_json::to_string(value)
                .map_err(|err| invalid(format!("encode field '{key}' JSON fragment: {err}")))
        })
        .collect()
}

pub(super) fn optional_json_fragment_array(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<Vec<String>> {
    if object.contains_key(key) {
        required_json_fragment_array(object, key)
    } else {
        Ok(Vec::new())
    }
}

pub(super) fn optional_u64_map(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<BTreeMap<String, u64>> {
    let Some(value) = object.get(key) else {
        return Ok(BTreeMap::new());
    };
    let map = value
        .as_object()
        .ok_or_else(|| invalid(format!("field '{key}' must be an object")))?;
    map.iter()
        .map(|(k, v)| Ok((k.clone(), json_u64_value(v)?)))
        .collect()
}

pub(super) fn string_map_json(map: &BTreeMap<String, String>) -> Value {
    Value::Object(
        map.iter()
            .map(|(k, v)| (k.clone(), Value::from(v.as_str())))
            .collect(),
    )
}

pub(super) fn u64_map_json(map: &BTreeMap<String, u64>) -> Value {
    Value::Object(map.iter().map(|(k, v)| (k.clone(), json_u64(*v))).collect())
}

pub(super) fn json_string_required(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<String> {
    required(object, key)?
        .as_str()
        .map(ToString::to_string)
        .ok_or_else(|| invalid(format!("field '{key}' must be a string")))
}

pub(super) fn json_bool_required(object: &Map<String, Value>, key: &str) -> RdbFileResult<bool> {
    required(object, key)?
        .as_bool()
        .ok_or_else(|| invalid(format!("field '{key}' must be a bool")))
}

fn json_unsigned_value<T: FromStr + TryFrom<u64>>(
    value: &Value,
    ty: &'static str,
) -> RdbFileResult<T> {
    if let Some(text) = value.as_str() {
        return text
            .parse::<T>()
            .map_err(|_| invalid(format!("invalid {ty} string value")));
    }
    value
        .as_u64()
        .and_then(|v| T::try_from(v).ok())
        .ok_or_else(|| invalid(format!("invalid {ty} value")))
}

pub(super) fn json_u8_required(object: &Map<String, Value>, key: &str) -> RdbFileResult<u8> {
    json_unsigned_value(required(object, key)?, "u8")
}

pub(super) fn json_u32_required(object: &Map<String, Value>, key: &str) -> RdbFileResult<u32> {
    json_unsigned_value(required(object, key)?, "u32")
}

pub(super) fn json_u64_required(object: &Map<String, Value>, key: &str) -> RdbFileResult<u64> {
    json_u64_value(required(object, key)?)
}

pub(super) fn json_u128_required(object: &Map<String, Value>, key: &str) -> RdbFileResult<u128> {
    json_u128_value(required(object, key)?)
}

pub(super) fn json_usize_required(object: &Map<String, Value>, key: &str) -> RdbFileResult<usize> {
    json_unsigned_value(required(object, key)?, "usize")
}

pub(super) fn json_u64_value(value: &Value) -> RdbFileResult<u64> {
    json_unsigned_value(value, "u64")
}

pub(super) fn json_u128_value(value: &Value) -> RdbFileResult<u128> {
    if let Some(text) = value.as_str() {
        return text
            .parse::<u128>()
            .map_err(|_| invalid("invalid u128 string value"));
    }
    value
        .as_u64()
        .map(u128::from)
        .ok_or_else(|| invalid("invalid u128 value"))
}

pub(super) fn optional_string_field(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<Option<String>> {
    match object.get(key) {
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(Value::Null) | None => Ok(None),
        Some(_) => Err(invalid(format!("field '{key}' must be a string or null"))),
    }
}

pub(super) fn optional_f64_field(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<Option<f64>> {
    match object.get(key) {
        Some(Value::Number(value)) => value
            .as_f64()
            .ok_or_else(|| invalid(format!("field '{key}' must be a finite number")))
            .map(Some),
        Some(Value::Null) | None => Ok(None),
        Some(_) => Err(invalid(format!("field '{key}' must be a number or null"))),
    }
}

pub(super) fn optional_i64_field(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<Option<i64>> {
    match object.get(key) {
        Some(Value::Number(value)) => value
            .as_i64()
            .ok_or_else(|| invalid(format!("field '{key}' must be an integer")))
            .map(Some),
        Some(Value::Null) | None => Ok(None),
        Some(_) => Err(invalid(format!("field '{key}' must be an integer or null"))),
    }
}

pub(super) fn optional_u8_field(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<Option<u8>> {
    match object.get(key) {
        Some(Value::Number(value)) => value
            .as_u64()
            .and_then(|value| u8::try_from(value).ok())
            .ok_or_else(|| invalid(format!("field '{key}' must be a u8")))
            .map(Some),
        Some(Value::Null) | None => Ok(None),
        Some(_) => Err(invalid(format!("field '{key}' must be a u8 or null"))),
    }
}

pub(super) fn optional_u64_field(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<Option<u64>> {
    opt_non_null(object, key, json_u64_value)
}

pub(super) fn optional_u128_field(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<Option<u128>> {
    opt_non_null(object, key, json_u128_value)
}

pub(super) fn optional_usize_field(
    object: &Map<String, Value>,
    key: &str,
) -> RdbFileResult<Option<usize>> {
    opt_non_null(object, key, |v| json_unsigned_value(v, "usize"))
}

pub(super) fn opt_non_null<T>(
    object: &Map<String, Value>,
    key: &str,
    parse: fn(&Value) -> RdbFileResult<T>,
) -> RdbFileResult<Option<T>> {
    match object.get(key) {
        Some(Value::Null) | None => Ok(None),
        Some(value) => parse(value).map(Some),
    }
}

pub(super) fn opt_str_lossy(object: &Map<String, Value>, key: &str) -> Option<String> {
    object.get(key).and_then(Value::as_str).map(str::to_string)
}

pub(super) fn opt_str_or(object: &Map<String, Value>, key: &str, default: &str) -> String {
    object
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or(default)
        .to_string()
}

pub(super) fn opt_bool(object: &Map<String, Value>, key: &str, default: bool) -> bool {
    object.get(key).and_then(Value::as_bool).unwrap_or(default)
}

pub(super) fn opt_u64_lossy(object: &Map<String, Value>, key: &str) -> Option<u64> {
    object.get(key).and_then(|v| json_u64_value(v).ok())
}

pub(super) fn opt_u128_lossy(object: &Map<String, Value>, key: &str) -> Option<u128> {
    object.get(key).and_then(|v| json_u128_value(v).ok())
}

pub(super) fn string_map_from_json(value: Option<&Value>) -> BTreeMap<String, String> {
    value
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect()
        })
        .unwrap_or_default()
}

pub(super) fn json_u64(value: u64) -> Value {
    Value::String(value.to_string())
}

pub(super) fn json_u128(value: u128) -> Value {
    Value::String(value.to_string())
}

pub(super) fn optional_u64_json(value: Option<u64>) -> Value {
    value.map(json_u64).unwrap_or(Value::Null)
}

pub(super) fn string_array_from_json(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

pub(super) fn physical_array_from_json<T>(
    value: Option<&Value>,
    item_from_json: fn(&Value) -> RdbFileResult<T>,
) -> RdbFileResult<Vec<T>> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let values = value
        .as_array()
        .ok_or_else(|| invalid("physical array field must be an array"))?;
    values.iter().map(item_from_json).collect()
}

pub(super) fn page_location_json_value(loc: PhysicalPageLocation) -> Value {
    json_obj!(
        "page_id" => json_u64(loc.page_id as u64),
        "offset" => json_u64(loc.offset as u64),
        "length" => json_u64(loc.length as u64),
    )
}

pub(super) fn page_location_from_json_value(value: &Value) -> RdbFileResult<PhysicalPageLocation> {
    let object = expect_object(value, "page location")?;
    Ok(PhysicalPageLocation {
        page_id: json_u64_required(object, "page_id")? as u32,
        offset: json_u64_required(object, "offset")? as u32,
        length: json_u64_required(object, "length")? as u32,
    })
}

pub(super) fn manifest_event_kind_as_str(kind: ManifestEventKind) -> &'static str {
    match kind {
        ManifestEventKind::Insert => "insert",
        ManifestEventKind::Update => "update",
        ManifestEventKind::Remove => "remove",
        ManifestEventKind::Checkpoint => "checkpoint",
    }
}

pub(super) fn manifest_event_kind_from_str(value: &str) -> RdbFileResult<ManifestEventKind> {
    match value {
        "insert" => Ok(ManifestEventKind::Insert),
        "update" => Ok(ManifestEventKind::Update),
        "remove" => Ok(ManifestEventKind::Remove),
        "checkpoint" => Ok(ManifestEventKind::Checkpoint),
        other => Err(invalid(format!(
            "unsupported manifest event kind '{other}'"
        ))),
    }
}

pub(super) fn invalid(message: impl Into<String>) -> RdbFileError {
    RdbFileError::InvalidOperation(message.into())
}
