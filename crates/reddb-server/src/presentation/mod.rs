pub(crate) mod admin_json;
pub(crate) mod cache;
pub(crate) mod capabilities_json;
pub(crate) mod catalog_json;
pub(crate) mod cluster_status_json;
pub(crate) mod deployment_json;
pub(crate) mod entity_json;
pub(crate) mod graph_json;
pub(crate) mod native_json;
pub(crate) mod native_state_json;
pub(crate) mod ops_json;
pub(crate) mod query_json;
pub(crate) mod query_plan_json;
pub(crate) mod query_result;
pub(crate) mod query_result_json;
pub(crate) mod query_view;
pub(crate) mod serverless_json;

use crate::json::{Map, Value as JsonValue};

/// Move-friendly conversion into `JsonValue` used by `json_obj!` / `json_map!`
/// to avoid the deep clones of `serde_json::to_value(&v)` while keeping exact
/// wire-format parity (`Number(v as f64)` for numeric scalars).
pub(crate) trait IntoJson {
    fn into_json(self) -> JsonValue;
}

macro_rules! impl_into_json {
    ($($ty:ty => |$v:ident| $body:expr),+ $(,)?) => {
        $(impl IntoJson for $ty {
            fn into_json(self) -> JsonValue {
                let $v = self;
                $body
            }
        })+
    };
}

macro_rules! impl_into_json_number {
    ($($ty:ty),+ $(,)?) => {
        $(impl IntoJson for $ty {
            fn into_json(self) -> JsonValue { JsonValue::Number(self as f64) }
        })+
    };
}

impl_into_json_number!(u8, u16, u32, u64, u128, usize, i32, i64, f32, f64);

impl_into_json!(
    JsonValue => |v| v,
    Map<String, JsonValue> => |v| JsonValue::Object(v),
    bool => |v| JsonValue::Bool(v),
    String => |v| JsonValue::String(v),
    &str => |v| JsonValue::String(v.to_string()),
    &String => |v| JsonValue::String(v.clone()),
    Vec<JsonValue> => |v| JsonValue::Array(v),
    Vec<String> => |v| JsonValue::Array(v.into_iter().map(JsonValue::String).collect()),
    Vec<&str> => |v| JsonValue::Array(v.into_iter().map(|s| JsonValue::String(s.to_string())).collect()),
    &[String] => |v| JsonValue::Array(v.iter().cloned().map(JsonValue::String).collect()),
    &Vec<String> => |v| v.as_slice().into_json(),
    &[&str] => |v| JsonValue::Array(v.iter().map(|s| JsonValue::String((*s).to_string())).collect()),
    &[f32] => |v| JsonValue::Array(v.iter().map(|n| JsonValue::Number(*n as f64)).collect()),
    &[u32] => |v| JsonValue::Array(v.iter().map(|n| JsonValue::Number(*n as f64)).collect()),
    &Option<String> => |v| v.as_deref().into_json(),
);

impl<T: IntoJson> IntoJson for Option<T> {
    fn into_json(self) -> JsonValue {
        match self {
            Some(value) => value.into_json(),
            None => JsonValue::Null,
        }
    }
}

pub(crate) fn json_array<T>(items: &[T], f: impl FnMut(&T) -> JsonValue) -> JsonValue {
    JsonValue::Array(items.iter().map(f).collect())
}

pub(crate) fn string_map_json<'a>(
    entries: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> JsonValue {
    JsonValue::Object(
        entries
            .into_iter()
            .map(|(k, v)| (k.clone(), JsonValue::String(v.clone())))
            .collect(),
    )
}

pub(crate) fn opt_string<T: ToString>(value: Option<T>) -> Option<String> {
    value.map(|v| v.to_string())
}

macro_rules! json_map {
    (@put $map:ident $(,)?) => {};
    (@put $map:ident, ? $key:literal : $val:expr $(, $($rest:tt)*)?) => {
        if let Some(value) = $val {
            $map.insert($key.to_string(), crate::presentation::IntoJson::into_json(value));
        }
        crate::presentation::json_map! { @put $map $(, $($rest)*)? }
    };
    (@put $map:ident, if $cond:expr => $key:literal : $val:expr $(, $($rest:tt)*)?) => {
        if $cond {
            $map.insert($key.to_string(), crate::presentation::IntoJson::into_json($val));
        }
        crate::presentation::json_map! { @put $map $(, $($rest)*)? }
    };
    (@put $map:ident, $key:literal : $val:expr $(, $($rest:tt)*)?) => {
        $map.insert($key.to_string(), crate::presentation::IntoJson::into_json($val));
        crate::presentation::json_map! { @put $map $(, $($rest)*)? }
    };
    () => {
        crate::json::Map::new()
    };
    ($($body:tt)+) => {{
        let mut map = crate::json::Map::new();
        crate::presentation::json_map! { @put map, $($body)+ }
        map
    }};
}

macro_rules! json_obj {
    ($($body:tt)*) => {
        crate::json::Value::Object(crate::presentation::json_map!($($body)*))
    };
}

pub(crate) use json_map;
pub(crate) use json_obj;
