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

use crate::json::Value as JsonValue;
pub(crate) use crate::json_conversion::{json_map, json_obj};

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
