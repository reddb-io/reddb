//! How the tags of time series rows become JSON.

use reddb_types::Value;

/// Wrap a `HashMap<String, String>` tag set as a `Value::Json` blob so it
/// round-trips through the schema layer unchanged.
pub(crate) fn timeseries_tags_json_value(
    tags: &std::collections::HashMap<String, String>,
) -> Value {
    let object = tags
        .iter()
        .map(|(key, value)| (key.clone(), decode_stored_tag_value(value)))
        .collect();
    let json = crate::json::Value::Object(object);
    Value::Json(crate::json::to_vec(&json).unwrap_or_default())
}

pub(crate) use reddb_engine::query::records::{
    decode_stored_tag_value, TIMESERIES_TAG_JSON_PREFIX,
};
