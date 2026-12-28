//! How the tags of time series rows become JSON.

pub(crate) use reddb_engine::query::records::{
    decode_stored_tag_value, timeseries_tags_value as timeseries_tags_json_value,
    TIMESERIES_TAG_JSON_PREFIX,
};
