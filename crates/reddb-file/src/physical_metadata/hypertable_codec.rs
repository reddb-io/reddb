use super::json_helpers::*;
use super::types::{PersistedPhysicalHypertable, PersistedPhysicalHypertableChunk};
use crate::RdbFileResult;
use serde_json::Value;

pub(super) fn hypertable_chunk_json_value(chunk: &PersistedPhysicalHypertableChunk) -> Value {
    json_obj!(
        "start_ns" => json_u64(chunk.start_ns),
        "end_ns_exclusive" => json_u64(chunk.end_ns_exclusive),
        "row_count" => json_u64(chunk.row_count),
        "min_ts_ns" => json_u64(chunk.min_ts_ns),
        "max_ts_ns" => json_u64(chunk.max_ts_ns),
        "sealed" => chunk.sealed,
        "ttl_override_ns" => optional_u64_json(chunk.ttl_override_ns),
        "columnar_page" => chunk.columnar_page.map(page_location_json_value),
        "columnar_derived" => chunk.columnar_derived,
    )
}

pub(super) fn hypertable_chunk_from_json_value(
    value: &Value,
) -> RdbFileResult<PersistedPhysicalHypertableChunk> {
    let object = expect_object(value, "hypertable chunk")?;
    let columnar_page = opt_non_null(object, "columnar_page", page_location_from_json_value)?;
    Ok(PersistedPhysicalHypertableChunk {
        start_ns: json_u64_required(object, "start_ns")?,
        end_ns_exclusive: json_u64_required(object, "end_ns_exclusive")?,
        row_count: json_u64_required(object, "row_count")?,
        min_ts_ns: json_u64_required(object, "min_ts_ns")?,
        max_ts_ns: json_u64_required(object, "max_ts_ns")?,
        sealed: opt_bool(object, "sealed", false),
        ttl_override_ns: optional_u64_field(object, "ttl_override_ns")?,
        columnar_derived: opt_bool(object, "columnar_derived", columnar_page.is_some()),
        columnar_page,
    })
}

pub(super) fn hypertable_json_value(hypertable: &PersistedPhysicalHypertable) -> Value {
    json_obj!(
        "name" => hypertable.name.as_str(),
        "time_column" => hypertable.time_column.as_str(),
        "chunk_interval_ns" => json_u64(hypertable.chunk_interval_ns),
        "default_ttl_ns" => optional_u64_json(hypertable.default_ttl_ns),
        "chunks" => hypertable.chunks.iter().map(hypertable_chunk_json_value).collect::<Vec<_>>(),
    )
}

pub(super) fn hypertable_from_json_value(
    value: &Value,
) -> RdbFileResult<PersistedPhysicalHypertable> {
    let object = expect_object(value, "hypertable")?;
    let chunks = object
        .get("chunks")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .map(hypertable_chunk_from_json_value)
                .collect::<RdbFileResult<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();
    Ok(PersistedPhysicalHypertable {
        name: json_string_required(object, "name")?,
        time_column: json_string_required(object, "time_column")?,
        chunk_interval_ns: json_u64_required(object, "chunk_interval_ns")?,
        default_ttl_ns: optional_u64_field(object, "default_ttl_ns")?,
        chunks,
    })
}
