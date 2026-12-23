use super::json_helpers::*;
use super::types::{PersistedPhysicalHypertable, PersistedPhysicalHypertableChunk};
use crate::RdbFileResult;

pub(super) fn hypertable_chunk_json_value(
    chunk: &PersistedPhysicalHypertableChunk,
) -> serde_json::Value {
    let mut object = serde_json::Map::new();
    object.insert("start_ns".to_string(), json_u64(chunk.start_ns));
    object.insert(
        "end_ns_exclusive".to_string(),
        json_u64(chunk.end_ns_exclusive),
    );
    object.insert("row_count".to_string(), json_u64(chunk.row_count));
    object.insert("min_ts_ns".to_string(), json_u64(chunk.min_ts_ns));
    object.insert("max_ts_ns".to_string(), json_u64(chunk.max_ts_ns));
    object.insert("sealed".to_string(), serde_json::Value::Bool(chunk.sealed));
    object.insert(
        "ttl_override_ns".to_string(),
        chunk
            .ttl_override_ns
            .map(json_u64)
            .unwrap_or(serde_json::Value::Null),
    );
    object.insert(
        "columnar_page".to_string(),
        chunk
            .columnar_page
            .map(page_location_json_value)
            .unwrap_or(serde_json::Value::Null),
    );
    object.insert(
        "columnar_derived".to_string(),
        serde_json::Value::Bool(chunk.columnar_derived),
    );
    serde_json::Value::Object(object)
}

pub(super) fn hypertable_chunk_from_json_value(
    value: &serde_json::Value,
) -> RdbFileResult<PersistedPhysicalHypertableChunk> {
    let object = expect_object(value, "hypertable chunk")?;
    let columnar_page = match object.get("columnar_page") {
        Some(serde_json::Value::Null) | None => None,
        Some(value) => Some(page_location_from_json_value(value)?),
    };
    let columnar_derived = object
        .get("columnar_derived")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(columnar_page.is_some());
    Ok(PersistedPhysicalHypertableChunk {
        start_ns: json_u64_required(object, "start_ns")?,
        end_ns_exclusive: json_u64_required(object, "end_ns_exclusive")?,
        row_count: json_u64_required(object, "row_count")?,
        min_ts_ns: json_u64_required(object, "min_ts_ns")?,
        max_ts_ns: json_u64_required(object, "max_ts_ns")?,
        sealed: object
            .get("sealed")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        ttl_override_ns: match object.get("ttl_override_ns") {
            Some(serde_json::Value::Null) | None => None,
            Some(value) => Some(json_u64_value(value)?),
        },
        columnar_page,
        columnar_derived,
    })
}

pub(super) fn hypertable_json_value(hypertable: &PersistedPhysicalHypertable) -> serde_json::Value {
    let mut object = serde_json::Map::new();
    object.insert(
        "name".to_string(),
        serde_json::Value::String(hypertable.name.clone()),
    );
    object.insert(
        "time_column".to_string(),
        serde_json::Value::String(hypertable.time_column.clone()),
    );
    object.insert(
        "chunk_interval_ns".to_string(),
        json_u64(hypertable.chunk_interval_ns),
    );
    object.insert(
        "default_ttl_ns".to_string(),
        hypertable
            .default_ttl_ns
            .map(json_u64)
            .unwrap_or(serde_json::Value::Null),
    );
    if let Some(seal) = hypertable.projection_seal {
        object.insert("projection_seal".to_string(), serde_json::json!(seal));
    }
    if hypertable.chunks_complete {
        object.insert("chunks_complete".to_string(), serde_json::json!(true));
    }
    object.insert(
        "chunks".to_string(),
        serde_json::Value::Array(
            hypertable
                .chunks
                .iter()
                .map(hypertable_chunk_json_value)
                .collect(),
        ),
    );
    serde_json::Value::Object(object)
}

pub(super) fn hypertable_from_json_value(
    value: &serde_json::Value,
) -> RdbFileResult<PersistedPhysicalHypertable> {
    let object = expect_object(value, "hypertable")?;
    Ok(PersistedPhysicalHypertable {
        name: json_string_required(object, "name")?,
        time_column: json_string_required(object, "time_column")?,
        chunk_interval_ns: json_u64_required(object, "chunk_interval_ns")?,
        default_ttl_ns: match object.get("default_ttl_ns") {
            Some(serde_json::Value::Null) | None => None,
            Some(value) => Some(json_u64_value(value)?),
        },
        projection_seal: object
            .get("projection_seal")
            .and_then(|value| serde_json::from_value(value.clone()).ok()),
        chunks_complete: object
            .get("chunks_complete")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        chunks: object
            .get("chunks")
            .and_then(serde_json::Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .map(hypertable_chunk_from_json_value)
                    .collect::<RdbFileResult<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default(),
    })
}
