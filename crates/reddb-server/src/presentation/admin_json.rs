use crate::json::{Map, Value as JsonValue};

pub(crate) fn indexes_json(indexes: &[crate::PhysicalIndexState]) -> JsonValue {
    JsonValue::Array(indexes.iter().map(index_json).collect())
}

pub(crate) fn index_json(index: &crate::PhysicalIndexState) -> JsonValue {
    crate::json!({
        "name": index.name.clone(),
        "kind": index.kind.as_str().to_string(),
        "collection": match &index.collection {
            Some(collection) => JsonValue::String(collection.clone()),
            None => JsonValue::Null,
        },
        "enabled": index.enabled,
        "entries": crate::presentation::catalog_json::count_json(index.entries),
        "estimated_memory_bytes": index.estimated_memory_bytes.to_string(),
        "last_refresh_ms": match index.last_refresh_ms {
            Some(value) => JsonValue::String(value.to_string()),
            None => JsonValue::Null,
        },
        "backend": index.backend.clone(),
        "artifact_kind": match &index.artifact_kind {
            Some(value) => JsonValue::String(value.clone()),
            None => JsonValue::Null,
        },
        "artifact_root_page": match index.artifact_root_page {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "artifact_checksum": match index.artifact_checksum {
            Some(value) => JsonValue::String(value.to_string()),
            None => JsonValue::Null,
        },
        "build_state": index.build_state.clone(),
    })
}

pub(crate) fn graph_projections_json(projections: &[crate::PhysicalGraphProjection]) -> JsonValue {
    JsonValue::Array(projections.iter().map(graph_projection_json).collect())
}

pub(crate) fn graph_projection_json(projection: &crate::PhysicalGraphProjection) -> JsonValue {
    crate::json!({
        "name": projection.name.clone(),
        "created_at_unix_ms": projection.created_at_unix_ms.to_string(),
        "updated_at_unix_ms": projection.updated_at_unix_ms.to_string(),
        "state": projection.state.clone(),
        "source": projection.source.clone(),
        "node_labels": JsonValue::Array(
            projection
                .node_labels
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "node_types": JsonValue::Array(
            projection
                .node_types
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "edge_labels": JsonValue::Array(
            projection
                .edge_labels
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "last_materialized_sequence": projection
            .last_materialized_sequence
            .map(|value| JsonValue::String(value.to_string()))
            .unwrap_or(JsonValue::Null),
    })
}

pub(crate) fn analytics_jobs_json(jobs: &[crate::PhysicalAnalyticsJob]) -> JsonValue {
    JsonValue::Array(jobs.iter().map(analytics_job_json).collect())
}

pub(crate) fn analytics_job_json(job: &crate::PhysicalAnalyticsJob) -> JsonValue {
    crate::json!({
        "id": job.id.clone(),
        "kind": job.kind.clone(),
        "state": job.state.clone(),
        "projection": match &job.projection {
            Some(projection) => JsonValue::String(projection.clone()),
            None => JsonValue::Null,
        },
        "created_at_unix_ms": job.created_at_unix_ms.to_string(),
        "updated_at_unix_ms": job.updated_at_unix_ms.to_string(),
        "last_run_sequence": job.last_run_sequence
            .map(|value| JsonValue::String(value.to_string()))
            .unwrap_or(JsonValue::Null),
        "metadata": JsonValue::Object(
            job.metadata
                .iter()
                .map(|(key, value)| (key.clone(), JsonValue::String(value.clone())))
                .collect(),
        ),
    })
}
