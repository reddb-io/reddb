use super::{json_array, json_obj, opt_string, string_map_json};
use crate::json::Value as JsonValue;

pub(crate) fn indexes_json(indexes: &[crate::PhysicalIndexState]) -> JsonValue {
    json_array(indexes, index_json)
}

pub(crate) fn index_json(index: &crate::PhysicalIndexState) -> JsonValue {
    json_obj! {
        "name": &index.name,
        "kind": index.kind.as_str(),
        "collection": &index.collection,
        "enabled": index.enabled,
        "entries": index.entries,
        "estimated_memory_bytes": index.estimated_memory_bytes.to_string(),
        "last_refresh_ms": opt_string(index.last_refresh_ms),
        "backend": &index.backend,
        "artifact_kind": &index.artifact_kind,
        "artifact_root_page": index.artifact_root_page,
        "artifact_checksum": opt_string(index.artifact_checksum),
        "build_state": &index.build_state,
    }
}

pub(crate) fn graph_projections_json(projections: &[crate::PhysicalGraphProjection]) -> JsonValue {
    json_array(projections, graph_projection_json)
}

pub(crate) fn graph_projection_json(projection: &crate::PhysicalGraphProjection) -> JsonValue {
    json_obj! {
        "name": &projection.name,
        "created_at_unix_ms": projection.created_at_unix_ms.to_string(),
        "updated_at_unix_ms": projection.updated_at_unix_ms.to_string(),
        "state": &projection.state,
        "source": &projection.source,
        "node_labels": &projection.node_labels,
        "node_types": &projection.node_types,
        "edge_labels": &projection.edge_labels,
        "last_materialized_sequence": opt_string(projection.last_materialized_sequence),
    }
}

pub(crate) fn analytics_jobs_json(jobs: &[crate::PhysicalAnalyticsJob]) -> JsonValue {
    json_array(jobs, analytics_job_json)
}

pub(crate) fn analytics_job_json(job: &crate::PhysicalAnalyticsJob) -> JsonValue {
    json_obj! {
        "id": &job.id,
        "kind": &job.kind,
        "state": &job.state,
        "projection": &job.projection,
        "created_at_unix_ms": job.created_at_unix_ms.to_string(),
        "updated_at_unix_ms": job.updated_at_unix_ms.to_string(),
        "last_run_sequence": opt_string(job.last_run_sequence),
        "metadata": string_map_json(&job.metadata),
    }
}
