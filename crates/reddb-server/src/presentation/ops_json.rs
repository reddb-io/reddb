use super::{json_array, json_obj, opt_string, string_map_json};
use crate::health::{HealthReport, HealthState};
use crate::json::Value as JsonValue;
use crate::storage::unified::devx::PhysicalAuthorityStatus;
use crate::storage::unified::store::NativeRegistrySummary;

pub(crate) fn health_json(report: &HealthReport) -> JsonValue {
    let state = match report.state {
        HealthState::Healthy => "healthy",
        HealthState::Degraded => "degraded",
        HealthState::Unhealthy => "unhealthy",
    };
    json_obj! {
        "state": state,
        "issues": json_array(&report.issues, |issue| json_obj! {
            "component": &issue.component,
            "message": &issue.message,
        }),
        "diagnostics": string_map_json(&report.diagnostics),
        "checked_at_unix_ms": report.checked_at_unix_ms,
    }
}

pub(crate) fn catalog_readiness_json(
    query_ready: bool,
    write_ready: bool,
    repair_ready: bool,
    health: &HealthReport,
    authority: &PhysicalAuthorityStatus,
) -> JsonValue {
    json_obj! {
        "query_ready": query_ready,
        "write_ready": write_ready,
        "repair_ready": repair_ready,
        "health": health_json(health),
        "authority": physical_authority_status_json(authority),
    }
}

pub(crate) fn native_registry_summary_json(summary: &NativeRegistrySummary) -> JsonValue {
    json_obj! {
        "collection_count": summary.collection_count,
        "index_count": summary.index_count,
        "graph_projection_count": summary.graph_projection_count,
        "analytics_job_count": summary.analytics_job_count,
        "vector_artifact_count": summary.vector_artifact_count,
        "collections_complete": summary.collections_complete,
        "indexes_complete": summary.indexes_complete,
        "graph_projections_complete": summary.graph_projections_complete,
        "analytics_jobs_complete": summary.analytics_jobs_complete,
        "vector_artifacts_complete": summary.vector_artifacts_complete,
        "omitted_collection_count": summary.omitted_collection_count,
        "omitted_index_count": summary.omitted_index_count,
        "omitted_graph_projection_count": summary.omitted_graph_projection_count,
        "omitted_analytics_job_count": summary.omitted_analytics_job_count,
        "omitted_vector_artifact_count": summary.omitted_vector_artifact_count,
        "collection_names": &summary.collection_names,
        "indexes": json_array(&summary.indexes, |index| json_obj! {
            "name": &index.name,
            "kind": &index.kind,
            "collection": &index.collection,
            "enabled": index.enabled,
            "entries": index.entries.to_string(),
            "estimated_memory_bytes": index.estimated_memory_bytes.to_string(),
            "last_refresh_ms": opt_string(index.last_refresh_ms),
            "backend": &index.backend,
        }),
        "graph_projections": json_array(&summary.graph_projections, |projection| json_obj! {
            "name": &projection.name,
            "source": &projection.source,
            "created_at_unix_ms": projection.created_at_unix_ms.to_string(),
            "updated_at_unix_ms": projection.updated_at_unix_ms.to_string(),
            "node_labels": &projection.node_labels,
            "node_types": &projection.node_types,
            "edge_labels": &projection.edge_labels,
            "last_materialized_sequence": opt_string(projection.last_materialized_sequence),
        }),
        "analytics_jobs": json_array(&summary.analytics_jobs, |job| json_obj! {
            "id": &job.id,
            "kind": &job.kind,
            "projection": &job.projection,
            "state": &job.state,
            "created_at_unix_ms": job.created_at_unix_ms.to_string(),
            "updated_at_unix_ms": job.updated_at_unix_ms.to_string(),
            "last_run_sequence": opt_string(job.last_run_sequence),
            "metadata": string_map_json(&job.metadata),
        }),
        "vector_artifacts": json_array(&summary.vector_artifacts, |artifact| json_obj! {
            "collection": &artifact.collection,
            "artifact_kind": &artifact.artifact_kind,
            "vector_count": artifact.vector_count.to_string(),
            "dimension": artifact.dimension,
            "max_layer": artifact.max_layer,
            "serialized_bytes": artifact.serialized_bytes.to_string(),
            "checksum": artifact.checksum.to_string(),
        }),
    }
}

pub(crate) fn physical_authority_status_json(status: &PhysicalAuthorityStatus) -> JsonValue {
    json_obj! {
        "preference": &status.preference,
        "sidecar_available": status.sidecar_available,
        "native_state_available": status.native_state_available,
        "native_bootstrap_ready": status.native_bootstrap_ready,
        "native_registry_complete": status.native_registry_complete,
        "native_recovery_complete": status.native_recovery_complete,
        "native_catalog_complete": status.native_catalog_complete,
        "sidecar_loaded_from": &status.sidecar_loaded_from,
        "native_header_repair_policy": &status.native_header_repair_policy,
        "metadata_sequence": opt_string(status.metadata_sequence),
        "native_sequence": opt_string(status.native_sequence),
        "native_metadata_last_loaded_from": &status.native_metadata_last_loaded_from,
        "native_metadata_generated_at_unix_ms": opt_string(status.native_metadata_generated_at_unix_ms),
    }
}
