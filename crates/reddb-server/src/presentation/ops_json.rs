use crate::health::{HealthIssue, HealthReport, HealthState};
use crate::json::{Map, Value as JsonValue};
use crate::storage::unified::devx::PhysicalAuthorityStatus;
use crate::storage::unified::store::NativeRegistrySummary;

pub(crate) fn health_json(report: &HealthReport) -> JsonValue {
    let list = |issues: &[HealthIssue]| {
        issues
            .iter()
            .map(|issue| {
                crate::json!({
                    "component": issue.component.clone(),
                    "message": issue.message.clone(),
                })
            })
            .collect()
    };

    let diagnostics = report
        .diagnostics
        .iter()
        .map(|(key, value)| (key.clone(), JsonValue::String(value.clone())))
        .collect();

    crate::json!({
        "state": match report.state {
                HealthState::Healthy => "healthy",
                HealthState::Degraded => "degraded",
                HealthState::Unhealthy => "unhealthy",
            }
            .to_string(),
        "issues": JsonValue::Array(list(&report.issues)),
        "warnings": JsonValue::Array(list(&report.warnings)),
        "diagnostics": JsonValue::Object(diagnostics),
        "checked_at_unix_ms": report.checked_at_unix_ms as f64,
    })
}

pub(crate) fn catalog_readiness_json(
    query_ready: bool,
    write_ready: bool,
    repair_ready: bool,
    health: &HealthReport,
    authority: &PhysicalAuthorityStatus,
) -> JsonValue {
    crate::json!({
        "query_ready": query_ready,
        "write_ready": write_ready,
        "repair_ready": repair_ready,
        "health": health_json(health),
        "authority": physical_authority_status_json(authority),
    })
}

pub(crate) fn native_registry_summary_json(summary: &NativeRegistrySummary) -> JsonValue {
    crate::json!({
        "collection_count": summary.collection_count as f64,
        "index_count": summary.index_count as f64,
        "graph_projection_count": summary.graph_projection_count as f64,
        "analytics_job_count": summary.analytics_job_count as f64,
        "vector_artifact_count": summary.vector_artifact_count as f64,
        "collections_complete": summary.collections_complete,
        "indexes_complete": summary.indexes_complete,
        "graph_projections_complete": summary.graph_projections_complete,
        "analytics_jobs_complete": summary.analytics_jobs_complete,
        "vector_artifacts_complete": summary.vector_artifacts_complete,
        "omitted_collection_count": summary.omitted_collection_count as f64,
        "omitted_index_count": summary.omitted_index_count as f64,
        "omitted_graph_projection_count": summary.omitted_graph_projection_count as f64,
        "omitted_analytics_job_count": summary.omitted_analytics_job_count as f64,
        "omitted_vector_artifact_count": summary.omitted_vector_artifact_count as f64,
        "collection_names": JsonValue::Array(
            summary
                .collection_names
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "indexes": JsonValue::Array(
            summary
                .indexes
                .iter()
                .map(|index| {
                    let mut item = Map::new();
                    item.insert("name".to_string(), JsonValue::String(index.name.clone()));
                    item.insert("kind".to_string(), JsonValue::String(index.kind.clone()));
                    item.insert(
                        "collection".to_string(),
                        match &index.collection {
                            Some(collection) => JsonValue::String(collection.clone()),
                            None => JsonValue::Null,
                        },
                    );
                    item.insert("enabled".to_string(), JsonValue::Bool(index.enabled));
                    item.insert(
                        "entries".to_string(),
                        JsonValue::String(index.entries.to_string()),
                    );
                    item.insert(
                        "estimated_memory_bytes".to_string(),
                        JsonValue::String(index.estimated_memory_bytes.to_string()),
                    );
                    item.insert(
                        "last_refresh_ms".to_string(),
                        match index.last_refresh_ms {
                            Some(value) => JsonValue::String(value.to_string()),
                            None => JsonValue::Null,
                        },
                    );
                    item.insert(
                        "backend".to_string(),
                        JsonValue::String(index.backend.clone()),
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
        "graph_projections": JsonValue::Array(
            summary
                .graph_projections
                .iter()
                .map(|projection| {
                    let mut item = Map::new();
                    item.insert(
                        "name".to_string(),
                        JsonValue::String(projection.name.clone()),
                    );
                    item.insert(
                        "source".to_string(),
                        JsonValue::String(projection.source.clone()),
                    );
                    item.insert(
                        "created_at_unix_ms".to_string(),
                        JsonValue::String(projection.created_at_unix_ms.to_string()),
                    );
                    item.insert(
                        "updated_at_unix_ms".to_string(),
                        JsonValue::String(projection.updated_at_unix_ms.to_string()),
                    );
                    item.insert(
                        "node_labels".to_string(),
                        JsonValue::Array(
                            projection
                                .node_labels
                                .iter()
                                .cloned()
                                .map(JsonValue::String)
                                .collect(),
                        ),
                    );
                    item.insert(
                        "node_types".to_string(),
                        JsonValue::Array(
                            projection
                                .node_types
                                .iter()
                                .cloned()
                                .map(JsonValue::String)
                                .collect(),
                        ),
                    );
                    item.insert(
                        "edge_labels".to_string(),
                        JsonValue::Array(
                            projection
                                .edge_labels
                                .iter()
                                .cloned()
                                .map(JsonValue::String)
                                .collect(),
                        ),
                    );
                    item.insert(
                        "last_materialized_sequence".to_string(),
                        match projection.last_materialized_sequence {
                            Some(value) => JsonValue::String(value.to_string()),
                            None => JsonValue::Null,
                        },
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
        "analytics_jobs": JsonValue::Array(
            summary
                .analytics_jobs
                .iter()
                .map(|job| {
                    let mut item = Map::new();
                    item.insert("id".to_string(), JsonValue::String(job.id.clone()));
                    item.insert("kind".to_string(), JsonValue::String(job.kind.clone()));
                    item.insert(
                        "projection".to_string(),
                        match &job.projection {
                            Some(projection) => JsonValue::String(projection.clone()),
                            None => JsonValue::Null,
                        },
                    );
                    item.insert("state".to_string(), JsonValue::String(job.state.clone()));
                    item.insert(
                        "created_at_unix_ms".to_string(),
                        JsonValue::String(job.created_at_unix_ms.to_string()),
                    );
                    item.insert(
                        "updated_at_unix_ms".to_string(),
                        JsonValue::String(job.updated_at_unix_ms.to_string()),
                    );
                    item.insert(
                        "last_run_sequence".to_string(),
                        match job.last_run_sequence {
                            Some(value) => JsonValue::String(value.to_string()),
                            None => JsonValue::Null,
                        },
                    );
                    item.insert(
                        "metadata".to_string(),
                        JsonValue::Object(
                            job.metadata
                                .iter()
                                .map(|(key, value)| (key.clone(), JsonValue::String(value.clone())))
                                .collect(),
                        ),
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
        "vector_artifacts": JsonValue::Array(
            summary
                .vector_artifacts
                .iter()
                .map(|artifact| {
                    let mut item = Map::new();
                    item.insert(
                        "collection".to_string(),
                        JsonValue::String(artifact.collection.clone()),
                    );
                    item.insert(
                        "artifact_kind".to_string(),
                        JsonValue::String(artifact.artifact_kind.clone()),
                    );
                    item.insert(
                        "vector_count".to_string(),
                        JsonValue::String(artifact.vector_count.to_string()),
                    );
                    item.insert(
                        "dimension".to_string(),
                        JsonValue::Number(artifact.dimension as f64),
                    );
                    item.insert(
                        "max_layer".to_string(),
                        JsonValue::Number(artifact.max_layer as f64),
                    );
                    item.insert(
                        "serialized_bytes".to_string(),
                        JsonValue::String(artifact.serialized_bytes.to_string()),
                    );
                    item.insert(
                        "checksum".to_string(),
                        JsonValue::String(artifact.checksum.to_string()),
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
    })
}

pub(crate) fn physical_authority_status_json(status: &PhysicalAuthorityStatus) -> JsonValue {
    crate::json!({
        "preference": status.preference.clone(),
        "sidecar_available": status.sidecar_available,
        "native_state_available": status.native_state_available,
        "native_bootstrap_ready": status.native_bootstrap_ready,
        "native_registry_complete": match status.native_registry_complete {
            Some(value) => JsonValue::Bool(value),
            None => JsonValue::Null,
        },
        "native_recovery_complete": match status.native_recovery_complete {
            Some(value) => JsonValue::Bool(value),
            None => JsonValue::Null,
        },
        "native_catalog_complete": match status.native_catalog_complete {
            Some(value) => JsonValue::Bool(value),
            None => JsonValue::Null,
        },
        "sidecar_loaded_from": match &status.sidecar_loaded_from {
            Some(value) => JsonValue::String(value.clone()),
            None => JsonValue::Null,
        },
        "native_header_repair_policy": match &status.native_header_repair_policy {
            Some(value) => JsonValue::String(value.clone()),
            None => JsonValue::Null,
        },
        "metadata_sequence": match status.metadata_sequence {
            Some(value) => JsonValue::String(value.to_string()),
            None => JsonValue::Null,
        },
        "native_sequence": match status.native_sequence {
            Some(value) => JsonValue::String(value.to_string()),
            None => JsonValue::Null,
        },
        "native_metadata_last_loaded_from": match &status.native_metadata_last_loaded_from {
            Some(value) => JsonValue::String(value.clone()),
            None => JsonValue::Null,
        },
        "native_metadata_generated_at_unix_ms": match status.native_metadata_generated_at_unix_ms {
            Some(value) => JsonValue::String(value.to_string()),
            None => JsonValue::Null,
        },
    })
}
