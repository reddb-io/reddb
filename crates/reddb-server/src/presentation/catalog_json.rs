use crate::catalog::{
    CatalogAnalyticsJobStatus, CatalogAttentionSummary, CatalogConsistencyReport,
    CatalogGraphProjectionStatus, CatalogIndexStatus, CatalogModelSnapshot, CollectionDescriptor,
    CollectionModel, SchemaMode,
};
use crate::json::{Map, Value as JsonValue};
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) fn count_json(count: usize) -> JsonValue {
    if count == crate::catalog::COUNT_LEFT_OUT {
        return JsonValue::Null;
    }
    JsonValue::Number(count as f64)
}

pub(crate) fn readiness_json(kind: &str, ready: bool) -> JsonValue {
    crate::json!({ "kind": kind.to_string(), "ready": ready })
}

pub(crate) fn catalog_model_snapshot_json(snapshot: &CatalogModelSnapshot) -> JsonValue {
    let mut summary_stats = Map::new();
    for (name, stats) in &snapshot.summary.stats_by_collection {
        summary_stats.insert(
            name.clone(),
            crate::json!({
                "entities": count_json(stats.entities),
                "cross_refs": count_json(stats.cross_refs),
                "segments": stats.segments as f64,
            }),
        );
    }

    let collections = snapshot
        .collections
        .iter()
        .map(collection_descriptor_json)
        .collect();

    let mut summary = Map::new();
    summary.insert(
        "name".to_string(),
        JsonValue::String(snapshot.summary.name.clone()),
    );
    summary.insert(
        "total_entities".to_string(),
        count_json(snapshot.summary.total_entities),
    );
    summary.insert(
        "total_collections".to_string(),
        JsonValue::Number(snapshot.summary.total_collections as f64),
    );
    summary.insert(
        "updated_at_unix_ms".to_string(),
        JsonValue::Number(unix_ms(snapshot.summary.updated_at) as f64),
    );
    summary.insert(
        "stats_by_collection".to_string(),
        JsonValue::Object(summary_stats),
    );
    summary.insert(
        "queryable_index_count".to_string(),
        JsonValue::Number(snapshot.queryable_index_count as f64),
    );
    summary.insert(
        "indexes_requiring_rebuild_count".to_string(),
        JsonValue::Number(snapshot.indexes_requiring_rebuild_count as f64),
    );
    summary.insert(
        "queryable_graph_projection_count".to_string(),
        JsonValue::Number(snapshot.queryable_graph_projection_count as f64),
    );
    summary.insert(
        "graph_projections_requiring_rematerialization_count".to_string(),
        JsonValue::Number(snapshot.graph_projections_requiring_rematerialization_count as f64),
    );
    summary.insert(
        "executable_analytics_job_count".to_string(),
        JsonValue::Number(snapshot.executable_analytics_job_count as f64),
    );
    summary.insert(
        "analytics_jobs_requiring_rerun_count".to_string(),
        JsonValue::Number(snapshot.analytics_jobs_requiring_rerun_count as f64),
    );

    crate::json!({
        "summary": JsonValue::Object(summary),
        "collections": JsonValue::Array(collections),
        "declared_indexes": crate::presentation::admin_json::indexes_json(&snapshot.declared_indexes),
        "declared_graph_projections": crate::presentation::admin_json::graph_projections_json(
            &snapshot.declared_graph_projections,
        ),
        "declared_analytics_jobs": crate::presentation::admin_json::analytics_jobs_json(&snapshot.declared_analytics_jobs),
        "operational_indexes": crate::presentation::admin_json::indexes_json(&snapshot.operational_indexes),
        "operational_graph_projections": crate::presentation::admin_json::graph_projections_json(
            &snapshot.operational_graph_projections,
        ),
        "operational_analytics_jobs": crate::presentation::admin_json::analytics_jobs_json(&snapshot.operational_analytics_jobs),
        "index_statuses": JsonValue::Array(
            snapshot
                .index_statuses
                .iter()
                .map(index_status_json)
                .collect(),
        ),
        "graph_projection_statuses": JsonValue::Array(
            snapshot
                .graph_projection_statuses
                .iter()
                .map(graph_projection_status_json)
                .collect(),
        ),
        "analytics_job_statuses": JsonValue::Array(
            snapshot
                .analytics_job_statuses
                .iter()
                .map(analytics_job_status_json)
                .collect(),
        ),
    })
}

pub(crate) fn catalog_model_snapshot_with_readiness_json(
    snapshot: &CatalogModelSnapshot,
    readiness: JsonValue,
) -> JsonValue {
    let mut object = match catalog_model_snapshot_json(snapshot) {
        JsonValue::Object(object) => object,
        _ => Map::new(),
    };
    object.insert("readiness".to_string(), readiness);
    JsonValue::Object(object)
}

pub(crate) fn catalog_attention_summary_json(summary: &CatalogAttentionSummary) -> JsonValue {
    crate::json!({
        "collections_requiring_attention": summary.collections_requiring_attention as f64,
        "indexes_requiring_attention": summary.indexes_requiring_attention as f64,
        "graph_projections_requiring_attention": summary.graph_projections_requiring_attention as f64,
        "analytics_jobs_requiring_attention": summary.analytics_jobs_requiring_attention as f64,
        "top_collection": summary
            .top_collection
            .as_ref()
            .map(collection_readiness_json)
            .unwrap_or(JsonValue::Null),
        "top_index": summary
            .top_index
            .as_ref()
            .map(index_status_json)
            .unwrap_or(JsonValue::Null),
        "top_graph_projection": summary
            .top_graph_projection
            .as_ref()
            .map(graph_projection_status_json)
            .unwrap_or(JsonValue::Null),
        "top_analytics_job": summary
            .top_analytics_job
            .as_ref()
            .map(analytics_job_status_json)
            .unwrap_or(JsonValue::Null),
    })
}

pub(crate) fn index_status_json(status: &CatalogIndexStatus) -> JsonValue {
    crate::json!({
        "name": status.name.clone(),
        "collection": status
            .collection
            .clone()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
        "kind": status.kind.clone(),
        "declared": status.declared,
        "operational": status.operational,
        "enabled": status.enabled,
        "build_state": status
            .build_state
            .clone()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
        "artifact_state": status.artifact_state.as_str().to_string(),
        "queryable": status.queryable,
        "requires_rebuild": status.requires_rebuild,
        "attention_score": status.attention_score as f64,
        "attention_reasons": JsonValue::Array(
            status
                .attention_reasons
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "in_sync": status.in_sync,
    })
}

pub(crate) fn catalog_index_statuses_json(statuses: &[CatalogIndexStatus]) -> JsonValue {
    JsonValue::Array(statuses.iter().map(index_status_json).collect())
}

pub(crate) fn catalog_index_attention_json(statuses: &[CatalogIndexStatus]) -> JsonValue {
    JsonValue::Array(
        statuses
            .iter()
            .filter(|status| status.attention_score > 0)
            .map(index_status_json)
            .collect(),
    )
}

pub(crate) fn graph_projection_status_json(status: &CatalogGraphProjectionStatus) -> JsonValue {
    crate::json!({
        "name": status.name.clone(),
        "source": status
            .source
            .clone()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
        "lifecycle_state": status.lifecycle_state.clone(),
        "declared": status.declared,
        "operational": status.operational,
        "in_sync": status.in_sync,
        "queryable": status.queryable,
        "requires_rematerialization": status.requires_rematerialization,
        "last_materialized_sequence": status
            .last_materialized_sequence
            .map(|value| JsonValue::Number(value as f64))
            .unwrap_or(JsonValue::Null),
        "dependent_job_count": status.dependent_job_count as f64,
        "active_dependent_job_count": status.active_dependent_job_count as f64,
        "stale_dependent_job_count": status.stale_dependent_job_count as f64,
        "dependent_jobs_in_sync": status.dependent_jobs_in_sync,
        "rerun_required": status.rerun_required,
        "attention_score": status.attention_score as f64,
        "attention_reasons": JsonValue::Array(
            status
                .attention_reasons
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
    })
}

pub(crate) fn catalog_graph_projection_statuses_json(
    statuses: &[CatalogGraphProjectionStatus],
) -> JsonValue {
    JsonValue::Array(statuses.iter().map(graph_projection_status_json).collect())
}

pub(crate) fn catalog_graph_projection_attention_json(
    statuses: &[CatalogGraphProjectionStatus],
) -> JsonValue {
    JsonValue::Array(
        statuses
            .iter()
            .filter(|status| status.attention_score > 0)
            .map(graph_projection_status_json)
            .collect(),
    )
}

pub(crate) fn analytics_job_status_json(status: &CatalogAnalyticsJobStatus) -> JsonValue {
    crate::json!({
        "id": status.id.clone(),
        "kind": status.kind.clone(),
        "projection": status
            .projection
            .clone()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
        "state": status.state.clone(),
        "lifecycle_state": status.lifecycle_state.clone(),
        "declared": status.declared,
        "operational": status.operational,
        "in_sync": status.in_sync,
        "last_run_sequence": status
            .last_run_sequence
            .map(|value| JsonValue::Number(value as f64))
            .unwrap_or(JsonValue::Null),
        "projection_declared": status
            .projection_declared
            .map(JsonValue::Bool)
            .unwrap_or(JsonValue::Null),
        "projection_operational": status
            .projection_operational
            .map(JsonValue::Bool)
            .unwrap_or(JsonValue::Null),
        "projection_lifecycle_state": status
            .projection_lifecycle_state
            .clone()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
        "dependency_in_sync": status
            .dependency_in_sync
            .map(JsonValue::Bool)
            .unwrap_or(JsonValue::Null),
        "executable": status.executable,
        "requires_rerun": status.requires_rerun,
        "attention_score": status.attention_score as f64,
        "attention_reasons": JsonValue::Array(
            status
                .attention_reasons
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
    })
}

pub(crate) fn catalog_analytics_job_statuses_json(
    statuses: &[CatalogAnalyticsJobStatus],
) -> JsonValue {
    JsonValue::Array(statuses.iter().map(analytics_job_status_json).collect())
}

pub(crate) fn catalog_analytics_job_attention_json(
    statuses: &[CatalogAnalyticsJobStatus],
) -> JsonValue {
    JsonValue::Array(
        statuses
            .iter()
            .filter(|status| status.attention_score > 0)
            .map(analytics_job_status_json)
            .collect(),
    )
}

pub(crate) fn catalog_consistency_json(report: &CatalogConsistencyReport) -> JsonValue {
    let mut object = crate::json_map!({
        "declared_index_count": report.declared_index_count as f64,
        "operational_index_count": report.operational_index_count as f64,
        "declared_graph_projection_count": report.declared_graph_projection_count as f64,
        "operational_graph_projection_count": report.operational_graph_projection_count as f64,
        "declared_analytics_job_count": report.declared_analytics_job_count as f64,
        "operational_analytics_job_count": report.operational_analytics_job_count as f64,
    });
    let string_array = |values: &[String]| {
        JsonValue::Array(values.iter().cloned().map(JsonValue::String).collect())
    };
    object.insert(
        "missing_operational_indexes".to_string(),
        string_array(&report.missing_operational_indexes),
    );
    object.insert(
        "undeclared_operational_indexes".to_string(),
        string_array(&report.undeclared_operational_indexes),
    );
    object.insert(
        "missing_operational_graph_projections".to_string(),
        string_array(&report.missing_operational_graph_projections),
    );
    object.insert(
        "undeclared_operational_graph_projections".to_string(),
        string_array(&report.undeclared_operational_graph_projections),
    );
    object.insert(
        "missing_operational_analytics_jobs".to_string(),
        string_array(&report.missing_operational_analytics_jobs),
    );
    object.insert(
        "undeclared_operational_analytics_jobs".to_string(),
        string_array(&report.undeclared_operational_analytics_jobs),
    );
    JsonValue::Object(object)
}

pub(crate) fn collection_readiness_json(descriptor: &CollectionDescriptor) -> JsonValue {
    crate::json!({
        "name": descriptor.name.clone(),
        "model": collection_model_str(descriptor.model).to_string(),
        "profile": descriptor.profile.clone(),
        "traits": JsonValue::Array(
            descriptor
                .traits
                .iter()
                .map(|t| JsonValue::String(t.clone()))
                .collect(),
        ),
        "contract_present": descriptor.contract_present,
        "contract_origin": descriptor
            .contract_origin
            .map(|origin| JsonValue::String(contract_origin_str(origin).to_string()))
            .unwrap_or(JsonValue::Null),
        "declared_model": descriptor
            .declared_model
            .map(|model| JsonValue::String(collection_model_str(model).to_string()))
            .unwrap_or(JsonValue::Null),
        "observed_model": collection_model_str(descriptor.observed_model).to_string(),
        "queue_mode": descriptor
            .queue_mode
            .map(|mode| JsonValue::String(mode.as_str().to_string()))
            .unwrap_or(JsonValue::Null),
        "declared_schema_mode": descriptor
            .declared_schema_mode
            .map(|mode| JsonValue::String(schema_mode_str(mode).to_string()))
            .unwrap_or(JsonValue::Null),
        "observed_schema_mode": schema_mode_str(descriptor.observed_schema_mode).to_string(),
        "resources_in_sync": descriptor.resources_in_sync,
        "attention_required": descriptor.attention_required,
        "attention_score": descriptor.attention_score as f64,
        "attention_reasons": JsonValue::Array(
            descriptor
                .attention_reasons
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "queryable_index_count": descriptor.queryable_index_count as f64,
        "indexes_requiring_rebuild_count": descriptor.indexes_requiring_rebuild_count as f64,
        "queryable_graph_projection_count": descriptor.queryable_graph_projection_count as f64,
        "graph_projections_requiring_rematerialization_count": descriptor.graph_projections_requiring_rematerialization_count as f64,
        "executable_analytics_job_count": descriptor.executable_analytics_job_count as f64,
        "analytics_jobs_requiring_rerun_count": descriptor.analytics_jobs_requiring_rerun_count as f64,
        "indexes_in_sync": descriptor.indexes_in_sync,
    })
}

pub(crate) fn catalog_collection_readiness_json(collections: &[CollectionDescriptor]) -> JsonValue {
    JsonValue::Array(collections.iter().map(collection_readiness_json).collect())
}

pub(crate) fn catalog_collection_attention_json(collections: &[CollectionDescriptor]) -> JsonValue {
    JsonValue::Array(
        collections
            .iter()
            .filter(|collection| collection.attention_required)
            .map(collection_readiness_json)
            .collect(),
    )
}

pub(crate) fn collection_descriptor_json(descriptor: &CollectionDescriptor) -> JsonValue {
    crate::json!({
        "name": descriptor.name.clone(),
        "model": collection_model_str(descriptor.model).to_string(),
        "profile": descriptor.profile.clone(),
        "traits": JsonValue::Array(
            descriptor
                .traits
                .iter()
                .map(|t| JsonValue::String(t.clone()))
                .collect(),
        ),
        "schema_mode": schema_mode_str(descriptor.schema_mode).to_string(),
        "contract_present": descriptor.contract_present,
        "contract_origin": descriptor
            .contract_origin
            .map(|origin| JsonValue::String(contract_origin_str(origin).to_string()))
            .unwrap_or(JsonValue::Null),
        "declared_model": descriptor
            .declared_model
            .map(|model| JsonValue::String(collection_model_str(model).to_string()))
            .unwrap_or(JsonValue::Null),
        "observed_model": collection_model_str(descriptor.observed_model).to_string(),
        "vector_dimension": descriptor
            .vector_dimension
            .map(|dimension| JsonValue::Number(dimension as f64))
            .unwrap_or(JsonValue::Null),
        "vector_metric": descriptor
            .vector_metric
            .map(|metric| JsonValue::String(distance_metric_str(metric).to_string()))
            .unwrap_or(JsonValue::Null),
        "declared_schema_mode": descriptor
            .declared_schema_mode
            .map(|mode| JsonValue::String(schema_mode_str(mode).to_string()))
            .unwrap_or(JsonValue::Null),
        "observed_schema_mode": schema_mode_str(descriptor.observed_schema_mode).to_string(),
        "entities": count_json(descriptor.entities),
        "cross_refs": count_json(descriptor.cross_refs),
        "segments": descriptor.segments as f64,
        "indices": JsonValue::Array(
            descriptor
                .indices
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "declared_indices": JsonValue::Array(
            descriptor
                .declared_indices
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "operational_indices": JsonValue::Array(
            descriptor
                .operational_indices
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "indexes_in_sync": descriptor.indexes_in_sync,
        "missing_operational_indices": JsonValue::Array(
            descriptor
                .missing_operational_indices
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "undeclared_operational_indices": JsonValue::Array(
            descriptor
                .undeclared_operational_indices
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "queryable_index_count": descriptor.queryable_index_count as f64,
        "indexes_requiring_rebuild_count": descriptor.indexes_requiring_rebuild_count as f64,
        "queryable_graph_projection_count": descriptor.queryable_graph_projection_count as f64,
        "graph_projections_requiring_rematerialization_count": descriptor.graph_projections_requiring_rematerialization_count as f64,
        "executable_analytics_job_count": descriptor.executable_analytics_job_count as f64,
        "analytics_jobs_requiring_rerun_count": descriptor.analytics_jobs_requiring_rerun_count as f64,
        "resources_in_sync": descriptor.resources_in_sync,
        "attention_required": descriptor.attention_required,
    })
}

fn ui_capabilities_for_model(model: CollectionModel) -> Vec<&'static str> {
    match model {
        CollectionModel::Table(_) => vec![
            "select",
            "insert",
            "update",
            "delete",
            "describe",
            "create_index",
            "drop_collection",
        ],
        CollectionModel::Document => vec![
            "select",
            "insert",
            "update",
            "delete",
            "describe",
            "json_path",
            "drop_collection",
        ],
        CollectionModel::Queue => vec![
            "push",
            "peek",
            "read",
            "ack",
            "nack",
            "dlq_move",
            "purge",
            "describe",
            "drop_collection",
        ],
        CollectionModel::Vector => vec!["upsert", "search", "describe", "drop_collection"],
        CollectionModel::Graph(_) => vec![
            "nodes",
            "edges",
            "traverse",
            "subgraph",
            "describe",
            "drop_collection",
        ],
        CollectionModel::KV => vec![
            "get",
            "put",
            "delete",
            "list_by_prefix",
            "increment",
            "compare_and_set",
            "describe",
            "drop_collection",
        ],
        CollectionModel::TIME_SERIES => vec![
            "insert",
            "range_query",
            "downsample",
            "describe",
            "drop_collection",
        ],
        CollectionModel::METRICS => vec!["query", "describe", "drop_collection"],
        CollectionModel::Stream => vec![
            "append",
            "read",
            "commit_offset",
            "seek",
            "trim",
            "describe",
            "drop_collection",
        ],
        CollectionModel::CONFIG | CollectionModel::VAULT => vec!["describe", "drop_collection"],
    }
}

fn ui_action_decision(allowed: Option<bool>, reason: Option<&str>) -> JsonValue {
    let mut object = Map::new();
    match allowed {
        Some(value) => object.insert("allowed".to_string(), JsonValue::Bool(value)),
        None => object.insert("allowed".to_string(), JsonValue::String("unknown".into())),
    };
    object.insert(
        "reason".to_string(),
        reason
            .map(|r| JsonValue::String(r.to_string()))
            .unwrap_or(JsonValue::Null),
    );
    JsonValue::Object(object)
}

pub(crate) fn collection_ui_metadata_json(
    descriptor: &CollectionDescriptor,
    contract: Option<&crate::physical::CollectionContract>,
    default_ttl_ms: Option<u64>,
    role: Option<crate::auth::Role>,
    auth_enabled: bool,
) -> JsonValue {
    let mut object = Map::new();
    object.insert(
        "name".to_string(),
        JsonValue::String(descriptor.name.clone()),
    );
    let model = descriptor.model;
    let model_str = collection_model_str(model);
    object.insert(
        "model".to_string(),
        JsonValue::String(model_str.to_string()),
    );
    object.insert(
        "primary_capability".to_string(),
        JsonValue::String(model_str.to_string()),
    );
    object.insert(
        "capabilities".to_string(),
        JsonValue::Array(
            ui_capabilities_for_model(model)
                .into_iter()
                .map(|s| JsonValue::String(s.to_string()))
                .collect(),
        ),
    );
    object.insert(
        "schema".to_string(),
        crate::json!({
            "mode": schema_mode_str(descriptor.schema_mode).to_string(),
            "declared_mode": descriptor
                .declared_schema_mode
                .map(|m| JsonValue::String(schema_mode_str(m).to_string()))
                .unwrap_or(JsonValue::Null),
            "observed_mode": schema_mode_str(descriptor.observed_schema_mode).to_string(),
            "columns": contract
                .map(|c| JsonValue::Array(contract_columns_json(c)))
                .unwrap_or(JsonValue::Null),
            "system_columns": JsonValue::Array(
                ["__id", "__created_at", "__updated_at"]
                    .into_iter()
                    .map(|s| JsonValue::String(s.to_string()))
                    .collect(),
            ),
            "timestamps_enabled": contract.map(|c| c.timestamps_enabled).unwrap_or(false),
            "append_only": contract.map(|c| c.append_only).unwrap_or(false),
        }),
    );

    object.insert(
        "indexes".to_string(),
        crate::json!({
            "declared": JsonValue::Array(
                descriptor
                    .declared_indices
                    .iter()
                    .cloned()
                    .map(JsonValue::String)
                    .collect(),
            ),
            "operational": JsonValue::Array(
                descriptor
                    .operational_indices
                    .iter()
                    .cloned()
                    .map(JsonValue::String)
                    .collect(),
            ),
            "effective": JsonValue::Array(
                descriptor
                    .indices
                    .iter()
                    .cloned()
                    .map(JsonValue::String)
                    .collect(),
            ),
            "in_sync": descriptor.indexes_in_sync,
        }),
    );

    object.insert(
        "retention".to_string(),
        crate::json!({
            "default_ttl_ms": default_ttl_ms
                .map(|ms| JsonValue::Number(ms as f64))
                .unwrap_or(JsonValue::Null),
            "retention_duration_ms": descriptor
                .retention_duration_ms
                .map(|ms| JsonValue::Number(ms as f64))
                .unwrap_or(JsonValue::Null),
        }),
    );
    object.insert(
        "tenant_scope".to_string(),
        crate::json!({
            "kind": "unknown",
            "reason": "tenant-aware collection ownership deferred to #740/#741",
        }),
    );

    object.insert("entity_count".to_string(), count_json(descriptor.entities));
    let mut model_specific = Map::new();
    if matches!(model, CollectionModel::Queue) {
        model_specific.insert(
            "queue_mode".to_string(),
            descriptor
                .queue_mode
                .map(|m| JsonValue::String(m.as_str().to_string()))
                .unwrap_or(JsonValue::Null),
        );
        model_specific.insert(
            "max_attempts".to_string(),
            descriptor
                .queue_max_attempts
                .map(|v| JsonValue::Number(v as f64))
                .unwrap_or(JsonValue::Null),
        );
        model_specific.insert(
            "lock_deadline_ms".to_string(),
            descriptor
                .queue_lock_deadline_ms
                .map(|v| JsonValue::Number(v as f64))
                .unwrap_or(JsonValue::Null),
        );
        model_specific.insert(
            "in_flight_cap_per_group".to_string(),
            descriptor
                .queue_in_flight_cap_per_group
                .map(|v| JsonValue::Number(v as f64))
                .unwrap_or(JsonValue::Null),
        );
        model_specific.insert(
            "dlq_target".to_string(),
            descriptor
                .queue_dlq_target
                .as_ref()
                .map(|s| JsonValue::String(s.clone()))
                .unwrap_or(JsonValue::Null),
        );
    }
    if matches!(model, CollectionModel::Vector) {
        model_specific.insert(
            "dimension".to_string(),
            descriptor
                .vector_dimension
                .map(|v| JsonValue::Number(v as f64))
                .unwrap_or(JsonValue::Null),
        );
        model_specific.insert(
            "metric".to_string(),
            descriptor
                .vector_metric
                .map(|m| JsonValue::String(distance_metric_str(m).to_string()))
                .unwrap_or(JsonValue::Null),
        );
    }
    if matches!(model, CollectionModel::TIME_SERIES) {
        model_specific.insert(
            "session_key".to_string(),
            descriptor
                .session_key
                .as_ref()
                .map(|s| JsonValue::String(s.clone()))
                .unwrap_or(JsonValue::Null),
        );
        model_specific.insert(
            "session_gap_ms".to_string(),
            descriptor
                .session_gap_ms
                .map(|v| JsonValue::Number(v as f64))
                .unwrap_or(JsonValue::Null),
        );
    }
    object.insert(
        "model_specific".to_string(),
        JsonValue::Object(model_specific),
    );
    let can_read = role.map(|r| r.can_read()).unwrap_or(!auth_enabled);
    let can_write = role.map(|r| r.can_write()).unwrap_or(!auth_enabled);
    let can_admin = role.map(|r| r.can_admin()).unwrap_or(!auth_enabled);
    let deny_read_reason = if !can_read {
        Some("principal lacks read role")
    } else {
        None
    };
    let deny_write_reason = if !can_write {
        Some("principal lacks write role")
    } else {
        None
    };
    let deny_admin_reason = if !can_admin {
        Some("principal lacks admin role")
    } else {
        None
    };

    let mut actions = crate::json_map!({
        "read": ui_action_decision(Some(can_read), deny_read_reason),
        "write": ui_action_decision(Some(can_write), deny_write_reason),
        "delete": ui_action_decision(Some(can_write), deny_write_reason),
        "create_index": ui_action_decision(Some(can_write), deny_write_reason),
        "drop_collection": ui_action_decision(Some(can_admin), deny_admin_reason),
        "alter_collection": ui_action_decision(
            None,
            Some("tenant- and resource-scoped policy deferred to #740/#741"),
        ),
    });
    match model {
        CollectionModel::Queue => {
            for action in ["push", "peek", "ack", "nack", "purge", "dlq_move"] {
                let coarse = if action == "purge" || action == "dlq_move" {
                    Some(can_admin)
                } else {
                    Some(can_write)
                };
                let reason = match action {
                    "purge" | "dlq_move" => deny_admin_reason,
                    _ => deny_write_reason,
                };
                actions.insert(action.to_string(), ui_action_decision(coarse, reason));
            }
        }
        CollectionModel::Vector => {
            actions.insert(
                "search".to_string(),
                ui_action_decision(Some(can_read), deny_read_reason),
            );
            actions.insert(
                "upsert".to_string(),
                ui_action_decision(Some(can_write), deny_write_reason),
            );
        }
        CollectionModel::GRAPH => {
            actions.insert(
                "traverse".to_string(),
                ui_action_decision(Some(can_read), deny_read_reason),
            );
            actions.insert(
                "subgraph".to_string(),
                ui_action_decision(Some(can_read), deny_read_reason),
            );
        }
        CollectionModel::KV => {
            actions.insert(
                "increment".to_string(),
                ui_action_decision(Some(can_write), deny_write_reason),
            );
            actions.insert(
                "compare_and_set".to_string(),
                ui_action_decision(Some(can_write), deny_write_reason),
            );
            actions.insert(
                "list_by_prefix".to_string(),
                ui_action_decision(Some(can_read), deny_read_reason),
            );
        }
        _ => {}
    }
    object.insert("actions".to_string(), JsonValue::Object(actions));

    object.insert(
        "attention_required".to_string(),
        JsonValue::Bool(descriptor.attention_required),
    );

    JsonValue::Object(object)
}

pub(crate) fn collection_contract_json(
    contract: &crate::physical::CollectionContract,
) -> JsonValue {
    crate::json!({
        "name": contract.name.clone(),
        "origin": contract_origin_str(contract.origin).to_string(),
        "declared_model": collection_model_str(contract.declared_model).to_string(),
        "schema_mode": schema_mode_str(contract.schema_mode).to_string(),
        "version": contract.version as f64,
        "created_at_unix_ms": contract.created_at_unix_ms as f64,
        "updated_at_unix_ms": contract.updated_at_unix_ms as f64,
        "default_ttl_ms": contract
            .default_ttl_ms
            .map(|ttl_ms| JsonValue::Number(ttl_ms as f64))
            .unwrap_or(JsonValue::Null),
        "context_index_fields": JsonValue::Array(
            contract
                .context_index_fields
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "metrics_raw_retention_ms": contract
            .metrics_raw_retention_ms
            .map(|ttl_ms| JsonValue::Number(ttl_ms as f64))
            .unwrap_or(JsonValue::Null),
        "metrics_tenant_identity": contract
            .metrics_tenant_identity
            .as_ref()
            .map(|identity| JsonValue::String(identity.clone()))
            .unwrap_or(JsonValue::Null),
        "metrics_namespace": contract
            .metrics_namespace
            .as_ref()
            .map(|namespace| JsonValue::String(namespace.clone()))
            .unwrap_or(JsonValue::Null),
        "columns": JsonValue::Array(contract_columns_json(contract)),
        "table_def": contract
            .table_def
            .as_ref()
            .map(table_def_json)
            .unwrap_or(JsonValue::Null),
    })
}

fn contract_columns_json(contract: &crate::physical::CollectionContract) -> Vec<JsonValue> {
    if let Some(table_def) = &contract.table_def {
        return table_def
            .columns
            .iter()
            .map(|column| {
                crate::json!({
                    "name": column.name.clone(),
                    "data_type": column
                            .metadata
                            .get("ddl_data_type")
                            .cloned()
                            .unwrap_or_else(|| schema_data_type_str(column.data_type).to_string()),
                    "not_null": !column.nullable,
                    "default": column
                        .default
                        .as_ref()
                        .map(|default| {
                            JsonValue::String(String::from_utf8_lossy(default).to_string())
                        })
                        .unwrap_or(JsonValue::Null),
                    "compress": column.compress,
                    "unique": column
                            .metadata
                            .get("unique")
                            .map(|value| value == "true")
                            .unwrap_or(false),
                    "primary_key": column
                            .metadata
                            .get("primary_key")
                            .map(|value| value == "true")
                            .unwrap_or_else(|| {
                                table_def.primary_key.iter().any(|key| key == &column.name)
                            }),
                    "enum_variants": JsonValue::Array(
                        column
                            .enum_variants
                            .iter()
                            .cloned()
                            .map(JsonValue::String)
                            .collect(),
                    ),
                    "decimal_precision": column.decimal_precision as f64,
                    "array_element": column
                        .element_type
                        .map(|data_type| {
                            JsonValue::String(schema_data_type_str(data_type).to_string())
                        })
                        .unwrap_or(JsonValue::Null),
                })
            })
            .collect();
    }

    contract
        .declared_columns
        .iter()
        .map(|column| {
            crate::json!({
                "name": column.name.clone(),
                "data_type": column.data_type.clone(),
                "not_null": column.not_null,
                "default": column
                    .default
                    .clone()
                    .map(JsonValue::String)
                    .unwrap_or(JsonValue::Null),
                "compress": column
                    .compress
                    .map(|value| JsonValue::Number(value as f64))
                    .unwrap_or(JsonValue::Null),
                "unique": column.unique,
                "primary_key": column.primary_key,
                "enum_variants": JsonValue::Array(
                    column
                        .enum_variants
                        .iter()
                        .cloned()
                        .map(JsonValue::String)
                        .collect(),
                ),
                "decimal_precision": column
                    .decimal_precision
                    .map(|value| JsonValue::Number(value as f64))
                    .unwrap_or(JsonValue::Null),
                "array_element": column
                    .array_element
                    .clone()
                    .map(JsonValue::String)
                    .unwrap_or(JsonValue::Null),
            })
        })
        .collect()
}

fn table_def_json(table_def: &reddb_types::TableDef) -> JsonValue {
    crate::json!({
        "name": table_def.name.clone(),
        "primary_key": JsonValue::Array(
            table_def
                .primary_key
                .iter()
                .cloned()
                .map(JsonValue::String)
                .collect(),
        ),
        "column_count": table_def.columns.len() as f64,
        "index_count": table_def.indexes.len() as f64,
        "constraint_count": table_def.constraints.len() as f64,
    })
}

fn collection_model_str(model: CollectionModel) -> &'static str {
    match model {
        CollectionModel::Table(_) => "table",
        CollectionModel::Document => "document",
        CollectionModel::Graph(_) => "graph",
        CollectionModel::Vector => "vector",
        CollectionModel::Kv(_) => "kv",
        CollectionModel::TimeSeries(_) => "timeseries",
        CollectionModel::Queue => "queue",
        CollectionModel::Stream => "stream",
    }
}

fn distance_metric_str(metric: crate::storage::engine::distance::DistanceMetric) -> &'static str {
    match metric {
        crate::storage::engine::distance::DistanceMetric::L2 => "l2",
        crate::storage::engine::distance::DistanceMetric::Cosine => "cosine",
        crate::storage::engine::distance::DistanceMetric::InnerProduct => "inner_product",
    }
}

fn schema_mode_str(mode: SchemaMode) -> &'static str {
    match mode {
        SchemaMode::Strict => "strict",
        SchemaMode::SemiStructured => "semi_structured",
        SchemaMode::Dynamic => "dynamic",
    }
}

fn contract_origin_str(origin: crate::physical::ContractOrigin) -> &'static str {
    match origin {
        crate::physical::ContractOrigin::Explicit => "explicit",
        crate::physical::ContractOrigin::Implicit => "implicit",
        crate::physical::ContractOrigin::Migrated => "migrated",
    }
}

fn schema_data_type_str(data_type: reddb_types::DataType) -> &'static str {
    match data_type {
        reddb_types::DataType::Integer => "integer",
        reddb_types::DataType::UnsignedInteger => "unsigned_integer",
        reddb_types::DataType::Float => "float",
        reddb_types::DataType::Text => "text",
        reddb_types::DataType::Blob => "blob",
        reddb_types::DataType::Boolean => "boolean",
        reddb_types::DataType::Timestamp => "timestamp",
        reddb_types::DataType::Duration => "duration",
        reddb_types::DataType::IpAddr => "ipaddr",
        reddb_types::DataType::MacAddr => "macaddr",
        reddb_types::DataType::Vector => "vector",
        reddb_types::DataType::Nullable => "nullable",
        reddb_types::DataType::Unknown => "unknown",
        reddb_types::DataType::Json => "json",
        reddb_types::DataType::Uuid => "uuid",
        reddb_types::DataType::NodeRef => "noderef",
        reddb_types::DataType::EdgeRef => "edgeref",
        reddb_types::DataType::VectorRef => "vectorref",
        reddb_types::DataType::RowRef => "rowref",
        reddb_types::DataType::Color => "color",
        reddb_types::DataType::Email => "email",
        reddb_types::DataType::Url => "url",
        reddb_types::DataType::Phone => "phone",
        reddb_types::DataType::Semver => "semver",
        reddb_types::DataType::Cidr => "cidr",
        reddb_types::DataType::Date => "date",
        reddb_types::DataType::Time => "time",
        reddb_types::DataType::Decimal => "decimal",
        reddb_types::DataType::DecimalText => "decimal_text",
        reddb_types::DataType::Enum => "enum",
        reddb_types::DataType::Array => "array",
        reddb_types::DataType::TimestampMs => "timestamp_ms",
        reddb_types::DataType::Ipv4 => "ipv4",
        reddb_types::DataType::Ipv6 => "ipv6",
        reddb_types::DataType::Subnet => "subnet",
        reddb_types::DataType::Port => "port",
        reddb_types::DataType::Latitude => "latitude",
        reddb_types::DataType::Longitude => "longitude",
        reddb_types::DataType::GeoPoint => "geopoint",
        reddb_types::DataType::Country2 => "country2",
        reddb_types::DataType::Country3 => "country3",
        reddb_types::DataType::Lang2 => "lang2",
        reddb_types::DataType::Lang5 => "lang5",
        reddb_types::DataType::Currency => "currency",
        reddb_types::DataType::AssetCode => "asset_code",
        reddb_types::DataType::Money => "money",
        reddb_types::DataType::Temperature => "temperature",
        reddb_types::DataType::Cron => "cron",
        reddb_types::DataType::ColorAlpha => "color_alpha",
        reddb_types::DataType::BigInt => "bigint",
        reddb_types::DataType::KeyRef => "keyref",
        reddb_types::DataType::DocRef => "docref",
        reddb_types::DataType::TableRef => "tableref",
        reddb_types::DataType::PageRef => "pageref",
        reddb_types::DataType::Secret => "secret",
        reddb_types::DataType::Password => "password",
        reddb_types::DataType::TextZstd => "text",
        reddb_types::DataType::BlobZstd => "blob",
    }
}

fn unix_ms(value: SystemTime) -> u128 {
    value
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}
