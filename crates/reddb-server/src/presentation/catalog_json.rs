use super::{json_array, json_map, json_obj};
use crate::catalog::{
    CatalogAnalyticsJobStatus, CatalogAttentionSummary, CatalogConsistencyReport,
    CatalogGraphProjectionStatus, CatalogIndexStatus, CatalogModelSnapshot, CollectionDescriptor,
    CollectionModel, SchemaMode,
};
use crate::json::{Map, Value as JsonValue};
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) fn readiness_json(kind: &str, ready: bool) -> JsonValue {
    json_obj! {
        "kind": kind,
        "ready": ready,
    }
}

pub(crate) fn catalog_model_snapshot_json(snapshot: &CatalogModelSnapshot) -> JsonValue {
    let summary_stats: Map<String, JsonValue> = snapshot
        .summary
        .stats_by_collection
        .iter()
        .map(|(name, stats)| {
            (
                name.clone(),
                json_obj! {
                    "entities": stats.entities,
                    "cross_refs": stats.cross_refs,
                    "segments": stats.segments,
                },
            )
        })
        .collect();

    json_obj! {
        "summary": json_obj! {
            "name": &snapshot.summary.name,
            "total_entities": snapshot.summary.total_entities,
            "total_collections": snapshot.summary.total_collections,
            "updated_at_unix_ms": unix_ms(snapshot.summary.updated_at),
            "stats_by_collection": summary_stats,
            "queryable_index_count": snapshot.queryable_index_count,
            "indexes_requiring_rebuild_count": snapshot.indexes_requiring_rebuild_count,
            "queryable_graph_projection_count": snapshot.queryable_graph_projection_count,
            "graph_projections_requiring_rematerialization_count":
                snapshot.graph_projections_requiring_rematerialization_count,
            "executable_analytics_job_count": snapshot.executable_analytics_job_count,
            "analytics_jobs_requiring_rerun_count": snapshot.analytics_jobs_requiring_rerun_count,
        },
        "collections": json_array(&snapshot.collections, collection_descriptor_json),
        "declared_indexes": crate::presentation::admin_json::indexes_json(&snapshot.declared_indexes),
        "declared_graph_projections":
            crate::presentation::admin_json::graph_projections_json(&snapshot.declared_graph_projections),
        "declared_analytics_jobs":
            crate::presentation::admin_json::analytics_jobs_json(&snapshot.declared_analytics_jobs),
        "operational_indexes":
            crate::presentation::admin_json::indexes_json(&snapshot.operational_indexes),
        "operational_graph_projections":
            crate::presentation::admin_json::graph_projections_json(&snapshot.operational_graph_projections),
        "operational_analytics_jobs":
            crate::presentation::admin_json::analytics_jobs_json(&snapshot.operational_analytics_jobs),
        "index_statuses": json_array(&snapshot.index_statuses, index_status_json),
        "graph_projection_statuses":
            json_array(&snapshot.graph_projection_statuses, graph_projection_status_json),
        "analytics_job_statuses":
            json_array(&snapshot.analytics_job_statuses, analytics_job_status_json),
    }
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
    json_obj! {
        "collections_requiring_attention": summary.collections_requiring_attention,
        "indexes_requiring_attention": summary.indexes_requiring_attention,
        "graph_projections_requiring_attention": summary.graph_projections_requiring_attention,
        "analytics_jobs_requiring_attention": summary.analytics_jobs_requiring_attention,
        "top_collection": summary.top_collection.as_ref().map(collection_readiness_json),
        "top_index": summary.top_index.as_ref().map(index_status_json),
        "top_graph_projection": summary.top_graph_projection.as_ref().map(graph_projection_status_json),
        "top_analytics_job": summary.top_analytics_job.as_ref().map(analytics_job_status_json),
    }
}

pub(crate) fn index_status_json(status: &CatalogIndexStatus) -> JsonValue {
    json_obj! {
        "name": &status.name,
        "collection": &status.collection,
        "kind": &status.kind,
        "declared": status.declared,
        "operational": status.operational,
        "enabled": status.enabled,
        "build_state": &status.build_state,
        "artifact_state": status.artifact_state.as_str(),
        "queryable": status.queryable,
        "requires_rebuild": status.requires_rebuild,
        "attention_score": status.attention_score,
        "attention_reasons": &status.attention_reasons,
        "in_sync": status.in_sync,
    }
}

pub(crate) fn catalog_index_statuses_json(statuses: &[CatalogIndexStatus]) -> JsonValue {
    json_array(statuses, index_status_json)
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
    json_obj! {
        "name": &status.name,
        "source": &status.source,
        "lifecycle_state": &status.lifecycle_state,
        "declared": status.declared,
        "operational": status.operational,
        "in_sync": status.in_sync,
        "queryable": status.queryable,
        "requires_rematerialization": status.requires_rematerialization,
        "last_materialized_sequence": status.last_materialized_sequence,
        "dependent_job_count": status.dependent_job_count,
        "active_dependent_job_count": status.active_dependent_job_count,
        "stale_dependent_job_count": status.stale_dependent_job_count,
        "dependent_jobs_in_sync": status.dependent_jobs_in_sync,
        "rerun_required": status.rerun_required,
        "attention_score": status.attention_score,
        "attention_reasons": &status.attention_reasons,
    }
}

pub(crate) fn catalog_graph_projection_statuses_json(
    statuses: &[CatalogGraphProjectionStatus],
) -> JsonValue {
    json_array(statuses, graph_projection_status_json)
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
    json_obj! {
        "id": &status.id,
        "kind": &status.kind,
        "projection": &status.projection,
        "state": &status.state,
        "lifecycle_state": &status.lifecycle_state,
        "declared": status.declared,
        "operational": status.operational,
        "in_sync": status.in_sync,
        "last_run_sequence": status.last_run_sequence,
        "projection_declared": status.projection_declared,
        "projection_operational": status.projection_operational,
        "projection_lifecycle_state": &status.projection_lifecycle_state,
        "dependency_in_sync": status.dependency_in_sync,
        "executable": status.executable,
        "requires_rerun": status.requires_rerun,
        "attention_score": status.attention_score,
        "attention_reasons": &status.attention_reasons,
    }
}

pub(crate) fn catalog_analytics_job_statuses_json(
    statuses: &[CatalogAnalyticsJobStatus],
) -> JsonValue {
    json_array(statuses, analytics_job_status_json)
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
    json_obj! {
        "declared_index_count": report.declared_index_count,
        "operational_index_count": report.operational_index_count,
        "declared_graph_projection_count": report.declared_graph_projection_count,
        "operational_graph_projection_count": report.operational_graph_projection_count,
        "declared_analytics_job_count": report.declared_analytics_job_count,
        "operational_analytics_job_count": report.operational_analytics_job_count,
        "missing_operational_indexes": &report.missing_operational_indexes,
        "undeclared_operational_indexes": &report.undeclared_operational_indexes,
        "missing_operational_graph_projections": &report.missing_operational_graph_projections,
        "undeclared_operational_graph_projections": &report.undeclared_operational_graph_projections,
        "missing_operational_analytics_jobs": &report.missing_operational_analytics_jobs,
        "undeclared_operational_analytics_jobs": &report.undeclared_operational_analytics_jobs,
    }
}

pub(crate) fn collection_readiness_json(descriptor: &CollectionDescriptor) -> JsonValue {
    json_obj! {
        "name": &descriptor.name,
        "model": collection_model_str(descriptor.model),
        "contract_present": descriptor.contract_present,
        "contract_origin": descriptor.contract_origin.map(contract_origin_str),
        "declared_model": descriptor.declared_model.map(collection_model_str),
        "observed_model": collection_model_str(descriptor.observed_model),
        "queue_mode": descriptor.queue_mode.map(|mode| mode.as_str()),
        "declared_schema_mode": descriptor.declared_schema_mode.map(schema_mode_str),
        "observed_schema_mode": schema_mode_str(descriptor.observed_schema_mode),
        "resources_in_sync": descriptor.resources_in_sync,
        "attention_required": descriptor.attention_required,
        "attention_score": descriptor.attention_score,
        "attention_reasons": &descriptor.attention_reasons,
        "queryable_index_count": descriptor.queryable_index_count,
        "indexes_requiring_rebuild_count": descriptor.indexes_requiring_rebuild_count,
        "queryable_graph_projection_count": descriptor.queryable_graph_projection_count,
        "graph_projections_requiring_rematerialization_count":
            descriptor.graph_projections_requiring_rematerialization_count,
        "executable_analytics_job_count": descriptor.executable_analytics_job_count,
        "analytics_jobs_requiring_rerun_count": descriptor.analytics_jobs_requiring_rerun_count,
        "indexes_in_sync": descriptor.indexes_in_sync,
    }
}

pub(crate) fn catalog_collection_readiness_json(collections: &[CollectionDescriptor]) -> JsonValue {
    json_array(collections, collection_readiness_json)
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
    json_obj! {
        "name": &descriptor.name,
        "model": collection_model_str(descriptor.model),
        "schema_mode": schema_mode_str(descriptor.schema_mode),
        "contract_present": descriptor.contract_present,
        "contract_origin": descriptor.contract_origin.map(contract_origin_str),
        "declared_model": descriptor.declared_model.map(collection_model_str),
        "observed_model": collection_model_str(descriptor.observed_model),
        "vector_dimension": descriptor.vector_dimension,
        "vector_metric": descriptor.vector_metric.map(distance_metric_str),
        "declared_schema_mode": descriptor.declared_schema_mode.map(schema_mode_str),
        "observed_schema_mode": schema_mode_str(descriptor.observed_schema_mode),
        "entities": descriptor.entities,
        "cross_refs": descriptor.cross_refs,
        "segments": descriptor.segments,
        "indices": &descriptor.indices,
        "declared_indices": &descriptor.declared_indices,
        "operational_indices": &descriptor.operational_indices,
        "indexes_in_sync": descriptor.indexes_in_sync,
        "missing_operational_indices": &descriptor.missing_operational_indices,
        "undeclared_operational_indices": &descriptor.undeclared_operational_indices,
        "queryable_index_count": descriptor.queryable_index_count,
        "indexes_requiring_rebuild_count": descriptor.indexes_requiring_rebuild_count,
        "queryable_graph_projection_count": descriptor.queryable_graph_projection_count,
        "graph_projections_requiring_rematerialization_count":
            descriptor.graph_projections_requiring_rematerialization_count,
        "executable_analytics_job_count": descriptor.executable_analytics_job_count,
        "analytics_jobs_requiring_rerun_count": descriptor.analytics_jobs_requiring_rerun_count,
        "resources_in_sync": descriptor.resources_in_sync,
        "attention_required": descriptor.attention_required,
    }
}

/// Capability tags advertised to the Red UI for a collection. The
/// "primary" tag mirrors the model kind so the UI never has to map an
/// enum twice; the rest enumerate the action surfaces the toolbar may
/// expose for that model. Action *authorization* is reported separately
/// in the `actions` object — these tags only say which actions are
/// shaped by the model.
fn ui_capabilities_for_model(model: CollectionModel) -> Vec<&'static str> {
    match model {
        CollectionModel::Table => vec![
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
        CollectionModel::Graph => vec![
            "nodes",
            "edges",
            "traverse",
            "subgraph",
            "describe",
            "drop_collection",
        ],
        CollectionModel::Kv => vec![
            "get",
            "put",
            "delete",
            "list_by_prefix",
            "increment",
            "compare_and_set",
            "describe",
            "drop_collection",
        ],
        CollectionModel::TimeSeries => vec![
            "insert",
            "range_query",
            "downsample",
            "describe",
            "drop_collection",
        ],
        CollectionModel::Metrics => vec!["query", "describe", "drop_collection"],
        CollectionModel::Hll
        | CollectionModel::Sketch
        | CollectionModel::Filter
        | CollectionModel::Config
        | CollectionModel::Vault
        | CollectionModel::Mixed => vec!["describe", "drop_collection"],
    }
}

/// Tri-state action decision rendered as a JSON object.
///
/// `Allowed(true|false)` is authoritative; the backend can prove the
/// answer with the auth state at hand. `Unknown` is reserved for
/// actions whose authorization depends on policy slices that are not
/// yet implemented (#740/#741) — the UI must treat these as
/// "indeterminate", not "permitted". The accompanying `reason`
/// explains either the denial or the deferral.
fn ui_action_decision(allowed: Option<bool>, reason: Option<&str>) -> JsonValue {
    let allowed = match allowed {
        Some(value) => JsonValue::Bool(value),
        None => JsonValue::String("unknown".to_string()),
    };
    json_obj! {
        "allowed": allowed,
        "reason": reason,
    }
}

/// Red UI collection metadata contract (issue #736, PRD #735).
///
/// One stable payload that lets the UI specialize empty and non-empty
/// collections without probing data rows: model kind, primary +
/// secondary capabilities, schema + system-column summary, indexes,
/// retention/TTL, tenant scope, entity count, and current-principal
/// action affordances. Per the thread-discussion decision on #736, the
/// actions envelope is partial: actions backed by today's coarse
/// `Role` get a boolean answer; finer-grained actions return
/// `"allowed":"unknown"` with a reason pointing at the deferred
/// security slices (#740/#741) — never a fake `true`/`false`.
pub(crate) fn collection_ui_metadata_json(
    descriptor: &CollectionDescriptor,
    contract: Option<&crate::physical::CollectionContract>,
    default_ttl_ms: Option<u64>,
    role: Option<crate::auth::Role>,
    auth_enabled: bool,
) -> JsonValue {
    let model = descriptor.model;
    let model_str = collection_model_str(model);

    // Model-specific knobs so the UI can build the right toolbar
    // without re-decoding the catalog snapshot.
    let model_specific = match model {
        CollectionModel::Queue => json_obj! {
            "queue_mode": descriptor.queue_mode.map(|m| m.as_str()),
            "max_attempts": descriptor.queue_max_attempts,
            "lock_deadline_ms": descriptor.queue_lock_deadline_ms,
            "in_flight_cap_per_group": descriptor.queue_in_flight_cap_per_group,
            "dlq_target": &descriptor.queue_dlq_target,
        },
        CollectionModel::Vector => json_obj! {
            "dimension": descriptor.vector_dimension,
            "metric": descriptor.vector_metric.map(distance_metric_str),
        },
        CollectionModel::TimeSeries => json_obj! {
            "session_key": &descriptor.session_key,
            "session_gap_ms": descriptor.session_gap_ms,
        },
        _ => json_obj! {},
    };

    // Action affordances. Two-tier: coarse role-derived decisions get
    // a boolean; fine-grained operations the backend cannot prove
    // today get "unknown" with a pointer at #740/#741 (the thread
    // discussion on #736 makes this contract explicit).
    let can_read = role.map(|r| r.can_read()).unwrap_or(!auth_enabled);
    let can_write = role.map(|r| r.can_write()).unwrap_or(!auth_enabled);
    let can_admin = role.map(|r| r.can_admin()).unwrap_or(!auth_enabled);
    let deny_read = (!can_read).then_some("principal lacks read role");
    let deny_write = (!can_write).then_some("principal lacks write role");
    let deny_admin = (!can_admin).then_some("principal lacks admin role");

    let mut actions = json_map! {
        "read": ui_action_decision(Some(can_read), deny_read),
        "write": ui_action_decision(Some(can_write), deny_write),
        "delete": ui_action_decision(Some(can_write), deny_write),
        "create_index": ui_action_decision(Some(can_write), deny_write),
        "drop_collection": ui_action_decision(Some(can_admin), deny_admin),
        "alter_collection": ui_action_decision(
            None,
            Some("tenant- and resource-scoped policy deferred to #740/#741"),
        ),
    };

    // Model-specific actions keyed by the model so the UI can render
    // the right toolbar without parsing capability tags.
    let extra_actions: &[(&str, bool, Option<&str>)] = match model {
        CollectionModel::Queue => &[
            ("push", can_write, deny_write),
            ("peek", can_write, deny_write),
            ("ack", can_write, deny_write),
            ("nack", can_write, deny_write),
            ("purge", can_admin, deny_admin),
            ("dlq_move", can_admin, deny_admin),
        ],
        CollectionModel::Vector => &[
            ("search", can_read, deny_read),
            ("upsert", can_write, deny_write),
        ],
        CollectionModel::Graph => &[
            ("traverse", can_read, deny_read),
            ("subgraph", can_read, deny_read),
        ],
        CollectionModel::Kv => &[
            ("increment", can_write, deny_write),
            ("compare_and_set", can_write, deny_write),
            ("list_by_prefix", can_read, deny_read),
        ],
        _ => &[],
    };
    for &(name, allowed, reason) in extra_actions {
        actions.insert(name.to_string(), ui_action_decision(Some(allowed), reason));
    }

    json_obj! {
        "name": &descriptor.name,
        "model": model_str,
        "primary_capability": model_str,
        "capabilities": ui_capabilities_for_model(model),
        // Schema + system-column summary. Strict tables get the typed
        // column list; non-table / dynamic collections expose only the
        // mode + system columns so the UI can render a useful header
        // without probing rows.
        "schema": json_obj! {
            "mode": schema_mode_str(descriptor.schema_mode),
            "declared_mode": descriptor.declared_schema_mode.map(schema_mode_str),
            "observed_mode": schema_mode_str(descriptor.observed_schema_mode),
            "columns": contract.map(contract_columns_json),
            "system_columns": ["__id", "__created_at", "__updated_at"].as_slice(),
            "timestamps_enabled": contract.map(|c| c.timestamps_enabled).unwrap_or(false),
            "append_only": contract.map(|c| c.append_only).unwrap_or(false),
        },
        "indexes": json_obj! {
            "declared": &descriptor.declared_indices,
            "operational": &descriptor.operational_indices,
            "effective": &descriptor.indices,
            "in_sync": descriptor.indexes_in_sync,
        },
        "retention": json_obj! {
            "default_ttl_ms": default_ttl_ms,
            "retention_duration_ms": descriptor.retention_duration_ms,
        },
        // Tenant scope is not yet a per-collection fact in the catalog.
        // The UI gets an explicit "unknown" so it doesn't infer a global
        // scope from silence. #740/#741 add tenant-aware authorization.
        "tenant_scope": json_obj! {
            "kind": "unknown",
            "reason": "tenant-aware collection ownership deferred to #740/#741",
        },
        "entity_count": descriptor.entities,
        "model_specific": model_specific,
        "actions": actions,
        "attention_required": descriptor.attention_required,
    }
}

pub(crate) fn collection_contract_json(
    contract: &crate::physical::CollectionContract,
) -> JsonValue {
    json_obj! {
        "name": &contract.name,
        "origin": contract_origin_str(contract.origin),
        "declared_model": collection_model_str(contract.declared_model),
        "schema_mode": schema_mode_str(contract.schema_mode),
        "version": contract.version,
        "created_at_unix_ms": contract.created_at_unix_ms,
        "updated_at_unix_ms": contract.updated_at_unix_ms,
        "default_ttl_ms": contract.default_ttl_ms,
        "context_index_fields": &contract.context_index_fields,
        "metrics_raw_retention_ms": contract.metrics_raw_retention_ms,
        "metrics_tenant_identity": &contract.metrics_tenant_identity,
        "metrics_namespace": &contract.metrics_namespace,
        "columns": contract_columns_json(contract),
        "table_def": contract.table_def.as_ref().map(table_def_json),
    }
}

fn contract_columns_json(contract: &crate::physical::CollectionContract) -> Vec<JsonValue> {
    if let Some(table_def) = &contract.table_def {
        return table_def
            .columns
            .iter()
            .map(|column| {
                let data_type = column
                    .metadata
                    .get("ddl_data_type")
                    .cloned()
                    .unwrap_or_else(|| schema_data_type_str(column.data_type).to_string());
                let primary_key = column
                    .metadata
                    .get("primary_key")
                    .map(|value| value == "true")
                    .unwrap_or_else(|| table_def.primary_key.iter().any(|key| key == &column.name));
                json_obj! {
                    "name": &column.name,
                    "data_type": data_type,
                    "not_null": !column.nullable,
                    "default": column.default.as_ref().map(|d| String::from_utf8_lossy(d).into_owned()),
                    "compress": column.compress,
                    "unique": column.metadata.get("unique").is_some_and(|value| value == "true"),
                    "primary_key": primary_key,
                    "enum_variants": &column.enum_variants,
                    "decimal_precision": column.decimal_precision,
                    "array_element": column.element_type.map(schema_data_type_str),
                }
            })
            .collect();
    }

    contract
        .declared_columns
        .iter()
        .map(|column| {
            json_obj! {
                "name": &column.name,
                "data_type": &column.data_type,
                "not_null": column.not_null,
                "default": &column.default,
                "compress": column.compress,
                "unique": column.unique,
                "primary_key": column.primary_key,
                "enum_variants": &column.enum_variants,
                "decimal_precision": column.decimal_precision,
                "array_element": &column.array_element,
            }
        })
        .collect()
}

fn table_def_json(table_def: &reddb_types::TableDef) -> JsonValue {
    json_obj! {
        "name": &table_def.name,
        "primary_key": &table_def.primary_key,
        "column_count": table_def.columns.len(),
        "index_count": table_def.indexes.len(),
        "constraint_count": table_def.constraints.len(),
    }
}

fn collection_model_str(model: CollectionModel) -> &'static str {
    match model {
        CollectionModel::Table => "table",
        CollectionModel::Document => "document",
        CollectionModel::Graph => "graph",
        CollectionModel::Vector => "vector",
        CollectionModel::Hll => "hll",
        CollectionModel::Sketch => "sketch",
        CollectionModel::Filter => "filter",
        CollectionModel::Kv => "kv",
        CollectionModel::Config => "config",
        CollectionModel::Vault => "vault",
        CollectionModel::Mixed => "mixed",
        CollectionModel::TimeSeries => "timeseries",
        CollectionModel::Queue => "queue",
        CollectionModel::Metrics => "metrics",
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
