use crate::json::{Map, Value as JsonValue};
use crate::storage::engine::PhysicalFileHeader;
use crate::storage::unified::store::NativeManifestSummary;
use std::collections::BTreeMap;

pub(crate) fn snapshot_descriptor_json(snapshot: &crate::SnapshotDescriptor) -> JsonValue {
    crate::json!({
        "snapshot_id": snapshot.snapshot_id.to_string(),
        "created_at_unix_ms": snapshot.created_at_unix_ms.to_string(),
        "superblock_sequence": snapshot.superblock_sequence.to_string(),
        "collection_count": snapshot.collection_count as f64,
        "total_entities": snapshot.total_entities as f64,
    })
}

pub(crate) fn snapshots_json(snapshots: &[crate::SnapshotDescriptor]) -> JsonValue {
    JsonValue::Array(snapshots.iter().map(snapshot_descriptor_json).collect())
}

pub(crate) fn export_descriptor_json(export: &crate::ExportDescriptor) -> JsonValue {
    crate::json!({
        "name": export.name.clone(),
        "created_at_unix_ms": export.created_at_unix_ms.to_string(),
        "snapshot_id": export
            .snapshot_id
            .map(|value| JsonValue::String(value.to_string()))
            .unwrap_or(JsonValue::Null),
        "superblock_sequence": export.superblock_sequence.to_string(),
        "data_path": export.data_path.clone(),
        "metadata_path": export.metadata_path.clone(),
        "collection_count": export.collection_count as f64,
        "total_entities": export.total_entities as f64,
    })
}

pub(crate) fn exports_json(exports: &[crate::ExportDescriptor]) -> JsonValue {
    JsonValue::Array(exports.iter().map(export_descriptor_json).collect())
}

pub(crate) fn manifest_events_json(events: &[crate::ManifestEvent]) -> JsonValue {
    JsonValue::Array(events.iter().map(manifest_event_json).collect())
}

pub(crate) fn manifest_event_json(event: &crate::ManifestEvent) -> JsonValue {
    crate::json!({
        "collection": event.collection.clone(),
        "object_key": event.object_key.clone(),
        "kind": match event.kind {
                crate::ManifestEventKind::Insert => "insert",
                crate::ManifestEventKind::Update => "update",
                crate::ManifestEventKind::Remove => "remove",
                crate::ManifestEventKind::Checkpoint => "checkpoint",
            }
            .to_string(),
        "block": block_reference_json(&event.block),
        "snapshot_min": event.snapshot_min.to_string(),
        "snapshot_max": match event.snapshot_max {
            Some(value) => JsonValue::String(value.to_string()),
            None => JsonValue::Null,
        },
    })
}

pub(crate) fn collection_roots_json(roots: &BTreeMap<String, u64>) -> JsonValue {
    let mut object = Map::new();
    for (collection, root) in roots {
        object.insert(collection.clone(), JsonValue::String(root.to_string()));
    }
    JsonValue::Object(object)
}

pub(crate) fn native_header_json(header: PhysicalFileHeader) -> JsonValue {
    crate::json!({
        "format_version": header.format_version as f64,
        "sequence": header.sequence.to_string(),
        "manifest_oldest_root": header.manifest_oldest_root.to_string(),
        "manifest_root": header.manifest_root.to_string(),
        "free_set_root": header.free_set_root.to_string(),
        "manifest_page": header.manifest_page as f64,
        "manifest_checksum": header.manifest_checksum.to_string(),
        "collection_roots_page": header.collection_roots_page as f64,
        "collection_roots_checksum": header.collection_roots_checksum.to_string(),
        "collection_root_count": header.collection_root_count as f64,
        "snapshot_count": header.snapshot_count as f64,
        "index_count": header.index_count as f64,
        "catalog_collection_count": header.catalog_collection_count as f64,
        "catalog_total_entities": header.catalog_total_entities.to_string(),
        "export_count": header.export_count as f64,
        "graph_projection_count": header.graph_projection_count as f64,
        "analytics_job_count": header.analytics_job_count as f64,
        "manifest_event_count": header.manifest_event_count as f64,
        "registry_page": header.registry_page as f64,
        "registry_checksum": header.registry_checksum.to_string(),
        "recovery_page": header.recovery_page as f64,
        "recovery_checksum": header.recovery_checksum.to_string(),
        "catalog_page": header.catalog_page as f64,
        "catalog_checksum": header.catalog_checksum.to_string(),
        "metadata_state_page": header.metadata_state_page as f64,
        "metadata_state_checksum": header.metadata_state_checksum.to_string(),
        "vector_artifact_page": header.vector_artifact_page as f64,
        "vector_artifact_checksum": header.vector_artifact_checksum.to_string(),
    })
}

pub(crate) fn repair_policy_json(policy: &str) -> JsonValue {
    crate::json!({ "policy": policy.to_string() })
}

pub(crate) fn native_manifest_summary_json(summary: &NativeManifestSummary) -> JsonValue {
    crate::json!({
        "sequence": summary.sequence.to_string(),
        "event_count": summary.event_count as f64,
        "events_complete": summary.events_complete,
        "omitted_event_count": summary.omitted_event_count as f64,
        "recent_events": JsonValue::Array(
            summary
                .recent_events
                .iter()
                .map(|event| {
                    let mut item = Map::new();
                    item.insert(
                        "collection".to_string(),
                        JsonValue::String(event.collection.clone()),
                    );
                    item.insert(
                        "object_key".to_string(),
                        JsonValue::String(event.object_key.clone()),
                    );
                    item.insert("kind".to_string(), JsonValue::String(event.kind.clone()));
                    item.insert(
                        "block_index".to_string(),
                        JsonValue::String(event.block_index.to_string()),
                    );
                    item.insert(
                        "block_checksum".to_string(),
                        JsonValue::String(event.block_checksum.to_string()),
                    );
                    item.insert(
                        "snapshot_min".to_string(),
                        JsonValue::String(event.snapshot_min.to_string()),
                    );
                    item.insert(
                        "snapshot_max".to_string(),
                        match event.snapshot_max {
                            Some(value) => JsonValue::String(value.to_string()),
                            None => JsonValue::Null,
                        },
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
    })
}

fn block_reference_json(reference: &crate::BlockReference) -> JsonValue {
    crate::json!({
        "index": reference.index.to_string(),
        "checksum": reference.checksum.to_string(),
    })
}
