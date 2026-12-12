use super::{json_array, json_obj, opt_string};
use crate::json::Value as JsonValue;
use crate::storage::engine::PhysicalFileHeader;
use crate::storage::unified::store::NativeManifestSummary;
use std::collections::BTreeMap;

pub(crate) fn snapshot_descriptor_json(snapshot: &crate::SnapshotDescriptor) -> JsonValue {
    json_obj! {
        "snapshot_id": snapshot.snapshot_id.to_string(),
        "created_at_unix_ms": snapshot.created_at_unix_ms.to_string(),
        "superblock_sequence": snapshot.superblock_sequence.to_string(),
        "collection_count": snapshot.collection_count,
        "total_entities": snapshot.total_entities,
    }
}

pub(crate) fn snapshots_json(snapshots: &[crate::SnapshotDescriptor]) -> JsonValue {
    json_array(snapshots, snapshot_descriptor_json)
}

pub(crate) fn export_descriptor_json(export: &crate::ExportDescriptor) -> JsonValue {
    json_obj! {
        "name": &export.name,
        "created_at_unix_ms": export.created_at_unix_ms.to_string(),
        "snapshot_id": opt_string(export.snapshot_id),
        "superblock_sequence": export.superblock_sequence.to_string(),
        "data_path": &export.data_path,
        "metadata_path": &export.metadata_path,
        "collection_count": export.collection_count,
        "total_entities": export.total_entities,
    }
}

pub(crate) fn exports_json(exports: &[crate::ExportDescriptor]) -> JsonValue {
    json_array(exports, export_descriptor_json)
}

pub(crate) fn manifest_events_json(events: &[crate::ManifestEvent]) -> JsonValue {
    json_array(events, manifest_event_json)
}

pub(crate) fn manifest_event_json(event: &crate::ManifestEvent) -> JsonValue {
    let kind = match event.kind {
        crate::ManifestEventKind::Insert => "insert",
        crate::ManifestEventKind::Update => "update",
        crate::ManifestEventKind::Remove => "remove",
        crate::ManifestEventKind::Checkpoint => "checkpoint",
    };
    json_obj! {
        "collection": &event.collection,
        "object_key": &event.object_key,
        "kind": kind,
        "block": block_reference_json(&event.block),
        "snapshot_min": event.snapshot_min.to_string(),
        "snapshot_max": opt_string(event.snapshot_max),
    }
}

pub(crate) fn collection_roots_json(roots: &BTreeMap<String, u64>) -> JsonValue {
    JsonValue::Object(
        roots
            .iter()
            .map(|(collection, root)| (collection.clone(), JsonValue::String(root.to_string())))
            .collect(),
    )
}

pub(crate) fn native_header_json(header: PhysicalFileHeader) -> JsonValue {
    json_obj! {
        "format_version": header.format_version,
        "sequence": header.sequence.to_string(),
        "manifest_oldest_root": header.manifest_oldest_root.to_string(),
        "manifest_root": header.manifest_root.to_string(),
        "free_set_root": header.free_set_root.to_string(),
        "manifest_page": header.manifest_page,
        "manifest_checksum": header.manifest_checksum.to_string(),
        "collection_roots_page": header.collection_roots_page,
        "collection_roots_checksum": header.collection_roots_checksum.to_string(),
        "collection_root_count": header.collection_root_count,
        "snapshot_count": header.snapshot_count,
        "index_count": header.index_count,
        "catalog_collection_count": header.catalog_collection_count,
        "catalog_total_entities": header.catalog_total_entities.to_string(),
        "export_count": header.export_count,
        "graph_projection_count": header.graph_projection_count,
        "analytics_job_count": header.analytics_job_count,
        "manifest_event_count": header.manifest_event_count,
        "registry_page": header.registry_page,
        "registry_checksum": header.registry_checksum.to_string(),
        "recovery_page": header.recovery_page,
        "recovery_checksum": header.recovery_checksum.to_string(),
        "catalog_page": header.catalog_page,
        "catalog_checksum": header.catalog_checksum.to_string(),
        "metadata_state_page": header.metadata_state_page,
        "metadata_state_checksum": header.metadata_state_checksum.to_string(),
        "vector_artifact_page": header.vector_artifact_page,
        "vector_artifact_checksum": header.vector_artifact_checksum.to_string(),
    }
}

pub(crate) fn repair_policy_json(policy: &str) -> JsonValue {
    json_obj! { "policy": policy }
}

pub(crate) fn native_manifest_summary_json(summary: &NativeManifestSummary) -> JsonValue {
    json_obj! {
        "sequence": summary.sequence.to_string(),
        "event_count": summary.event_count,
        "events_complete": summary.events_complete,
        "omitted_event_count": summary.omitted_event_count,
        "recent_events": json_array(&summary.recent_events, |event| json_obj! {
            "collection": &event.collection,
            "object_key": &event.object_key,
            "kind": &event.kind,
            "block_index": event.block_index.to_string(),
            "block_checksum": event.block_checksum.to_string(),
            "snapshot_min": event.snapshot_min.to_string(),
            "snapshot_max": opt_string(event.snapshot_max),
        }),
    }
}

fn block_reference_json(reference: &crate::BlockReference) -> JsonValue {
    json_obj! {
        "index": reference.index.to_string(),
        "checksum": reference.checksum.to_string(),
    }
}
