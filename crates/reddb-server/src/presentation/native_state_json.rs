use super::{json_array, json_obj, opt_string};
use crate::json::Value as JsonValue;
use crate::storage::unified::devx::{
    NativeVectorArtifactBatchInspection, NativeVectorArtifactInspection,
};
use crate::storage::unified::store::{
    NativeCatalogSummary, NativeMetadataStateSummary, NativePhysicalState, NativeRecoverySummary,
    NativeVectorArtifactPageSummary,
};

pub(crate) fn native_vector_artifact_pages_json(
    summaries: &[NativeVectorArtifactPageSummary],
) -> JsonValue {
    json_array(summaries, |summary| {
        json_obj! {
            "collection": &summary.collection,
            "artifact_kind": &summary.artifact_kind,
            "root_page": summary.root_page,
            "page_count": summary.page_count,
            "byte_len": summary.byte_len.to_string(),
            "checksum": summary.checksum.to_string(),
        }
    })
}

pub(crate) fn native_vector_artifact_inspection_json(
    artifact: &NativeVectorArtifactInspection,
) -> JsonValue {
    json_obj! {
        "collection": &artifact.collection,
        "artifact_kind": &artifact.artifact_kind,
        "root_page": artifact.root_page,
        "page_count": artifact.page_count,
        "byte_len": artifact.byte_len.to_string(),
        "checksum": artifact.checksum.to_string(),
        "node_count": artifact.node_count.to_string(),
        "dimension": artifact.dimension,
        "max_layer": artifact.max_layer,
        "total_connections": artifact.total_connections.to_string(),
        "avg_connections": artifact.avg_connections,
        "entry_point": opt_string(artifact.entry_point),
        "ivf_n_lists": artifact.ivf_n_lists,
        "ivf_non_empty_lists": artifact.ivf_non_empty_lists,
        "ivf_trained": artifact.ivf_trained,
        "graph_edge_count": artifact.graph_edge_count,
        "graph_node_count": artifact.graph_node_count,
        "graph_label_count": artifact.graph_label_count,
        "text_doc_count": artifact.text_doc_count,
        "text_term_count": artifact.text_term_count,
        "text_posting_count": artifact.text_posting_count,
        "document_doc_count": artifact.document_doc_count,
        "document_path_count": artifact.document_path_count,
        "document_value_count": artifact.document_value_count,
        "document_unique_value_count": artifact.document_unique_value_count,
    }
}

pub(crate) fn native_vector_artifact_batch_json(
    batch: &NativeVectorArtifactBatchInspection,
) -> JsonValue {
    json_obj! {
        "inspected_count": batch.inspected_count,
        "valid_count": batch.valid_count,
        "failure_count": batch.failures.len(),
        "artifacts": json_array(&batch.artifacts, native_vector_artifact_inspection_json),
        "failures": json_array(&batch.failures, |(collection, artifact_kind, error)| json_obj! {
            "collection": collection,
            "artifact_kind": artifact_kind,
            "error": error,
        }),
    }
}

pub(crate) fn native_recovery_summary_json(summary: &NativeRecoverySummary) -> JsonValue {
    json_obj! {
        "snapshot_count": summary.snapshot_count,
        "export_count": summary.export_count,
        "snapshots_complete": summary.snapshots_complete,
        "exports_complete": summary.exports_complete,
        "omitted_snapshot_count": summary.omitted_snapshot_count,
        "omitted_export_count": summary.omitted_export_count,
        "snapshots": json_array(&summary.snapshots, |snapshot| json_obj! {
            "snapshot_id": snapshot.snapshot_id.to_string(),
            "created_at_unix_ms": snapshot.created_at_unix_ms.to_string(),
            "superblock_sequence": snapshot.superblock_sequence.to_string(),
            "collection_count": snapshot.collection_count,
            "total_entities": snapshot.total_entities.to_string(),
        }),
        "exports": json_array(&summary.exports, |export| json_obj! {
            "name": &export.name,
            "created_at_unix_ms": export.created_at_unix_ms.to_string(),
            "snapshot_id": opt_string(export.snapshot_id),
            "superblock_sequence": export.superblock_sequence.to_string(),
            "collection_count": export.collection_count,
            "total_entities": export.total_entities.to_string(),
        }),
    }
}

pub(crate) fn native_catalog_summary_json(summary: &NativeCatalogSummary) -> JsonValue {
    json_obj! {
        "collection_count": summary.collection_count,
        "total_entities": summary.total_entities.to_string(),
        "collections_complete": summary.collections_complete,
        "omitted_collection_count": summary.omitted_collection_count,
        "collections": json_array(&summary.collections, |collection| json_obj! {
            "name": &collection.name,
            "entities": collection.entities.to_string(),
            "cross_refs": collection.cross_refs.to_string(),
            "segments": collection.segments,
        }),
    }
}

pub(crate) fn native_physical_state_json<F1, F2, F3, F4>(
    state: &NativePhysicalState,
    header_to_json: F1,
    collection_roots_to_json: F2,
    manifest_to_json: F3,
    registry_to_json: F4,
) -> JsonValue
where
    F1: Fn(crate::storage::engine::PhysicalFileHeader) -> JsonValue,
    F2: Fn(&std::collections::BTreeMap<String, u64>) -> JsonValue,
    F3: Fn(&crate::storage::unified::store::NativeManifestSummary) -> JsonValue,
    F4: Fn(&crate::storage::unified::store::NativeRegistrySummary) -> JsonValue,
{
    json_obj! {
        "header": header_to_json(state.header),
        "collection_roots": collection_roots_to_json(&state.collection_roots),
        "manifest": state.manifest.as_ref().map(manifest_to_json),
        "registry": state.registry.as_ref().map(registry_to_json),
        "recovery": state.recovery.as_ref().map(native_recovery_summary_json),
        "catalog": state.catalog.as_ref().map(native_catalog_summary_json),
        "metadata_state": state.metadata_state.as_ref().map(native_metadata_state_summary_json),
        "vector_artifact_pages": state.vector_artifact_pages.as_deref().map(native_vector_artifact_pages_json),
    }
}

pub(crate) fn native_metadata_state_summary_json(
    summary: &NativeMetadataStateSummary,
) -> JsonValue {
    json_obj! {
        "protocol_version": &summary.protocol_version,
        "generated_at_unix_ms": summary.generated_at_unix_ms.to_string(),
        "last_loaded_from": &summary.last_loaded_from,
        "last_healed_at_unix_ms": opt_string(summary.last_healed_at_unix_ms),
    }
}
