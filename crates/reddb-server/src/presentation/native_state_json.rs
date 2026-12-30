use crate::json::{Map, Value as JsonValue};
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
    JsonValue::Array(
        summaries
            .iter()
            .map(|summary| {
                crate::json!({
                    "collection": summary.collection.clone(),
                    "artifact_kind": summary.artifact_kind.clone(),
                    "root_page": summary.root_page as f64,
                    "page_count": summary.page_count as f64,
                    "byte_len": summary.byte_len.to_string(),
                    "checksum": summary.checksum.to_string(),
                })
            })
            .collect(),
    )
}

pub(crate) fn native_vector_artifact_inspection_json(
    artifact: &NativeVectorArtifactInspection,
) -> JsonValue {
    crate::json!({
        "collection": artifact.collection.clone(),
        "artifact_kind": artifact.artifact_kind.clone(),
        "root_page": artifact.root_page as f64,
        "page_count": artifact.page_count as f64,
        "byte_len": artifact.byte_len.to_string(),
        "checksum": artifact.checksum.to_string(),
        "node_count": artifact.node_count.to_string(),
        "dimension": artifact.dimension as f64,
        "max_layer": artifact.max_layer as f64,
        "total_connections": artifact.total_connections.to_string(),
        "avg_connections": artifact.avg_connections,
        "entry_point": match artifact.entry_point {
            Some(value) => JsonValue::String(value.to_string()),
            None => JsonValue::Null,
        },
        "ivf_n_lists": match artifact.ivf_n_lists {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "ivf_non_empty_lists": match artifact.ivf_non_empty_lists {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "ivf_trained": match artifact.ivf_trained {
            Some(value) => JsonValue::Bool(value),
            None => JsonValue::Null,
        },
        "graph_edge_count": match artifact.graph_edge_count {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "graph_node_count": match artifact.graph_node_count {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "graph_label_count": match artifact.graph_label_count {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "text_doc_count": match artifact.text_doc_count {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "text_term_count": match artifact.text_term_count {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "text_posting_count": match artifact.text_posting_count {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "document_doc_count": match artifact.document_doc_count {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "document_path_count": match artifact.document_path_count {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "document_value_count": match artifact.document_value_count {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
        "document_unique_value_count": match artifact.document_unique_value_count {
            Some(value) => JsonValue::Number(value as f64),
            None => JsonValue::Null,
        },
    })
}

pub(crate) fn native_vector_artifact_batch_json(
    batch: &NativeVectorArtifactBatchInspection,
) -> JsonValue {
    crate::json!({
        "inspected_count": batch.inspected_count as f64,
        "valid_count": batch.valid_count as f64,
        "failure_count": batch.failures.len() as f64,
        "artifacts": JsonValue::Array(
            batch
                .artifacts
                .iter()
                .map(native_vector_artifact_inspection_json)
                .collect(),
        ),
        "failures": JsonValue::Array(
            batch
                .failures
                .iter()
                .map(|(collection, artifact_kind, error)| {
                    let mut item = Map::new();
                    item.insert(
                        "collection".to_string(),
                        JsonValue::String(collection.clone()),
                    );
                    item.insert(
                        "artifact_kind".to_string(),
                        JsonValue::String(artifact_kind.clone()),
                    );
                    item.insert("error".to_string(), JsonValue::String(error.clone()));
                    JsonValue::Object(item)
                })
                .collect(),
        ),
    })
}

pub(crate) fn native_recovery_summary_json(summary: &NativeRecoverySummary) -> JsonValue {
    crate::json!({
        "snapshot_count": summary.snapshot_count as f64,
        "export_count": summary.export_count as f64,
        "snapshots_complete": summary.snapshots_complete,
        "exports_complete": summary.exports_complete,
        "omitted_snapshot_count": summary.omitted_snapshot_count as f64,
        "omitted_export_count": summary.omitted_export_count as f64,
        "snapshots": JsonValue::Array(
            summary
                .snapshots
                .iter()
                .map(|snapshot| {
                    let mut item = Map::new();
                    item.insert(
                        "snapshot_id".to_string(),
                        JsonValue::String(snapshot.snapshot_id.to_string()),
                    );
                    item.insert(
                        "created_at_unix_ms".to_string(),
                        JsonValue::String(snapshot.created_at_unix_ms.to_string()),
                    );
                    item.insert(
                        "superblock_sequence".to_string(),
                        JsonValue::String(snapshot.superblock_sequence.to_string()),
                    );
                    item.insert(
                        "collection_count".to_string(),
                        JsonValue::Number(snapshot.collection_count as f64),
                    );
                    item.insert(
                        "total_entities".to_string(),
                        JsonValue::String(snapshot.total_entities.to_string()),
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
        "exports": JsonValue::Array(
            summary
                .exports
                .iter()
                .map(|export| {
                    let mut item = Map::new();
                    item.insert("name".to_string(), JsonValue::String(export.name.clone()));
                    item.insert(
                        "created_at_unix_ms".to_string(),
                        JsonValue::String(export.created_at_unix_ms.to_string()),
                    );
                    item.insert(
                        "snapshot_id".to_string(),
                        match export.snapshot_id {
                            Some(value) => JsonValue::String(value.to_string()),
                            None => JsonValue::Null,
                        },
                    );
                    item.insert(
                        "superblock_sequence".to_string(),
                        JsonValue::String(export.superblock_sequence.to_string()),
                    );
                    item.insert(
                        "collection_count".to_string(),
                        JsonValue::Number(export.collection_count as f64),
                    );
                    item.insert(
                        "total_entities".to_string(),
                        JsonValue::String(export.total_entities.to_string()),
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
    })
}

pub(crate) fn native_catalog_summary_json(summary: &NativeCatalogSummary) -> JsonValue {
    crate::json!({
        "collection_count": summary.collection_count as f64,
        "total_entities": summary.total_entities.to_string(),
        "collections_complete": summary.collections_complete,
        "omitted_collection_count": summary.omitted_collection_count as f64,
        "collections": JsonValue::Array(
            summary
                .collections
                .iter()
                .map(|collection| {
                    let mut item = Map::new();
                    item.insert(
                        "name".to_string(),
                        JsonValue::String(collection.name.clone()),
                    );
                    item.insert(
                        "entities".to_string(),
                        JsonValue::String(collection.entities.to_string()),
                    );
                    item.insert(
                        "cross_refs".to_string(),
                        JsonValue::String(collection.cross_refs.to_string()),
                    );
                    item.insert(
                        "segments".to_string(),
                        JsonValue::Number(collection.segments as f64),
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
    })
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
    crate::json!({
        "header": header_to_json(state.header),
        "collection_roots": collection_roots_to_json(&state.collection_roots),
        "manifest": match &state.manifest {
            Some(summary) => manifest_to_json(summary),
            None => JsonValue::Null,
        },
        "registry": match &state.registry {
            Some(summary) => registry_to_json(summary),
            None => JsonValue::Null,
        },
        "recovery": match &state.recovery {
            Some(summary) => native_recovery_summary_json(summary),
            None => JsonValue::Null,
        },
        "catalog": match &state.catalog {
            Some(summary) => native_catalog_summary_json(summary),
            None => JsonValue::Null,
        },
        "metadata_state": match &state.metadata_state {
            Some(summary) => native_metadata_state_summary_json(summary),
            None => JsonValue::Null,
        },
        "vector_artifact_pages": match &state.vector_artifact_pages {
            Some(summaries) => native_vector_artifact_pages_json(summaries),
            None => JsonValue::Null,
        },
    })
}

pub(crate) fn native_metadata_state_summary_json(
    summary: &NativeMetadataStateSummary,
) -> JsonValue {
    crate::json!({
        "protocol_version": summary.protocol_version.clone(),
        "generated_at_unix_ms": summary.generated_at_unix_ms.to_string(),
        "last_loaded_from": match &summary.last_loaded_from {
            Some(value) => JsonValue::String(value.clone()),
            None => JsonValue::Null,
        },
        "last_healed_at_unix_ms": match summary.last_healed_at_unix_ms {
            Some(value) => JsonValue::String(value.to_string()),
            None => JsonValue::Null,
        },
    })
}
