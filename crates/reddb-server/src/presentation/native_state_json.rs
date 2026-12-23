use crate::json::{Map, Value as JsonValue};
use crate::storage::unified::devx::NativeVectorArtifactInspection;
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
                let mut item = Map::new();
                item.insert(
                    "collection".to_string(),
                    JsonValue::String(summary.collection.clone()),
                );
                item.insert(
                    "artifact_kind".to_string(),
                    JsonValue::String(summary.artifact_kind.clone()),
                );
                item.insert(
                    "root_page".to_string(),
                    JsonValue::Number(summary.root_page as f64),
                );
                item.insert(
                    "page_count".to_string(),
                    JsonValue::Number(summary.page_count as f64),
                );
                item.insert(
                    "byte_len".to_string(),
                    JsonValue::String(summary.byte_len.to_string()),
                );
                item.insert(
                    "checksum".to_string(),
                    JsonValue::String(summary.checksum.to_string()),
                );
                JsonValue::Object(item)
            })
            .collect(),
    )
}

const NO_STORED_SEARCH_DATA: &str = "no prebuilt search data is stored: searches read the records";

pub(crate) fn native_vector_artifact_inspection_json(
    artifact: &NativeVectorArtifactInspection,
) -> JsonValue {
    let mut object = Map::new();
    object.insert(
        "collection".to_string(),
        JsonValue::String(artifact.collection.clone()),
    );
    object.insert(
        "artifact_kind".to_string(),
        JsonValue::String(artifact.artifact_kind.clone()),
    );
    object.insert("stored".to_string(), JsonValue::Bool(false));
    object.insert(
        "message".to_string(),
        JsonValue::String(NO_STORED_SEARCH_DATA.to_string()),
    );
    JsonValue::Object(object)
}

pub(crate) fn native_vector_artifact_batch_json() -> JsonValue {
    let mut object = Map::new();
    for count in ["inspected_count", "valid_count", "failure_count"] {
        object.insert(count.to_string(), JsonValue::Number(0.0));
    }
    for list in ["artifacts", "failures"] {
        object.insert(list.to_string(), JsonValue::Array(Vec::new()));
    }
    object.insert(
        "message".to_string(),
        JsonValue::String(NO_STORED_SEARCH_DATA.to_string()),
    );
    JsonValue::Object(object)
}

pub(crate) fn native_recovery_summary_json(summary: &NativeRecoverySummary) -> JsonValue {
    let mut object = Map::new();
    object.insert(
        "snapshot_count".to_string(),
        JsonValue::Number(summary.snapshot_count as f64),
    );
    object.insert(
        "export_count".to_string(),
        JsonValue::Number(summary.export_count as f64),
    );
    object.insert(
        "snapshots_complete".to_string(),
        JsonValue::Bool(summary.snapshots_complete),
    );
    object.insert(
        "exports_complete".to_string(),
        JsonValue::Bool(summary.exports_complete),
    );
    object.insert(
        "omitted_snapshot_count".to_string(),
        JsonValue::Number(summary.omitted_snapshot_count as f64),
    );
    object.insert(
        "omitted_export_count".to_string(),
        JsonValue::Number(summary.omitted_export_count as f64),
    );
    object.insert(
        "snapshots".to_string(),
        JsonValue::Array(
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
    );
    object.insert(
        "exports".to_string(),
        JsonValue::Array(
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
    );
    JsonValue::Object(object)
}

pub(crate) fn native_catalog_summary_json(summary: &NativeCatalogSummary) -> JsonValue {
    let mut object = Map::new();
    object.insert(
        "collection_count".to_string(),
        JsonValue::Number(summary.collection_count as f64),
    );
    object.insert(
        "total_entities".to_string(),
        JsonValue::String(summary.total_entities.to_string()),
    );
    object.insert(
        "collections_complete".to_string(),
        JsonValue::Bool(summary.collections_complete),
    );
    object.insert(
        "omitted_collection_count".to_string(),
        JsonValue::Number(summary.omitted_collection_count as f64),
    );
    object.insert(
        "collections".to_string(),
        JsonValue::Array(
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
    );
    JsonValue::Object(object)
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
    let mut object = Map::new();
    object.insert("header".to_string(), header_to_json(state.header));
    object.insert(
        "collection_roots".to_string(),
        collection_roots_to_json(&state.collection_roots),
    );
    object.insert(
        "manifest".to_string(),
        match &state.manifest {
            Some(summary) => manifest_to_json(summary),
            None => JsonValue::Null,
        },
    );
    object.insert(
        "registry".to_string(),
        match &state.registry {
            Some(summary) => registry_to_json(summary),
            None => JsonValue::Null,
        },
    );
    object.insert(
        "recovery".to_string(),
        match &state.recovery {
            Some(summary) => native_recovery_summary_json(summary),
            None => JsonValue::Null,
        },
    );
    object.insert(
        "catalog".to_string(),
        match &state.catalog {
            Some(summary) => native_catalog_summary_json(summary),
            None => JsonValue::Null,
        },
    );
    object.insert(
        "metadata_state".to_string(),
        match &state.metadata_state {
            Some(summary) => native_metadata_state_summary_json(summary),
            None => JsonValue::Null,
        },
    );
    object.insert(
        "vector_artifact_pages".to_string(),
        match &state.vector_artifact_pages {
            Some(summaries) => native_vector_artifact_pages_json(summaries),
            None => JsonValue::Null,
        },
    );
    JsonValue::Object(object)
}

pub(crate) fn native_metadata_state_summary_json(
    summary: &NativeMetadataStateSummary,
) -> JsonValue {
    let mut object = Map::new();
    object.insert(
        "protocol_version".to_string(),
        JsonValue::String(summary.protocol_version.clone()),
    );
    object.insert(
        "generated_at_unix_ms".to_string(),
        JsonValue::String(summary.generated_at_unix_ms.to_string()),
    );
    object.insert(
        "last_loaded_from".to_string(),
        match &summary.last_loaded_from {
            Some(value) => JsonValue::String(value.clone()),
            None => JsonValue::Null,
        },
    );
    object.insert(
        "last_healed_at_unix_ms".to_string(),
        match summary.last_healed_at_unix_ms {
            Some(value) => JsonValue::String(value.to_string()),
            None => JsonValue::Null,
        },
    );
    JsonValue::Object(object)
}
