//! Physical metadata document file contract.
//!
//! Runtime crates own the domain model that becomes physical metadata. This
//! module owns the persisted document envelope: JSON validation, byte encoding,
//! and path I/O for the JSON sidecar and compact binary sidecar.

use crate::{RdbFileError, RdbFileResult};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

mod ai_policy_codec;
mod cleanup;
pub use cleanup::remove_imported_physical_metadata_sidecars;
mod hypertable_codec;
mod json_helpers;
mod types;

use ai_policy_codec::*;
use hypertable_codec::*;
use json_helpers::*;
pub use types::*;

macro_rules! json_codec {
    ($enc:ident, $dec:ident, $in_ty:ty, $out_ty:ty, $to:ident, $from:ident, $label:literal) => {
        pub fn $enc(value: $in_ty) -> RdbFileResult<String> {
            Ok($to(value).to_string())
        }

        pub fn $dec(json: &str) -> RdbFileResult<$out_ty> {
            $from(&parse_json_value(json, $label)?)
        }
    };
}

pub fn encode_physical_metadata_document_root_json(
    document: &PhysicalMetadataDocumentEnvelope,
    pretty: bool,
) -> RdbFileResult<String> {
    let mut root = json_map!(
        "protocol_version" => document.protocol_version.as_str(),
        "generated_at_unix_ms" => json_u128(document.generated_at_unix_ms),
        "last_loaded_from" => document.last_loaded_from.as_deref(),
        "last_healed_at_unix_ms" => document.last_healed_at_unix_ms.map(json_u128),
        "manifest" => parse_json_value(&document.manifest_json, "physical metadata manifest")?,
        "catalog" => parse_json_value(&document.catalog_json, "physical metadata catalog")?,
        "manifest_events" => parse_json_fragment_array("physical metadata manifest event", &document.manifest_events_json)?,
        "indexes" => parse_json_fragment_array("physical metadata index", &document.indexes_json)?,
        "graph_projections" => parse_json_fragment_array("physical metadata graph projection", &document.graph_projections_json)?,
        "analytics_jobs" => parse_json_fragment_array("physical metadata analytics job", &document.analytics_jobs_json)?,
        "tree_definitions" => parse_json_fragment_array("physical metadata tree definition", &document.tree_definitions_json)?,
        "collection_ttl_defaults_ms" => u64_map_json(&document.collection_ttl_defaults_ms),
        "collection_contracts" => parse_json_fragment_array("physical metadata collection contract", &document.collection_contracts_json)?,
        "hypertables" => parse_json_fragment_array("physical metadata hypertable", &document.hypertables_json)?,
        "exports" => parse_json_fragment_array("physical metadata export", &document.exports_json)?,
        "superblock" => parse_json_value(&document.superblock_json, "physical metadata superblock")?,
        "snapshots" => parse_json_fragment_array("physical metadata snapshot", &document.snapshots_json)?,
    );
    if !document.pg_publication_names.is_empty() {
        root.insert(
            "pg_publication_names".into(),
            Value::from(document.pg_publication_names.as_slice()),
        );
    }
    let value = Value::Object(root);
    if pretty {
        serde_json::to_string_pretty(&value)
    } else {
        serde_json::to_string(&value)
    }
    .map_err(|err| invalid(format!("encode physical metadata document root: {err}")))
}

pub fn decode_physical_metadata_document_root_json(
    json: &str,
) -> RdbFileResult<PhysicalMetadataDocumentEnvelope> {
    let value = parse_json_value(json, "physical metadata document root")?;
    let root = expect_object(&value, "physical metadata root")?;
    Ok(PhysicalMetadataDocumentEnvelope {
        protocol_version: json_string_required(root, "protocol_version")?,
        generated_at_unix_ms: json_u128_required(root, "generated_at_unix_ms")?,
        last_loaded_from: opt_str_lossy(root, "last_loaded_from"),
        last_healed_at_unix_ms: optional_u128_field(root, "last_healed_at_unix_ms")?,
        manifest_json: required_json_fragment(root, "manifest")?,
        catalog_json: required_json_fragment(root, "catalog")?,
        manifest_events_json: optional_json_fragment_array(root, "manifest_events")?,
        indexes_json: optional_json_fragment_array(root, "indexes")?,
        graph_projections_json: optional_json_fragment_array(root, "graph_projections")?,
        analytics_jobs_json: optional_json_fragment_array(root, "analytics_jobs")?,
        tree_definitions_json: optional_json_fragment_array(root, "tree_definitions")?,
        pg_publication_names: match root.get("pg_publication_names") {
            Some(value) => serde_json::from_value(value.clone())
                .map_err(|err| invalid(format!("invalid publication catalog: {err}")))?,
            None => Vec::new(),
        },
        collection_ttl_defaults_ms: optional_u64_map(root, "collection_ttl_defaults_ms")?,
        collection_contracts_json: optional_json_fragment_array(root, "collection_contracts")?,
        hypertables_json: optional_json_fragment_array(root, "hypertables")?,
        exports_json: optional_json_fragment_array(root, "exports")?,
        superblock_json: required_json_fragment(root, "superblock")?,
        snapshots_json: required_json_fragment_array(root, "snapshots")?,
    })
}

pub fn encode_physical_graph_contract_json(
    contract: &PhysicalGraphContract,
) -> RdbFileResult<String> {
    serde_json::to_string(contract)
        .map_err(|error| invalid(format!("invalid graph contract: {error}")))
}

pub fn decode_physical_graph_contract_json(json: &str) -> RdbFileResult<PhysicalGraphContract> {
    serde_json::from_str(json).map_err(|error| invalid(format!("invalid graph contract: {error}")))
}

json_codec!(
    encode_physical_schema_manifest_json,
    decode_physical_schema_manifest_json,
    &PhysicalSchemaManifest,
    PhysicalSchemaManifest,
    schema_manifest_json_value,
    schema_manifest_from_json_value,
    "physical schema manifest"
);
json_codec!(
    encode_physical_catalog_snapshot_json,
    decode_physical_catalog_snapshot_json,
    &PhysicalCatalogSnapshot,
    PhysicalCatalogSnapshot,
    catalog_snapshot_json_value,
    catalog_snapshot_from_json_value,
    "physical catalog snapshot"
);
json_codec!(
    encode_physical_analytical_storage_json,
    decode_physical_analytical_storage_json,
    &PhysicalAnalyticalStorageConfig,
    PhysicalAnalyticalStorageConfig,
    analytical_storage_json_value,
    analytical_storage_from_json_value,
    "physical analytical storage"
);
json_codec!(
    encode_physical_subscription_descriptor_json,
    decode_physical_subscription_descriptor_json,
    &PhysicalSubscriptionDescriptor,
    PhysicalSubscriptionDescriptor,
    subscription_descriptor_json_value,
    subscription_descriptor_from_json_value,
    "physical subscription descriptor"
);
json_codec!(
    encode_physical_analytics_view_descriptor_json,
    decode_physical_analytics_view_descriptor_json,
    &PhysicalAnalyticsViewDescriptor,
    PhysicalAnalyticsViewDescriptor,
    analytics_view_descriptor_json_value,
    analytics_view_descriptor_from_json_value,
    "physical analytics view descriptor"
);
json_codec!(
    encode_physical_declared_column_contract_json,
    decode_physical_declared_column_contract_json,
    &PhysicalDeclaredColumnContract,
    PhysicalDeclaredColumnContract,
    declared_column_contract_json_value,
    declared_column_contract_from_json_value,
    "physical declared column contract"
);
json_codec!(
    encode_physical_collection_contract_json,
    decode_physical_collection_contract_json,
    &PhysicalCollectionContract,
    PhysicalCollectionContract,
    collection_contract_json_value,
    collection_contract_from_json_value,
    "physical collection contract"
);
json_codec!(
    encode_physical_superblock_json,
    decode_physical_superblock_json,
    &SuperblockHeader,
    SuperblockHeader,
    superblock_json_value,
    superblock_from_json_value,
    "physical superblock"
);
json_codec!(
    encode_physical_manifest_event_json,
    decode_physical_manifest_event_json,
    &ManifestEvent,
    ManifestEvent,
    manifest_event_json_value,
    manifest_event_from_json_value,
    "physical manifest event"
);
json_codec!(
    encode_physical_manifest_pointers_json,
    decode_physical_manifest_pointers_json,
    &ManifestPointers,
    ManifestPointers,
    manifest_pointers_json_value,
    manifest_pointers_from_json_value,
    "physical manifest pointers"
);
json_codec!(
    encode_physical_block_reference_json,
    decode_physical_block_reference_json,
    BlockReference,
    BlockReference,
    block_reference_json_value,
    block_reference_from_json_value,
    "physical block reference"
);
json_codec!(
    encode_physical_snapshot_descriptor_json,
    decode_physical_snapshot_descriptor_json,
    &SnapshotDescriptor,
    SnapshotDescriptor,
    snapshot_descriptor_json_value,
    snapshot_descriptor_from_json_value,
    "physical snapshot descriptor"
);
json_codec!(
    encode_physical_export_descriptor_json,
    decode_physical_export_descriptor_json,
    &ExportDescriptor,
    ExportDescriptor,
    export_descriptor_json_value,
    export_descriptor_from_json_value,
    "physical export descriptor"
);
json_codec!(
    encode_physical_graph_projection_json,
    decode_physical_graph_projection_json,
    &PhysicalGraphProjection,
    PhysicalGraphProjection,
    graph_projection_json_value,
    graph_projection_from_json_value,
    "physical graph projection"
);
json_codec!(
    encode_physical_analytics_job_json,
    decode_physical_analytics_job_json,
    &PhysicalAnalyticsJob,
    PhysicalAnalyticsJob,
    analytics_job_json_value,
    analytics_job_from_json_value,
    "physical analytics job"
);
json_codec!(
    encode_physical_tree_definition_json,
    decode_physical_tree_definition_json,
    &PhysicalTreeDefinition,
    PhysicalTreeDefinition,
    tree_definition_json_value,
    tree_definition_from_json_value,
    "physical tree definition"
);
json_codec!(
    encode_persisted_physical_index_state_json,
    decode_persisted_physical_index_state_json,
    &PersistedPhysicalIndexState,
    PersistedPhysicalIndexState,
    index_state_json_value,
    index_state_from_json_value,
    "physical index state"
);
json_codec!(
    encode_persisted_physical_hypertable_json,
    decode_persisted_physical_hypertable_json,
    &PersistedPhysicalHypertable,
    PersistedPhysicalHypertable,
    hypertable_json_value,
    hypertable_from_json_value,
    "physical hypertable"
);
json_codec!(
    encode_persisted_physical_hypertable_chunk_json,
    decode_persisted_physical_hypertable_chunk_json,
    &PersistedPhysicalHypertableChunk,
    PersistedPhysicalHypertableChunk,
    hypertable_chunk_json_value,
    hypertable_chunk_from_json_value,
    "physical hypertable chunk"
);

pub fn encode_physical_metadata_json_document(pretty_json: &str) -> RdbFileResult<Vec<u8>> {
    validate_json(pretty_json.as_bytes(), "physical metadata JSON")?;
    Ok(pretty_json.as_bytes().to_vec())
}

pub fn encode_physical_metadata_binary_document(compact_json: &str) -> RdbFileResult<Vec<u8>> {
    validate_json(compact_json.as_bytes(), "physical metadata binary")?;
    Ok(compact_json.as_bytes().to_vec())
}

pub fn decode_physical_metadata_document(bytes: &[u8]) -> RdbFileResult<String> {
    validate_json(bytes, "physical metadata document")?;
    String::from_utf8(bytes.to_vec())
        .map_err(|err| invalid(format!("physical metadata document is not UTF-8: {err}")))
}

pub fn read_physical_metadata_document(path: &Path) -> RdbFileResult<String> {
    decode_physical_metadata_document(&fs::read(path)?)
}

#[cfg(feature = "full")]
pub fn write_physical_metadata_json_document(path: &Path, pretty_json: &str) -> RdbFileResult<()> {
    let bytes = encode_physical_metadata_json_document(pretty_json)?;
    write_physical_metadata_bytes_atomically(path, &bytes)
}

#[cfg(feature = "full")]
pub fn write_physical_metadata_binary_document(
    path: &Path,
    compact_json: &str,
) -> RdbFileResult<()> {
    let bytes = encode_physical_metadata_binary_document(compact_json)?;
    write_physical_metadata_bytes_atomically(path, &bytes)
}

/// Publish a metadata document so a concurrent reader or a crash sees the
/// old document or the new one, never a truncated one (#2376): write a
/// temporary sibling, fsync it, rename it over `path`, fsync the directory.
///
/// The temporary name is unique per call so two unserialised writers can
/// never interleave inside one temporary file.
#[path = "physical_metadata/atomic.rs"]
#[cfg(feature = "full")]
mod atomic;
#[cfg(feature = "full")]
use atomic::write_physical_metadata_bytes_atomically;

pub fn copy_physical_metadata_binary_to_journal(
    data_path: &Path,
    source_path: &Path,
    sequence: u64,
) -> RdbFileResult<PathBuf> {
    let journal_path = crate::layout::physical_metadata_journal_path(data_path, sequence);
    fs::copy(source_path, &journal_path)?;
    Ok(journal_path)
}

pub fn copy_physical_export_data_file(data_path: &Path, name: &str) -> RdbFileResult<PathBuf> {
    let export_data_path = crate::layout::physical_export_data_path(data_path, name);
    fs::copy(data_path, &export_data_path)?;
    Ok(export_data_path)
}

pub fn list_physical_metadata_journal_paths(data_path: &Path) -> RdbFileResult<Vec<PathBuf>> {
    let Some(parent) = data_path.parent() else {
        return Ok(Vec::new());
    };
    let prefix = crate::layout::physical_metadata_journal_prefix(data_path);
    let mut paths = Vec::new();
    for entry in fs::read_dir(parent)? {
        let path = entry?.path();
        if path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with(&prefix))
        {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

pub fn prune_physical_metadata_journal_paths(
    data_path: &Path,
    retention: usize,
) -> RdbFileResult<()> {
    let mut paths = list_physical_metadata_journal_paths(data_path)?;
    if paths.len() <= retention {
        return Ok(());
    }
    let delete_count = paths.len() - retention;
    for path in paths.drain(0..delete_count) {
        let _ = fs::remove_file(path);
    }
    Ok(())
}

fn validate_json(bytes: &[u8], label: &'static str) -> RdbFileResult<()> {
    serde_json::from_slice::<Value>(bytes)
        .map(|_| ())
        .map_err(|err| RdbFileError::InvalidOperation(format!("invalid {label}: {err}")))
}

fn superblock_json_value(superblock: &SuperblockHeader) -> Value {
    json_obj!(
        "format_version" => superblock.format_version,
        "sequence" => json_u64(superblock.sequence),
        "copies" => superblock.copies,
        "manifest" => manifest_pointers_json_value(&superblock.manifest),
        "free_set" => block_reference_json_value(superblock.free_set),
        "collection_roots" => u64_map_json(&superblock.collection_roots),
    )
}

fn superblock_from_json_value(value: &Value) -> RdbFileResult<SuperblockHeader> {
    let object = expect_object(value, "superblock")?;
    let roots = expect_object(required(object, "collection_roots")?, "superblock.roots")?;
    let collection_roots = roots
        .iter()
        .map(|(name, root)| Ok((name.clone(), json_u64_value(root)?)))
        .collect::<RdbFileResult<BTreeMap<_, _>>>()?;
    Ok(SuperblockHeader {
        format_version: json_u32_required(object, "format_version")?,
        sequence: json_u64_required(object, "sequence")?,
        copies: json_u8_required(object, "copies")?,
        manifest: manifest_pointers_from_json_value(required(object, "manifest")?)?,
        free_set: block_reference_from_json_value(required(object, "free_set")?)?,
        collection_roots,
    })
}

fn manifest_event_json_value(event: &ManifestEvent) -> Value {
    json_obj!(
        "collection" => event.collection.as_str(),
        "object_key" => event.object_key.as_str(),
        "kind" => manifest_event_kind_as_str(event.kind),
        "block" => block_reference_json_value(event.block),
        "snapshot_min" => json_u64(event.snapshot_min),
        "snapshot_max" => optional_u64_json(event.snapshot_max),
    )
}

fn manifest_event_from_json_value(value: &Value) -> RdbFileResult<ManifestEvent> {
    let object = expect_object(value, "manifest event")?;
    Ok(ManifestEvent {
        collection: json_string_required(object, "collection")?,
        object_key: json_string_required(object, "object_key")?,
        kind: manifest_event_kind_from_str(&json_string_required(object, "kind")?)?,
        block: block_reference_from_json_value(required(object, "block")?)?,
        snapshot_min: json_u64_required(object, "snapshot_min")?,
        snapshot_max: opt_u64_lossy(object, "snapshot_max"),
    })
}

fn manifest_pointers_json_value(pointers: &ManifestPointers) -> Value {
    json_obj!(
        "oldest" => block_reference_json_value(pointers.oldest),
        "newest" => block_reference_json_value(pointers.newest),
    )
}

fn manifest_pointers_from_json_value(value: &Value) -> RdbFileResult<ManifestPointers> {
    let object = expect_object(value, "manifest pointers")?;
    Ok(ManifestPointers {
        oldest: block_reference_from_json_value(required(object, "oldest")?)?,
        newest: block_reference_from_json_value(required(object, "newest")?)?,
    })
}

fn block_reference_json_value(reference: BlockReference) -> Value {
    json_obj!(
        "index" => json_u64(reference.index),
        "checksum" => json_u128(reference.checksum),
    )
}

fn block_reference_from_json_value(value: &Value) -> RdbFileResult<BlockReference> {
    let object = expect_object(value, "block reference")?;
    Ok(BlockReference {
        index: json_u64_required(object, "index")?,
        checksum: json_u128_required(object, "checksum")?,
    })
}

fn schema_manifest_json_value(manifest: &PhysicalSchemaManifest) -> Value {
    let o = &manifest.options;
    let options = json_obj!(
        "mode" => o.mode.as_str(),
        "data_path" => o.data_path.as_deref(),
        "read_only" => o.read_only,
        "create_if_missing" => o.create_if_missing,
        "verify_checksums" => o.verify_checksums,
        "durability_mode" => o.durability_mode.as_deref(),
        "group_commit_window_ms" => o.group_commit_window_ms,
        "group_commit_max_statements" => o.group_commit_max_statements,
        "group_commit_max_wal_bytes" => o.group_commit_max_wal_bytes,
        "auto_checkpoint_pages" => o.auto_checkpoint_pages,
        "cache_pages" => o.cache_pages,
        "snapshot_retention" => o.snapshot_retention,
        "export_retention" => o.export_retention,
        "force_create" => o.force_create,
        "capabilities" => o.capabilities.as_slice(),
        "metadata" => string_map_json(&o.metadata),
    );
    json_obj!(
        "format_version" => manifest.format_version,
        "created_at_unix_ms" => json_u128(manifest.created_at_unix_ms),
        "updated_at_unix_ms" => json_u128(manifest.updated_at_unix_ms),
        "collection_count" => manifest.collection_count,
        "options" => options,
    )
}

fn schema_manifest_from_json_value(value: &Value) -> RdbFileResult<PhysicalSchemaManifest> {
    let object = expect_object(value, "manifest")?;
    let opts = expect_object(required(object, "options")?, "manifest.options")?;
    let options = PhysicalSchemaOptions {
        mode: json_string_required(opts, "mode")?,
        data_path: opt_str_lossy(opts, "data_path"),
        read_only: json_bool_required(opts, "read_only")?,
        create_if_missing: json_bool_required(opts, "create_if_missing")?,
        verify_checksums: json_bool_required(opts, "verify_checksums")?,
        durability_mode: opt_str_lossy(opts, "durability_mode"),
        group_commit_window_ms: optional_u64_field(opts, "group_commit_window_ms")?,
        group_commit_max_statements: optional_usize_field(opts, "group_commit_max_statements")?,
        group_commit_max_wal_bytes: optional_u64_field(opts, "group_commit_max_wal_bytes")?,
        auto_checkpoint_pages: json_u32_required(opts, "auto_checkpoint_pages")?,
        cache_pages: json_usize_required(opts, "cache_pages")?,
        snapshot_retention: optional_usize_field(opts, "snapshot_retention")?,
        export_retention: optional_usize_field(opts, "export_retention")?,
        force_create: json_bool_required(opts, "force_create")?,
        capabilities: string_array_from_json(opts.get("capabilities")),
        metadata: string_map_from_json(opts.get("metadata")),
    };
    Ok(PhysicalSchemaManifest {
        format_version: json_u32_required(object, "format_version")?,
        created_at_unix_ms: json_u128_required(object, "created_at_unix_ms")?,
        updated_at_unix_ms: json_u128_required(object, "updated_at_unix_ms")?,
        collection_count: json_usize_required(object, "collection_count")?,
        options,
    })
}

fn catalog_snapshot_json_value(catalog: &PhysicalCatalogSnapshot) -> Value {
    let stats: Map<String, Value> = catalog
        .stats_by_collection
        .iter()
        .map(|(name, stat)| {
            (
                name.clone(),
                json_obj!(
                    "entities" => stat.entities,
                    "cross_refs" => stat.cross_refs,
                    "segments" => stat.segments,
                ),
            )
        })
        .collect();
    json_obj!(
        "name" => catalog.name.as_str(),
        "total_entities" => catalog.total_entities,
        "total_collections" => catalog.total_collections,
        "updated_at_unix_ms" => json_u128(catalog.updated_at_unix_ms),
        "stats_by_collection" => stats,
    )
}

fn catalog_snapshot_from_json_value(value: &Value) -> RdbFileResult<PhysicalCatalogSnapshot> {
    let object = expect_object(value, "physical catalog snapshot")?;
    let stats = expect_object(
        required(object, "stats_by_collection")?,
        "physical catalog stats",
    )?;
    let mut stats_by_collection = BTreeMap::new();
    for (name, value) in stats {
        let entry = expect_object(value, "physical catalog stats entry")?;
        stats_by_collection.insert(
            name.clone(),
            PhysicalCatalogCollectionStats {
                entities: json_usize_required(entry, "entities")?,
                cross_refs: json_usize_required(entry, "cross_refs")?,
                segments: json_usize_required(entry, "segments")?,
            },
        );
    }
    Ok(PhysicalCatalogSnapshot {
        name: json_string_required(object, "name")?,
        total_entities: json_usize_required(object, "total_entities")?,
        total_collections: json_usize_required(object, "total_collections")?,
        updated_at_unix_ms: json_u128_required(object, "updated_at_unix_ms")?,
        stats_by_collection,
    })
}

fn analytical_storage_json_value(config: &PhysicalAnalyticalStorageConfig) -> Value {
    json_obj!(
        "columnar" => config.columnar,
        "time_key" => config.time_key.as_str(),
        "order_by_key" => config.order_by_key.as_deref(),
    )
}

fn analytical_storage_from_json_value(
    value: &Value,
) -> RdbFileResult<PhysicalAnalyticalStorageConfig> {
    let object = expect_object(value, "physical analytical storage")?;
    Ok(PhysicalAnalyticalStorageConfig {
        columnar: opt_bool(object, "columnar", false),
        time_key: json_string_required(object, "time_key")?,
        order_by_key: opt_str_lossy(object, "order_by_key"),
    })
}

fn subscription_descriptor_json_value(subscription: &PhysicalSubscriptionDescriptor) -> Value {
    json_obj!(
        "name" => subscription.name.as_str(),
        "source" => subscription.source.as_str(),
        "target_queue" => subscription.target_queue.as_str(),
        "ops_filter" => subscription.ops_filter.as_slice(),
        "where_filter" => subscription.where_filter.as_deref(),
        "redact_fields" => subscription.redact_fields.as_slice(),
        "enabled" => subscription.enabled,
        "all_tenants" => subscription.all_tenants,
    )
}

fn subscription_descriptor_from_json_value(
    value: &Value,
) -> RdbFileResult<PhysicalSubscriptionDescriptor> {
    let object = expect_object(value, "physical subscription descriptor")?;
    Ok(PhysicalSubscriptionDescriptor {
        name: opt_str_or(object, "name", ""),
        source: json_string_required(object, "source")?,
        target_queue: json_string_required(object, "target_queue")?,
        ops_filter: string_array_from_json(object.get("ops_filter")),
        where_filter: match object.get("where_filter") {
            Some(Value::String(value)) => Some(value.clone()),
            Some(Value::Null) | None => None,
            Some(_) => {
                return Err(invalid(
                    "physical subscription where_filter must be a string or null",
                ))
            }
        },
        redact_fields: string_array_from_json(object.get("redact_fields")),
        enabled: opt_bool(object, "enabled", true),
        all_tenants: opt_bool(object, "all_tenants", false),
    })
}

fn analytics_view_descriptor_json_value(view: &PhysicalAnalyticsViewDescriptor) -> Value {
    json_obj!(
        "output" => view.output.as_str(),
        "algorithm" => view.algorithm.as_deref(),
        "resolution" => view.resolution,
        "max_iterations" => view.max_iterations,
        "tolerance" => view.tolerance,
    )
}

fn analytics_view_descriptor_from_json_value(
    value: &Value,
) -> RdbFileResult<PhysicalAnalyticsViewDescriptor> {
    let object = expect_object(value, "physical analytics view descriptor")?;
    Ok(PhysicalAnalyticsViewDescriptor {
        output: json_string_required(object, "output")?,
        algorithm: optional_string_field(object, "algorithm")?,
        resolution: optional_f64_field(object, "resolution")?,
        max_iterations: optional_i64_field(object, "max_iterations")?,
        tolerance: optional_f64_field(object, "tolerance")?,
    })
}

fn declared_column_contract_json_value(column: &PhysicalDeclaredColumnContract) -> Value {
    let mut object = json_map!(
        "name" => column.name.as_str(),
        "description" => column.description.as_deref(),
        "description_generated" => column.description_generated,
        "data_type" => column.data_type.as_str(),
        "sql_type" => column.sql_type.as_ref().map(sql_type_name_json_value),
        "not_null" => column.not_null,
        "default" => column.default.as_deref(),
        "compress" => column.compress,
        "unique" => column.unique,
        "primary_key" => column.primary_key,
        "enum_variants" => column.enum_variants.as_slice(),
        "array_element" => column.array_element.as_deref(),
        "decimal_precision" => column.decimal_precision,
    );
    for (name, expression) in [("generated", &column.generated), ("check", &column.check)] {
        if let Some(source) = expression {
            object.insert(name.to_string(), Value::String(source.clone()));
        }
    }
    Value::Object(object)
}

fn declared_column_contract_from_json_value(
    value: &Value,
) -> RdbFileResult<PhysicalDeclaredColumnContract> {
    let object = expect_object(value, "physical declared column contract")?;
    Ok(PhysicalDeclaredColumnContract {
        name: json_string_required(object, "name")?,
        description: optional_string_field(object, "description")?,
        description_generated: opt_bool(object, "description_generated", false),
        data_type: json_string_required(object, "data_type")?,
        sql_type: opt_non_null(object, "sql_type", sql_type_name_from_json_value)?,
        not_null: json_bool_required(object, "not_null")?,
        default: optional_string_field(object, "default")?,
        generated: optional_string_field(object, "generated")?,
        check: optional_string_field(object, "check")?,
        compress: optional_u8_field(object, "compress")?,
        unique: json_bool_required(object, "unique")?,
        primary_key: json_bool_required(object, "primary_key")?,
        enum_variants: string_array_from_json(object.get("enum_variants")),
        array_element: optional_string_field(object, "array_element")?,
        decimal_precision: optional_u8_field(object, "decimal_precision")?,
    })
}

fn collection_contract_json_value(contract: &PhysicalCollectionContract) -> Value {
    let mut object = json_map!(
        "name" => contract.name.as_str(),
        "description" => contract.description.as_deref(),
        "description_generated" => contract.description_generated,
        "declared_model" => contract.declared_model.as_str(),
        "schema_mode" => contract.schema_mode.as_str(),
        "origin" => contract.origin.as_str(),
        "version" => contract.version,
        "created_at_unix_ms" => json_u128(contract.created_at_unix_ms),
        "updated_at_unix_ms" => json_u128(contract.updated_at_unix_ms),
        "default_ttl_ms" => optional_u64_json(contract.default_ttl_ms),
        "vector_dimension" => contract.vector_dimension,
        "vector_metric" => contract.vector_metric.as_deref(),
        "context_index_fields" => contract.context_index_fields.as_slice(),
        "declared_columns" => contract.declared_columns.iter().map(declared_column_contract_json_value).collect::<Vec<_>>(),
        "timestamps_enabled" => contract.timestamps_enabled,
        "context_index_enabled" => contract.context_index_enabled,
        "metrics_raw_retention_ms" => optional_u64_json(contract.metrics_raw_retention_ms),
        "metrics_rollup_policies" => contract.metrics_rollup_policies.as_slice(),
        "metrics_tenant_identity" => contract.metrics_tenant_identity.as_deref(),
        "metrics_namespace" => contract.metrics_namespace.as_deref(),
        "append_only" => contract.append_only,
        "subscriptions" => contract.subscriptions.iter().map(subscription_descriptor_json_value).collect::<Vec<_>>(),
        "analytics_config" => contract.analytics_config.iter().map(analytics_view_descriptor_json_value).collect::<Vec<_>>(),
        "session_key" => contract.session_key.as_deref(),
        "session_gap_ms" => optional_u64_json(contract.session_gap_ms),
        "analytical_storage" => contract.analytical_storage.as_ref().map(analytical_storage_json_value),
        "graph_contract" => serde_json::to_value(&contract.graph_contract).expect("graph contract consists of JSON-compatible fields"),
        "ai_policy" => contract.ai_policy.as_ref().map(ai_policy_json_value),
        "table_def" => contract.table_def_hex.as_deref(),
    );
    if !contract.pg_publications.is_empty() {
        object.insert(
            "pg_publications".into(),
            Value::from(contract.pg_publications.as_slice()),
        );
    }
    if let (Some(column), Some(duration_ms)) = (
        contract.retention_column.as_ref(),
        contract.retention_duration_ms,
    ) {
        // Older readers ignore this policy. An inferred fallback could delete
        // rows based on a different column.
        object.insert(
            "retention_on".into(),
            json_obj!("column" => column.as_str(), "duration_ms" => duration_ms),
        );
    } else {
        object.insert(
            "retention_duration_ms".into(),
            optional_u64_json(contract.retention_duration_ms),
        );
    }
    Value::Object(object)
}

fn collection_contract_from_json_value(value: &Value) -> RdbFileResult<PhysicalCollectionContract> {
    let object = expect_object(value, "physical collection contract")?;
    let (retention_duration_ms, retention_column) = match object.get("retention_on") {
        Some(value) => {
            let policy = expect_object(value, "explicit retention policy")?;
            (
                Some(json_u64_required(policy, "duration_ms")?),
                Some(json_string_required(policy, "column")?),
            )
        }
        None => (optional_u64_field(object, "retention_duration_ms")?, None),
    };
    Ok(PhysicalCollectionContract {
        name: json_string_required(object, "name")?,
        description: optional_string_field(object, "description")?,
        description_generated: opt_bool(object, "description_generated", false),
        declared_model: json_string_required(object, "declared_model")?,
        schema_mode: json_string_required(object, "schema_mode")?,
        origin: json_string_required(object, "origin")?,
        version: json_u32_required(object, "version")?,
        created_at_unix_ms: json_u128_required(object, "created_at_unix_ms")?,
        updated_at_unix_ms: json_u128_required(object, "updated_at_unix_ms")?,
        default_ttl_ms: optional_u64_field(object, "default_ttl_ms")?,
        vector_dimension: optional_usize_field(object, "vector_dimension")?,
        vector_metric: optional_string_field(object, "vector_metric")?,
        context_index_fields: string_array_from_json(object.get("context_index_fields")),
        declared_columns: physical_array_from_json(
            object.get("declared_columns"),
            declared_column_contract_from_json_value,
        )?,
        table_def_hex: optional_string_field(object, "table_def")?,
        timestamps_enabled: opt_bool(object, "timestamps_enabled", false),
        context_index_enabled: opt_bool(object, "context_index_enabled", true),
        metrics_raw_retention_ms: optional_u64_field(object, "metrics_raw_retention_ms")?,
        pg_publications: match object.get("pg_publications") {
            Some(value) => serde_json::from_value(value.clone())
                .map_err(|err| invalid(format!("invalid publication membership: {err}")))?,
            None => Vec::new(),
        },
        metrics_rollup_policies: string_array_from_json(object.get("metrics_rollup_policies")),
        metrics_tenant_identity: optional_string_field(object, "metrics_tenant_identity")?,
        metrics_namespace: optional_string_field(object, "metrics_namespace")?,
        append_only: opt_bool(object, "append_only", false),
        subscriptions: physical_array_from_json(
            object.get("subscriptions"),
            subscription_descriptor_from_json_value,
        )?,
        analytics_config: physical_array_from_json(
            object.get("analytics_config"),
            analytics_view_descriptor_from_json_value,
        )?,
        session_key: optional_string_field(object, "session_key")?,
        session_gap_ms: optional_u64_field(object, "session_gap_ms")?,
        retention_duration_ms,
        retention_column,
        analytical_storage: opt_non_null(
            object,
            "analytical_storage",
            analytical_storage_from_json_value,
        )?,
        graph_contract: match object.get("graph_contract") {
            Some(Value::Null) | None => None,
            Some(value) => Some(
                serde_json::from_value(value.clone())
                    .map_err(|error| invalid(format!("invalid graph contract: {error}")))?,
            ),
        },
        ai_policy: opt_non_null(object, "ai_policy", ai_policy_from_json_value)?,
    })
}

fn sql_type_name_json_value(sql_type: &PhysicalSqlTypeName) -> Value {
    json_obj!(
        "name" => sql_type.name.as_str(),
        "modifiers" => sql_type.modifiers.iter().map(type_modifier_json_value).collect::<Vec<_>>(),
    )
}

fn sql_type_name_from_json_value(value: &Value) -> RdbFileResult<PhysicalSqlTypeName> {
    let object = expect_object(value, "physical sql type name")?;
    let modifiers = object
        .get("modifiers")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .map(type_modifier_from_json_value)
                .collect::<RdbFileResult<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();
    Ok(PhysicalSqlTypeName {
        name: json_string_required(object, "name")?,
        modifiers,
    })
}

fn type_modifier_json_value(modifier: &PhysicalTypeModifier) -> Value {
    match modifier {
        PhysicalTypeModifier::Number(v) => json_obj!("kind" => "number", "value" => *v),
        PhysicalTypeModifier::Ident(v) => json_obj!("kind" => "ident", "value" => v.as_str()),
        PhysicalTypeModifier::StringLiteral(v) => {
            json_obj!("kind" => "string", "value" => v.as_str())
        }
        PhysicalTypeModifier::Type(v) => {
            json_obj!("kind" => "type", "value" => sql_type_name_json_value(v))
        }
    }
}

fn type_modifier_from_json_value(value: &Value) -> RdbFileResult<PhysicalTypeModifier> {
    let object = expect_object(value, "physical type modifier")?;
    match json_string_required(object, "kind")?.as_str() {
        "number" => Ok(PhysicalTypeModifier::Number(json_u32_required(
            object, "value",
        )?)),
        "ident" => Ok(PhysicalTypeModifier::Ident(json_string_required(
            object, "value",
        )?)),
        "string" => Ok(PhysicalTypeModifier::StringLiteral(json_string_required(
            object, "value",
        )?)),
        "type" => Ok(PhysicalTypeModifier::Type(Box::new(
            sql_type_name_from_json_value(required(object, "value")?)?,
        ))),
        other => Err(invalid(format!("unsupported type modifier kind: {other}"))),
    }
}

fn snapshot_descriptor_json_value(snapshot: &SnapshotDescriptor) -> Value {
    json_obj!(
        "snapshot_id" => json_u64(snapshot.snapshot_id),
        "created_at_unix_ms" => json_u128(snapshot.created_at_unix_ms),
        "superblock_sequence" => json_u64(snapshot.superblock_sequence),
        "collection_count" => snapshot.collection_count,
        "total_entities" => snapshot.total_entities,
    )
}

fn snapshot_descriptor_from_json_value(value: &Value) -> RdbFileResult<SnapshotDescriptor> {
    let object = expect_object(value, "snapshot descriptor")?;
    Ok(SnapshotDescriptor {
        snapshot_id: json_u64_required(object, "snapshot_id")?,
        created_at_unix_ms: json_u128_required(object, "created_at_unix_ms")?,
        superblock_sequence: json_u64_required(object, "superblock_sequence")?,
        collection_count: json_usize_required(object, "collection_count")?,
        total_entities: json_usize_required(object, "total_entities")?,
    })
}

fn export_descriptor_json_value(export: &ExportDescriptor) -> Value {
    json_obj!(
        "name" => export.name.as_str(),
        "created_at_unix_ms" => json_u128(export.created_at_unix_ms),
        "snapshot_id" => optional_u64_json(export.snapshot_id),
        "superblock_sequence" => json_u64(export.superblock_sequence),
        "data_path" => export.data_path.as_str(),
        "metadata_path" => export.metadata_path.as_str(),
        "collection_count" => export.collection_count,
        "total_entities" => export.total_entities,
    )
}

fn export_descriptor_from_json_value(value: &Value) -> RdbFileResult<ExportDescriptor> {
    let object = expect_object(value, "export descriptor")?;
    Ok(ExportDescriptor {
        name: json_string_required(object, "name")?,
        created_at_unix_ms: json_u128_required(object, "created_at_unix_ms")?,
        snapshot_id: opt_u64_lossy(object, "snapshot_id"),
        superblock_sequence: json_u64_required(object, "superblock_sequence")?,
        data_path: json_string_required(object, "data_path")?,
        metadata_path: json_string_required(object, "metadata_path")?,
        collection_count: json_usize_required(object, "collection_count")?,
        total_entities: json_usize_required(object, "total_entities")?,
    })
}

fn graph_projection_json_value(projection: &PhysicalGraphProjection) -> Value {
    json_obj!(
        "name" => projection.name.as_str(),
        "created_at_unix_ms" => json_u128(projection.created_at_unix_ms),
        "updated_at_unix_ms" => json_u128(projection.updated_at_unix_ms),
        "state" => projection.state.as_str(),
        "source" => projection.source.as_str(),
        "node_labels" => projection.node_labels.as_slice(),
        "node_types" => projection.node_types.as_slice(),
        "edge_labels" => projection.edge_labels.as_slice(),
        "last_materialized_sequence" => optional_u64_json(projection.last_materialized_sequence),
    )
}

fn graph_projection_from_json_value(value: &Value) -> RdbFileResult<PhysicalGraphProjection> {
    let object = expect_object(value, "graph projection")?;
    Ok(PhysicalGraphProjection {
        name: json_string_required(object, "name")?,
        created_at_unix_ms: json_u128_required(object, "created_at_unix_ms")?,
        updated_at_unix_ms: json_u128_required(object, "updated_at_unix_ms")?,
        state: opt_str_or(object, "state", "declared"),
        source: json_string_required(object, "source")?,
        node_labels: string_array_from_json(object.get("node_labels")),
        node_types: string_array_from_json(object.get("node_types")),
        edge_labels: string_array_from_json(object.get("edge_labels")),
        last_materialized_sequence: opt_u64_lossy(object, "last_materialized_sequence"),
    })
}

fn analytics_job_json_value(job: &PhysicalAnalyticsJob) -> Value {
    json_obj!(
        "id" => job.id.as_str(),
        "kind" => job.kind.as_str(),
        "state" => job.state.as_str(),
        "projection" => job.projection.as_deref(),
        "created_at_unix_ms" => json_u128(job.created_at_unix_ms),
        "updated_at_unix_ms" => json_u128(job.updated_at_unix_ms),
        "last_run_sequence" => optional_u64_json(job.last_run_sequence),
        "metadata" => string_map_json(&job.metadata),
    )
}

fn analytics_job_from_json_value(value: &Value) -> RdbFileResult<PhysicalAnalyticsJob> {
    let object = expect_object(value, "analytics job")?;
    Ok(PhysicalAnalyticsJob {
        id: json_string_required(object, "id")?,
        kind: json_string_required(object, "kind")?,
        state: json_string_required(object, "state")?,
        projection: opt_str_lossy(object, "projection"),
        created_at_unix_ms: json_u128_required(object, "created_at_unix_ms")?,
        updated_at_unix_ms: json_u128_required(object, "updated_at_unix_ms")?,
        last_run_sequence: opt_u64_lossy(object, "last_run_sequence"),
        metadata: string_map_from_json(object.get("metadata")),
    })
}

fn tree_definition_json_value(definition: &PhysicalTreeDefinition) -> Value {
    json_obj!(
        "collection" => definition.collection.as_str(),
        "name" => definition.name.as_str(),
        "root_id" => json_u64(definition.root_id),
        "default_max_children" => definition.default_max_children,
        "ordered_children" => definition.ordered_children,
        "ownership" => definition.ownership.as_str(),
        "auto_fix_mode" => definition.auto_fix_mode.as_str(),
        "created_at_unix_ms" => json_u128(definition.created_at_unix_ms),
        "updated_at_unix_ms" => json_u128(definition.updated_at_unix_ms),
    )
}

fn tree_definition_from_json_value(value: &Value) -> RdbFileResult<PhysicalTreeDefinition> {
    let object = expect_object(value, "tree definition")?;
    Ok(PhysicalTreeDefinition {
        collection: json_string_required(object, "collection")?,
        name: json_string_required(object, "name")?,
        root_id: json_u64_required(object, "root_id")?,
        default_max_children: json_usize_required(object, "default_max_children")?,
        ordered_children: opt_bool(object, "ordered_children", true),
        ownership: opt_str_or(object, "ownership", "owned"),
        auto_fix_mode: opt_str_or(object, "auto_fix_mode", "conservative"),
        created_at_unix_ms: json_u128_required(object, "created_at_unix_ms")?,
        updated_at_unix_ms: json_u128_required(object, "updated_at_unix_ms")?,
    })
}

fn index_state_json_value(index: &PersistedPhysicalIndexState) -> Value {
    json_obj!(
        "name" => index.name.as_str(),
        "kind" => index.kind.as_str(),
        "collection" => index.collection.as_deref(),
        "enabled" => index.enabled,
        "entries" => index.entries,
        "estimated_memory_bytes" => json_u64(index.estimated_memory_bytes),
        "last_refresh_ms" => index.last_refresh_ms.map(json_u128),
        "backend" => index.backend.as_str(),
        "artifact_kind" => index.artifact_kind.as_deref(),
        "artifact_root_page" => index.artifact_root_page,
        "artifact_checksum" => optional_u64_json(index.artifact_checksum),
        "build_state" => index.build_state.as_str(),
    )
}

fn index_state_from_json_value(value: &Value) -> RdbFileResult<PersistedPhysicalIndexState> {
    let object = expect_object(value, "physical index state")?;
    Ok(PersistedPhysicalIndexState {
        name: json_string_required(object, "name")?,
        kind: json_string_required(object, "kind")?,
        collection: opt_str_lossy(object, "collection"),
        enabled: json_bool_required(object, "enabled")?,
        entries: json_usize_required(object, "entries")?,
        estimated_memory_bytes: json_u64_required(object, "estimated_memory_bytes")?,
        last_refresh_ms: opt_u128_lossy(object, "last_refresh_ms"),
        backend: json_string_required(object, "backend")?,
        artifact_kind: opt_str_lossy(object, "artifact_kind"),
        artifact_root_page: object
            .get("artifact_root_page")
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok()),
        artifact_checksum: opt_u64_lossy(object, "artifact_checksum"),
        build_state: opt_str_or(object, "build_state", "unknown"),
    })
}

#[cfg(test)]
mod tests;
