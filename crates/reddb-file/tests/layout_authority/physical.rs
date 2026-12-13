use crate::common::*;

#[test]
fn server_does_not_redeclare_physical_metadata_core_json_format() {
    let server = read_rel("crates/reddb-server/src/physical/json_codec.rs");
    let server_non_test = non_test_source(&server);
    let file = format!(
        "{}\n{}\n{}",
        read_rel("crates/reddb-file/src/physical_metadata.rs"),
        read_rel("crates/reddb-file/src/physical_metadata/json_helpers.rs"),
        read_rel("crates/reddb-file/src/physical_metadata/hypertable_codec.rs"),
    );

    assert_forbids_all(
        server_non_test,
        &[
            "\"collection_roots\"",
            "\"free_set\"",
            "\"object_key\"",
            "\"snapshot_min\"",
            "\"snapshot_max\"",
            "\"oldest\"",
            "\"newest\"",
            "\"checksum\"",
            "\"node_labels\"",
            "\"edge_labels\"",
            "\"last_materialized_sequence\"",
            "\"last_run_sequence\"",
            "\"default_max_children\"",
            "\"auto_fix_mode\"",
            "\"estimated_memory_bytes\"",
            "\"artifact_root_page\"",
            "\"artifact_checksum\"",
            "\"start_ns\"",
            "\"end_ns_exclusive\"",
            "\"columnar_page\"",
            "\"page_id\"",
            "unsupported manifest event kind",
            "superblock.roots",
        ],
        "physical metadata JSON field contract belongs in reddb-file",
    );
    let codecs = [
        "encode_physical_superblock_json",
        "decode_physical_superblock_json",
        "encode_physical_manifest_event_json",
        "decode_physical_manifest_event_json",
        "encode_physical_snapshot_descriptor_json",
        "decode_physical_snapshot_descriptor_json",
        "encode_physical_export_descriptor_json",
        "decode_physical_export_descriptor_json",
        "encode_physical_graph_projection_json",
        "decode_physical_graph_projection_json",
        "encode_physical_analytics_job_json",
        "decode_physical_analytics_job_json",
        "encode_physical_tree_definition_json",
        "decode_physical_tree_definition_json",
        "encode_persisted_physical_index_state_json",
        "decode_persisted_physical_index_state_json",
        "encode_persisted_physical_hypertable_json",
        "decode_persisted_physical_hypertable_json",
    ];
    assert_contains_all(&file, &codecs, "reddb-file physical metadata JSON codecs");
    assert_contains_all(
        &file,
        &[
            "\"collection_roots\"",
            "\"snapshot_min\"",
            "\"checksum\"",
            "\"node_labels\"",
            "\"last_run_sequence\"",
            "\"default_max_children\"",
            "\"estimated_memory_bytes\"",
            "\"columnar_page\"",
            "\"page_id\"",
        ],
        "reddb-file physical metadata JSON fields",
    );
    for codec in codecs {
        assert!(
            server.contains(&format!("reddb_file::{codec}")),
            "server physical JSON codec should delegate through reddb_file::{codec}"
        );
    }
    assert_contains_all(
        &server,
        &["file_json_to_server_json"],
        "server physical JSON adapter",
    );
}

#[test]
fn server_uses_reddb_file_for_physical_metadata_paths() {
    let text = read_rel("crates/reddb-server/src/physical/metadata_file.rs");
    let registry = read_rel("crates/reddb-server/src/storage/unified/devx/reddb/impl_registry.rs");

    assert_forbids_all(
        &text,
        &[
            ".meta.json",
            ".meta.rdbx",
            ".seq-{sequence:020}",
            ".export.",
            "sanitize_export_name",
            "fs::read_dir",
            "starts_with(&prefix)",
            "fs::copy(",
            "fs::remove_file(path)",
        ],
        "physical metadata filename/journal contracts belong in reddb-file",
    );
    assert_contains_all(
        &text,
        &[
            "reddb_file::layout::physical_metadata_json_path",
            "reddb_file::layout::physical_metadata_binary_path",
            "reddb_file::layout::physical_metadata_journal_path",
            "reddb_file::layout::physical_export_data_path",
            "reddb_file::list_physical_metadata_journal_paths",
            "reddb_file::prune_physical_metadata_journal_paths",
            "reddb_file::read_physical_metadata_document",
            "reddb_file::write_physical_metadata_json_document",
            "reddb_file::write_physical_metadata_binary_document",
            "reddb_file::copy_physical_metadata_binary_to_journal",
        ],
        "physical metadata pathing should route through reddb-file",
    );
    assert_contains_all(
        &registry,
        &["reddb_file::copy_physical_export_data_file"],
        "physical export copy",
    );
    assert_forbids_all(
        &registry,
        &["fs::copy(path, &export_data_path)"],
        "physical export copy belongs in reddb-file",
    );
}

#[test]
fn server_does_not_own_physical_metadata_document_codec() {
    let text = read_rel("crates/reddb-server/src/physical/metadata_file.rs");
    let json_codec_non_test = read_non_test("crates/reddb-server/src/physical/json_codec.rs");
    let catalog_codec = read_rel("crates/reddb-engine/src/catalog/codec.rs");
    let runtime_codecs = format!("{json_codec_non_test}\n{catalog_codec}");
    let file = read_rel("crates/reddb-file/src/physical_metadata.rs");

    assert_contains_all(
        &json_codec_non_test,
        &["pub(super) use reddb_engine::catalog::codec::*;"],
        "json_codec reexport",
    );
    for moved in [
        "collection_contract_to_json",
        "declared_column_contract_to_json",
        "analytical_storage_to_json",
        "subscription_descriptor_to_json",
        "analytics_view_descriptor_to_json",
    ] {
        assert!(!json_codec_non_test.contains(&format!("fn {moved}")));
        assert!(catalog_codec.contains(&format!("pub fn {moved}")));
    }

    assert_forbids_all(
        &text,
        &[
            "fs::read_to_string(path)",
            "fs::read(path)",
            "fs::write(path, text)",
            "fs::write(path, bytes)",
            "from_slice::<JsonValue>",
            "to_vec(&self.to_json_value())",
            "root.insert(",
            "\"protocol_version\".to_string()",
            "\"generated_at_unix_ms\".to_string()",
            "\"last_loaded_from\".to_string()",
            "\"last_healed_at_unix_ms\".to_string()",
            "\"manifest_events\".to_string()",
            "\"collection_ttl_defaults_ms\".to_string()",
            "json_required(object, \"manifest\")",
            "json_required(object, \"catalog\")",
            "json_required(object, \"superblock\")",
            "json_required(object, \"snapshots\")",
        ],
        "physical metadata document codec belongs in reddb-file",
    );
    assert_contains_all(
        &file,
        &[
            "PhysicalMetadataDocumentEnvelope",
            "encode_physical_metadata_document_root_json",
            "decode_physical_metadata_document_root_json",
            "PhysicalSchemaManifest",
            "PhysicalSchemaOptions",
            "PhysicalCatalogSnapshot",
            "PhysicalCatalogCollectionStats",
            "PhysicalAnalyticalStorageConfig",
            "PhysicalSubscriptionDescriptor",
            "PhysicalAnalyticsViewDescriptor",
            "PhysicalDeclaredColumnContract",
            "PhysicalCollectionContract",
            "PhysicalSqlTypeName",
            "PhysicalTypeModifier",
            "encode_physical_schema_manifest_json",
            "decode_physical_schema_manifest_json",
            "encode_physical_catalog_snapshot_json",
            "decode_physical_catalog_snapshot_json",
            "encode_physical_analytical_storage_json",
            "decode_physical_analytical_storage_json",
            "encode_physical_subscription_descriptor_json",
            "decode_physical_subscription_descriptor_json",
            "encode_physical_analytics_view_descriptor_json",
            "decode_physical_analytics_view_descriptor_json",
            "encode_physical_declared_column_contract_json",
            "decode_physical_declared_column_contract_json",
            "encode_physical_collection_contract_json",
            "decode_physical_collection_contract_json",
            "\"protocol_version\"",
            "\"manifest_events\"",
            "\"collection_ttl_defaults_ms\"",
            "\"stats_by_collection\"",
            "\"total_entities\"",
            "\"total_collections\"",
            "\"columnar\"",
            "\"time_key\"",
            "\"order_by_key\"",
            "\"target_queue\"",
            "\"ops_filter\"",
            "\"redact_fields\"",
            "\"all_tenants\"",
            "\"max_iterations\"",
            "\"tolerance\"",
            "\"data_type\"",
            "\"sql_type\"",
            "\"enum_variants\"",
            "\"decimal_precision\"",
            "\"declared_model\"",
            "\"schema_mode\"",
            "\"context_index_enabled\"",
            "\"metrics_raw_retention_ms\"",
            "\"analytics_config\"",
            "\"table_def\"",
        ],
        "reddb-file should own physical metadata document root",
    );
    assert_forbids_all(
        &runtime_codecs,
        &[
            "\"durability_mode\".to_string()",
            "\"group_commit_window_ms\".to_string()",
            "\"group_commit_max_statements\".to_string()",
            "\"group_commit_max_wal_bytes\".to_string()",
            "\"snapshot_retention\".to_string()",
            "\"export_retention\".to_string()",
            "\"capabilities\".to_string()",
            "expect_object(value, \"manifest\")",
            "json_required(object, \"options\")",
            "\"stats_by_collection\".to_string()",
            "\"total_entities\".to_string()",
            "\"total_collections\".to_string()",
            "json_required(object, \"stats_by_collection\")",
            "json_usize_required(entry, \"entities\")",
            "json_usize_required(object, \"total_entities\")",
            "\"columnar\".to_string()",
            "\"time_key\".to_string()",
            "\"order_by_key\".to_string()",
            "expect_object(value, \"analytical_storage\")",
            "\"target_queue\".to_string()",
            "\"ops_filter\".to_string()",
            "\"redact_fields\".to_string()",
            "\"all_tenants\".to_string()",
            "expect_object(value, \"subscription_descriptor\")",
            "\"max_iterations\".to_string()",
            "\"tolerance\".to_string()",
            "expect_object(value, \"analytics_view_descriptor\")",
            "\"data_type\".to_string()",
            "\"sql_type\".to_string()",
            "\"enum_variants\".to_string()",
            "\"decimal_precision\".to_string()",
            "expect_object(value, \"declared_column_contract\")",
            "expect_object(value, \"type_modifier\")",
            "unsupported type modifier kind",
            "\"declared_model\".to_string()",
            "\"schema_mode\".to_string()",
            "\"context_index_enabled\".to_string()",
            "\"metrics_raw_retention_ms\".to_string()",
            "\"analytics_config\".to_string()",
            "\"table_def\".to_string()",
            "expect_object(value, \"collection_contract\")",
        ],
        "physical metadata fragment codec belongs in reddb-file",
    );
    assert_contains_all(
        &runtime_codecs,
        &[
            "encode_physical_schema_manifest_json",
            "decode_physical_schema_manifest_json",
            "encode_physical_catalog_snapshot_json",
            "decode_physical_catalog_snapshot_json",
            "encode_physical_analytical_storage_json",
            "decode_physical_analytical_storage_json",
            "encode_physical_subscription_descriptor_json",
            "decode_physical_subscription_descriptor_json",
            "schema_manifest_to_persisted",
            "schema_manifest_from_persisted",
            "catalog_to_persisted",
            "catalog_from_persisted",
            "analytical_storage_to_persisted",
            "analytical_storage_from_persisted",
            "subscription_descriptor_to_persisted",
            "subscription_descriptor_from_persisted",
            "encode_physical_analytics_view_descriptor_json",
            "decode_physical_analytics_view_descriptor_json",
            "analytics_view_descriptor_to_persisted",
            "analytics_view_descriptor_from_persisted",
            "encode_physical_declared_column_contract_json",
            "decode_physical_declared_column_contract_json",
            "declared_column_contract_to_persisted",
            "declared_column_contract_from_persisted",
            "encode_physical_collection_contract_json",
            "decode_physical_collection_contract_json",
            "collection_contract_to_persisted",
            "collection_contract_from_persisted",
        ],
        "runtime physical metadata adapters should route through reddb-file",
    );
}

#[test]
fn server_does_not_own_physical_manifest_block_reference_contract() {
    let helpers = read_rel("crates/reddb-server/src/physical/helpers.rs");
    assert_forbids_all(
        &helpers,
        &[
            "fn manifest_block_reference",
            "checksum: ((root as u128) << 64) | sequence as u128",
            "\"__system__\".to_string()",
            "format!(\"superblock:{sequence}\")",
        ],
        "physical manifest reference contracts belong in reddb-file",
    );
    assert_contains_all(
        &helpers,
        &[
            "reddb_file::physical_manifest_block_reference",
            "reddb_file::physical_superblock_checkpoint_event",
        ],
        "server physical metadata helpers",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/physical_metadata/types.rs"),
        &[
            "pub const PHYSICAL_SYSTEM_COLLECTION",
            "pub fn physical_manifest_block_reference",
            "pub fn physical_superblock_object_key",
            "pub fn physical_superblock_checkpoint_event",
        ],
        "reddb-file physical_metadata/types.rs",
    );
}

#[test]
fn server_does_not_redeclare_shm_file_format() {
    let text = read_rel("crates/reddb-server/src/physical/shm.rs");
    assert_forbids_all(
        &text,
        &[
            "<data>.shm",
            "pub const SHM_MAGIC",
            "pub const SHM_VERSION",
            "pub const SHM_HEADER_SIZE",
            "pub const SHM_FILE_SIZE",
            "pub struct ShmHeader",
            "fn fold_checksum",
            "[0u8; SHM_HEADER_SIZE]",
            ".encode()",
            "ShmHeader::decode",
        ],
        "SHM binary file format belongs in reddb-file",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/layout.rs"),
        &["pub fn shm_path", "SHM_FILE_SUFFIX"],
        "layout.rs SHM",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/shm.rs"),
        &["layout::shm_path"],
        "shm.rs",
    );
    assert_contains_all(
        &text,
        &[
            "pub use reddb_file::{ShmHeader",
            "reddb_file::initialize_shm_file",
            "reddb_file::read_shm_header_from_file",
            "reddb_file::write_shm_header_to_file",
        ],
        "server SHM runtime",
    );
}

#[test]
fn server_does_not_own_spill_file_format() {
    let server = read_non_test("crates/reddb-server/src/storage/cache/spill.rs");
    assert_forbids_all(
        &server,
        &[
            "reddb-spill",
            "e == \"spill\"",
            "b\"SPIL\"",
            "write_all(&[2u8])",
            "checksum.to_le_bytes()",
            "data.len() as u64).to_le_bytes()",
            "u32::from_le_bytes(checksum_bytes)",
            "u64::from_le_bytes(size_bytes)",
            "version[0]",
            "wrapping_add(b as u32)",
            "crc32::crc32",
        ],
        "spill file frame belongs in reddb-file",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/spill.rs"),
        &[
            "DEFAULT_SPILL_DIR_NAME",
            "SPILL_FILE_EXTENSION",
            "default_spill_dir",
            "is_spill_file_path",
            "SPILL_FILE_MAGIC",
            "SPILL_FILE_HEADER_LEN",
            "encode_spill_file_frame",
            "decode_spill_file_frame",
            "spill_file_name",
        ],
        "reddb-file spill.rs",
    );
    assert_contains_all(
        &server,
        &[
            "reddb_file::default_spill_dir",
            "reddb_file::is_spill_file_path",
            "reddb_file::encode_spill_file_frame",
            "reddb_file::decode_spill_file_frame",
            "reddb_file::spill_file_name",
        ],
        "server spill.rs",
    );
}
