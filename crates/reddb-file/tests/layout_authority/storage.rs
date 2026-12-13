use crate::common::*;

#[test]
fn reddb_file_source_modules_stay_under_two_thousand_lines() {
    for path in rust_files_under(&repo_root().join("crates/reddb-file/src")) {
        let line_count = read(&path).lines().count();
        assert!(
            line_count <= 2_000,
            "{} has {line_count} lines; split file-contract modules before adding more authority",
            path.display()
        );
    }
}

#[test]
fn server_uses_reddb_file_for_unified_wal_paths() {
    assert_files_forbid(
        &[
            "crates/reddb-server/src/storage/unified/store/commit.rs",
            "crates/reddb-server/src/storage/unified/store/impl_pages.rs",
            "crates/reddb-server/src/runtime/impl_dml.rs",
            "crates/reddb-server/src/storage/layout.rs",
            "crates/reddb-server/src/storage/engine/database.rs",
            "crates/reddb-server/src/storage/engine/pager.rs",
            "crates/reddb-server/src/physical/shm.rs",
            "crates/reddb-server/src/storage/unified/store/impl_file.rs",
            "crates/reddb-server/src/storage/wal/append_coordinator.rs",
            "crates/reddb-server/src/storage/wal/reader.rs",
            "crates/reddb-server/src/storage/wal/writer.rs",
            "crates/reddb-server/src/storage/wal/group_commit.rs",
        ],
        &[
            "wal_path_for_db",
            "rb_commit_coord_",
            "rb_wal_coord_",
            "rb_wal_reader_",
            "rb_wal_writer_",
            "rb_group_commit_",
            "with_extension(\"rdb-uwal\")",
            "with_extension(\"rdb-wal\")",
            "with_extension(\"rdb-tmp\")",
            "set_extension(\"wal\")",
            "with_extension(\"shm\")",
        ],
        "must call reddb_file::layout",
    );
    assert_files_require(
        &[
            "crates/reddb-server/src/storage/wal/reader.rs",
            "crates/reddb-server/src/storage/wal/writer.rs",
        ],
        &["reddb_file::layout::wal_component_temp_path"],
        "WAL component temp paths",
    );
    assert_contains_all(
        &read_rel("crates/reddb-server/src/storage/wal/append_coordinator.rs"),
        &["reddb_file::layout::wal_component_unique_temp_path"],
        "WAL coordinator temp path",
    );
}

#[test]
fn server_uses_reddb_file_for_pager_shadow_sidecar_groups() {
    let files = [
        "crates/reddb-server/src/storage/engine/btree.rs",
        "crates/reddb-server/src/storage/engine/overflow.rs",
        "crates/reddb-server/src/storage/engine/btree/value_layout.rs",
    ];
    assert_files_forbid(
        &files,
        &["[\"-hdr\", \"-meta\", \"-dwb\"]"],
        "pager shadow sidecar groups",
    );
    assert_files_require(
        &files,
        &["reddb_file::layout::pager_shadow_sidecar_paths"],
        "pager shadow sidecar groups",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/layout.rs"),
        &["pub fn pager_shadow_sidecar_paths"],
        "layout.rs",
    );
}

#[test]
fn server_does_not_own_unified_store_wal_action_frame() {
    let native = read_rel("crates/reddb-server/src/storage/unified/store/commit.rs");
    let shared = read_rel("crates/reddb-engine/src/storage/store_wal.rs");
    let forbidden = [
        "const STORE_WAL_VERSION",
        "store wal action too short",
        "unsupported store wal version",
        "unsupported store wal action tag",
        "bulk upsert wal action: missing record count",
        "refresh collection wal action: missing record count",
        "fn write_string(",
        "fn write_bytes(",
        "fn read_string(",
        "fn read_bytes(",
    ];
    assert_forbids_all(&native, &forbidden, "native WAL action frame");
    assert_forbids_all(&shared, &forbidden, "shared WAL action frame");
    assert_contains_all(
        &shared,
        &[
            "reddb_file::encode_store_wal_action_frame",
            "reddb_file::decode_store_wal_action_frame",
            "reddb_file::StoreWalActionFrame",
        ],
        "UnifiedStore WAL action frame",
    );
    assert_contains_all(
        &native,
        &[
            "pub(crate) use reddb_engine::storage::store_wal::StoreWalAction;",
            "reddb_engine::storage::store_wal::apply_replayed_action(",
        ],
        "native store replay dispatcher",
    );
}

#[test]
fn server_does_not_own_native_store_atomic_publish() {
    let text = read_rel("crates/reddb-server/src/storage/unified/store/impl_file.rs");
    assert_forbids_all(
        &text,
        &[
            "reddb_file::temp_path(path)",
            "File::create(&tmp_path)",
            "BufWriter::new(file)",
            "writer.get_ref().sync_all()",
            "std::fs::rename(&tmp_path, path)",
            "File::open(parent)",
            "dir.sync_all()",
        ],
        "native store atomic publish belongs in reddb-file",
    );
    assert_contains_all(
        &text,
        &["reddb_file::write_native_store_bytes_atomically(path, &buf)"],
        "UnifiedStore::save_to_file",
    );
}

#[test]
fn server_does_not_own_main_wal_file_header() {
    assert_files_forbid(
        &[
            "crates/reddb-server/src/storage/wal/mod.rs",
            "crates/reddb-server/src/storage/wal/record.rs",
            "crates/reddb-server/src/storage/wal/reader.rs",
            "crates/reddb-server/src/storage/wal/writer.rs",
        ],
        &[
            "pub const WAL_MAGIC",
            "pub const WAL_VERSION",
            "pub const WAL_VERSION_V2",
            "RDBW",
            "Version (1 byte)",
            "Reserved (3 bytes)",
            "CRC32 checksum",
            "extend_from_slice(WAL_MAGIC)",
            "push(WAL_VERSION)",
            "Invalid WAL magic bytes",
            "const WAL_SEGMENT_BYTES",
            "fn next_wal_segment_boundary",
        ],
        "WAL file header contracts belong in reddb-file",
    );
    assert_contains_all(
        &read_rel("crates/reddb-server/src/storage/wal/reader.rs"),
        &["reddb_file::decode_wal_file_header"],
        "WAL reader",
    );
    assert_contains_all(
        &read_rel("crates/reddb-server/src/storage/wal/writer.rs"),
        &[
            "reddb_file::encode_wal_file_header",
            "reddb_file::next_main_wal_segment_boundary",
            "reddb_file::MAIN_WAL_SEGMENT_BYTES",
        ],
        "WAL writer",
    );
}

#[test]
fn server_does_not_own_main_wal_record_frame() {
    let non_test = read_non_test("crates/reddb-server/src/storage/wal/record.rs");
    assert_forbids_all(
        &non_test,
        &[
            "pub enum RecordType",
            "pub enum Compression",
            "COMPRESS_THRESHOLD",
            "crc32_update",
            "fn crc32",
            "WAL record checksum mismatch",
            "Unknown WAL compression algorithm",
            "WAL zstd decompress failed",
            "Invalid record type",
        ],
        "main WAL record frame belongs in reddb-file",
    );
    assert_contains_all(
        &non_test,
        &[
            "reddb_file::MainWalRecordType",
            "decode_main_wal_record_frame",
            "encode_main_wal_record_frame_into",
            "MainWalRecordFrame",
        ],
        "main WAL record frame routing",
    );
}

#[test]
fn server_wal_record_tests_do_not_assert_physical_tags() {
    let text = read_rel("crates/reddb-server/src/storage/wal/record.rs");
    let test_source = text.split("#[cfg(test)]").nth(1).unwrap_or("");
    assert_forbids_all(
        test_source,
        &[
            "RecordType::from_u8(",
            "encoded[0]",
            "Type (1)",
            "WAL_FILE_VERSION_V2",
            "WAL_FILE_MAGIC",
            "assert_eq!(WAL_FILE_VERSION",
            "crc32fast::Hasher",
        ],
        "server WAL tests should not assert persisted WAL byte contracts",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/wal_record.rs"),
        &[
            "main_wal_record_types_are_stable",
            "main_wal_record_accepts_legacy_v2_without_term",
            "main_wal_record_compresses_and_decompresses_page_writes",
        ],
        "reddb-file WAL byte-contract tests",
    );
}

#[test]
fn server_checkpoint_tests_do_not_assert_wal_physical_sizes() {
    let text = read_rel("crates/reddb-server/src/storage/wal/checkpoint.rs");
    let test_source = text.split("#[cfg(test)]").nth(1).unwrap_or("");
    assert_forbids_all(
        test_source,
        &[
            "Header (8 bytes)",
            "Checkpoint record (1 + 8 + 4",
            "WAL should be truncated, but size",
            "fs::metadata(&wal_path).unwrap().len()",
            "dir.join(\"test.wal\")",
        ],
        "server checkpoint tests should assert WAL semantics, not byte sizes",
    );
    assert_contains_all(
        test_source,
        &[
            "reddb_file::layout::wal_component_temp_path",
            "WalRecord::Checkpoint",
            "lsn: result.checkpoint_lsn",
        ],
        "server checkpoint tests",
    );
}

#[test]
fn server_wal_tests_use_reddb_file_temp_wal_names() {
    let forbidden = [
        "dir.join(\"test.wal\")",
        "dir.join(\"ro_durable.wal\")",
        "dir.join(\"ro_size.wal\")",
        "dir.join(\"ro_state.wal\")",
        "dir.join(\"rw_after_ro.wal\")",
        "temp_dir.join(\"test.wal\")",
        "temp_dir.join(\"downloaded.wal\")",
    ];
    for file in [
        "crates/reddb-server/src/storage/wal/mod.rs",
        "crates/reddb-server/src/storage/wal/archiver.rs",
        "crates/reddb-server/src/storage/wal/checkpoint.rs",
        "crates/reddb-server/src/storage/wal/transaction.rs",
    ] {
        let text = read_rel(file);
        let test_source = text.split("#[cfg(test)]").nth(1).unwrap_or("");
        assert_forbids_all(test_source, &forbidden, &format!("{file} WAL fixtures"));
        assert_contains_all(
            test_source,
            &["reddb_file::layout::wal_component_temp_path"],
            file,
        );
    }
}

#[test]
fn server_does_not_own_transaction_wal_record_envelope() {
    assert_not_exists(
        "crates/reddb-server/src/storage/transaction/log.rs",
        "retired server transaction WAL implementation must stay removed",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/layout.rs"),
        &[
            "pub const TRANSACTION_WAL_FILE_NAME",
            "pub fn default_transaction_wal_path",
        ],
        "reddb-file layout transaction WAL",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/transaction_wal.rs"),
        &[
            "pub struct TransactionWalRecordFrame",
            "pub fn encode_transaction_wal_record_frame",
            "pub fn decode_transaction_wal_record_frame",
            "pub fn transaction_wal_record_encoded_len",
            "pub enum TransactionWalEntryPayload",
            "pub fn encode_transaction_wal_entry_payload",
            "pub fn decode_transaction_wal_entry_payload",
        ],
        "reddb-file transaction_wal.rs",
    );
}

#[test]
fn server_source_does_not_embed_owned_file_suffixes() {
    let root = repo_root();
    let forbidden = [
        ".redwal",
        ".rdb-dwb",
        ".rdb-meta",
        ".rdb-hdr",
        "wal.log",
        "rdb-wal",
        "rdb-uwal",
        "with_extension(\"rdb-uwal\")",
        "with_extension(\"rdb-wal\")",
        "with_extension(\"rdb-hdr\")",
        "with_extension(\"rdb-meta\")",
        "with_extension(\"rdb-dwb\")",
        "set_extension(\"wal\")",
        "with_extension(\"shm\")",
        "push(\"-hdr\")",
        "push(\"-meta\")",
        "push(\"-dwb\")",
    ];
    for path in rust_files_under(&root.join("crates/reddb-server/src"))
        .into_iter()
        .chain(rust_files_under(&root.join("crates/reddb-server/tests")))
    {
        assert_forbids_all(
            &read(&path),
            &forbidden,
            &format!("{} file suffixes", path.display()),
        );
    }
}

#[test]
fn database_open_restores_dwb_zone_before_wal_replay() {
    let database = read_rel("crates/reddb-server/src/storage/engine/database.rs");
    let pager_open = database
        .find("Pager::open(&path, pager_config)")
        .expect("pager open");
    let wal_replay = database
        .find("Checkpointer::recover(&pager, &wal_path)")
        .expect("WAL recovery");
    assert!(
        pager_open < wal_replay,
        "Pager::open restores DWB zone before WAL replay"
    );
}

#[test]
fn tiered_layout_matrix_lives_in_reddb_file_tests() {
    assert_contains_all(
        &read_rel("crates/reddb-file/tests/storage_layout.rs"),
        &[
            "use reddb_file::{",
            "standard_layout_is_default_and_derives_stable_sidecar_paths",
        ],
        "tiered layout contract tests",
    );
    assert_not_exists(
        "crates/reddb-server/tests/storage_layout.rs",
        "server must not own tiered layout test",
    );
}

#[test]
fn embedded_rdb_artifact_contract_tests_live_in_reddb_file() {
    let required = [
        "open_falls_back_to_older_superblock_when_newer_copy_is_invalid",
        "manifest_bit_rot_fails_the_open_didactically_instead_of_falling_back",
        "embedded_wal_frames_are_versioned_ordered_and_chained",
        "embedded_snapshot_crash_injection_preserves_published_snapshot",
    ];
    assert_contains_all(
        &read_rel("crates/reddb-file/tests/embedded_rdb_artifact.rs"),
        &required,
        "reddb-file embedded tests",
    );
    assert_forbids_all(
        &read_rel("crates/reddb-server/tests/embedded_rdb_skeleton.rs"),
        &required,
        "server embedded tests",
    );
}

#[test]
fn server_runtime_uses_file_owned_default_database_path() {
    let runtime_files = [
        "crates/reddb-server/src/engine.rs",
        "crates/reddb-server/src/storage/unified/devx/reddb/impl_core_a.rs",
    ];
    assert_files_forbid(
        &runtime_files,
        &["resolved_path(\"data.rdb\")"],
        "default database path",
    );
    assert_files_require(
        &runtime_files,
        &["reddb_file::default_database_path()"],
        "default database path",
    );
    let cli = read_rel("crates/reddb-server/src/cli/commands.rs");
    assert_forbids_all(
        &cli,
        &[".with_default(\"/var/lib/reddb/data.rdb\")"],
        "service CLI default",
    );
    assert_contains_all(
        &cli,
        &["reddb_file::DEFAULT_SERVICE_DATABASE_PATH"],
        "service CLI default",
    );
}

#[test]
fn server_does_not_redeclare_tiered_layout_contracts() {
    let server = read_rel("crates/reddb-server/src/storage/layout.rs");
    let file = read_rel("crates/reddb-file/src/layout.rs");
    assert_forbids_all(
        &server,
        &[
            "pub enum StorageLayout",
            "pub struct LayoutOverrides",
            "pub enum LogDestination",
            "pub struct LogRoutingOverrides",
            "pub struct LayoutToggles",
            "pub struct TieredLayoutPaths",
            "support_dir.join(\"snapshots\")",
            "support_dir.join(\"indexes\")",
            "support_dir.join(\"cache\")",
            "support_dir.join(\"blobs\")",
            "support_dir.join(\"metrics\")",
            "support_dir.join(\"logs\")",
        ],
        "tiered layout contracts belong in reddb-file",
    );
    assert_contains_all(
        &file,
        &[
            "pub enum StorageLayout",
            "pub struct LayoutOverrides",
            "pub enum LogDestination",
            "pub struct TieredLayoutPaths",
            "support_dir.join(\"snapshots\")",
            "support_dir.join(\"logs\")",
        ],
        "reddb-file layout.rs",
    );
    assert_contains_all(
        &server,
        &["pub use reddb_file::{"],
        "server storage::layout compatibility reexport",
    );
}

#[test]
fn server_uses_reddb_file_for_audit_log_paths() {
    let non_test_log = read_non_test("crates/reddb-server/src/runtime/audit_log.rs");
    let non_test_query = read_non_test("crates/reddb-server/src/runtime/audit_query.rs");
    assert_forbids_all(
        &non_test_log,
        &[
            "parent.join(\".audit.log\")",
            "unwrap_or(\".audit.log\")",
            "format!(\"{stem}.{ts}\")",
            "format!(\"{stem}.{ts}.zst\")",
            "std::fs::rename(active",
            "zstd::bulk::compress",
            "std::fs::remove_file(&plain)",
        ],
        "audit log path contracts",
    );
    assert_contains_all(
        &non_test_log,
        &[
            "reddb_file::layout::legacy_audit_log_path",
            "reddb_file::rotate_audit_log",
        ],
        "audit log routing",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/audit_log.rs"),
        &[
            "pub fn rotate_audit_log",
            "crate::layout::audit_log_rotated_plain_path",
            "crate::layout::audit_log_rotated_compressed_path",
            "zstd::bulk::compress",
        ],
        "reddb-file audit_log.rs",
    );
    assert_forbids_all(
        &non_test_query,
        &[
            "unwrap_or(\".audit.log\")",
            "trim_end_matches(\".zst\")",
            "e == \"zst\"",
        ],
        "audit query paths",
    );
    assert_contains_all(
        &non_test_query,
        &[
            "reddb_file::layout::parse_audit_log_rotated_timestamp",
            "reddb_file::layout::AUDIT_LOG_ROTATED_COMPRESSED_EXTENSION",
        ],
        "audit query routing",
    );
}

#[test]
fn server_uses_reddb_file_for_slow_query_log_paths() {
    let non_test = read_non_test("crates/reddb-server/src/telemetry/slow_query_logger.rs");
    assert_forbids_all(
        &non_test,
        &["join(\"red-slow.log\")"],
        "slow-query fallback log path",
    );
    assert_contains_all(
        &non_test,
        &["reddb_file::layout::legacy_slow_query_log_path"],
        "slow-query routing",
    );
}

#[test]
fn server_does_not_redeclare_physical_metadata_core_contracts() {
    let server = read_rel("crates/reddb-server/src/physical.rs");
    let file_bundle = format!(
        "{}\n{}\n{}",
        read_rel("crates/reddb-file/src/physical_metadata.rs"),
        read_rel("crates/reddb-file/src/physical_metadata/types.rs"),
        read_rel("crates/reddb-file/src/physical_metadata_policy.rs"),
    );
    let core_contracts = [
        "pub struct BlockReference",
        "pub struct ManifestPointers",
        "pub struct SuperblockHeader",
        "pub enum ManifestEventKind",
        "pub struct ManifestEvent",
        "pub struct SnapshotDescriptor",
        "pub struct ExportDescriptor",
        "pub struct PhysicalGraphProjection",
        "pub struct PhysicalAnalyticsJob",
        "pub struct PhysicalTreeDefinition",
        "pub const DEFAULT_SUPERBLOCK_COPIES",
        "static META_JSON_SIDECAR_POLICY",
        "static SEQN_JOURNAL_POLICY",
        "static FOLD_DWB_INTO_WAL_POLICY",
        "pub fn meta_json_sidecar_enabled",
        "pub fn seqn_journal_enabled",
        "pub fn fold_dwb_into_wal_enabled",
    ];
    assert_forbids_all(
        &server,
        &core_contracts,
        "server physical.rs core contracts",
    );
    assert_contains_all(
        &file_bundle,
        &core_contracts,
        "reddb-file physical metadata core contracts",
    );
    assert_contains_all(
        &server,
        &[
            "pub use reddb_file::{",
            "BlockReference",
            "SuperblockHeader",
            "SnapshotDescriptor",
            "ExportDescriptor",
            "PhysicalGraphProjection",
            "PhysicalAnalyticsJob",
            "PhysicalTreeDefinition",
        ],
        "server physical.rs compatibility reexports",
    );
}

#[test]
fn server_does_not_redeclare_native_store_file_contracts() {
    let root = repo_root();
    let server = read_rel("crates/reddb-server/src/storage/unified/store.rs");
    let native_a = read_rel("crates/reddb-server/src/storage/unified/store/impl_native_a.rs");
    let file = read_rel("crates/reddb-file/src/native_store.rs");
    let impl_file = read_rel("crates/reddb-server/src/storage/unified/store/impl_file.rs");
    let snapshot_writer = read_rel("crates/reddb-engine/src/storage/resident_snapshot.rs");
    let snapshot = read_rel("crates/reddb-engine/src/storage/snapshot.rs");
    let impl_pages = read_rel("crates/reddb-server/src/storage/unified/store/impl_pages.rs");
    let metadata_codec = read_rel("crates/reddb-engine/src/storage/metadata_codec.rs");

    assert_forbids_all(
        &server,
        &[
            "const STORE_MAGIC",
            "const STORE_VERSION_V1",
            "const STORE_VERSION_V9",
            "const METADATA_MAGIC",
            "const NATIVE_COLLECTION_ROOTS_MAGIC",
            "const NATIVE_MANIFEST_MAGIC",
            "const NATIVE_REGISTRY_MAGIC",
            "const NATIVE_RECOVERY_MAGIC",
            "const NATIVE_CATALOG_MAGIC",
            "const NATIVE_METADATA_STATE_MAGIC",
            "const NATIVE_VECTOR_ARTIFACT_MAGIC",
            "const NATIVE_BLOB_MAGIC",
            "const ENTITY_RECORD_MAGIC",
            "const METADATA_OVERFLOW_MAGIC",
            "pub struct NativeManifestEntrySummary",
            "pub struct NativeManifestSummary",
            "pub struct NativeRegistryIndexSummary",
            "pub struct NativeRegistrySummary",
            "pub struct NativeRecoverySummary",
            "pub struct NativeCatalogSummary",
            "pub struct NativeMetadataStateSummary",
            "pub struct NativeVectorArtifactPageSummary",
        ],
        "native store persisted contracts belong in reddb-file",
    );
    assert_contains_all(
        &file,
        &[
            "pub const STORE_MAGIC",
            "pub const STORE_VERSION_CURRENT",
            "pub const METADATA_MAGIC",
            "pub const NATIVE_COLLECTION_ROOTS_MAGIC",
            "pub const NATIVE_MANIFEST_MAGIC",
            "pub const NATIVE_REGISTRY_MAGIC",
            "pub const NATIVE_RECOVERY_MAGIC",
            "pub const NATIVE_CATALOG_MAGIC",
            "pub const NATIVE_METADATA_STATE_MAGIC",
            "pub const NATIVE_VECTOR_ARTIFACT_MAGIC",
            "pub const NATIVE_BLOB_MAGIC",
            "pub const ENTITY_RECORD_MAGIC",
            "pub const METADATA_OVERFLOW_MAGIC",
            "pub struct NativeManifestEntrySummary",
            "pub struct NativeManifestSummary",
            "pub struct NativeRegistryIndexSummary",
            "pub struct NativeRegistrySummary",
            "pub struct NativeRecoverySummary",
            "pub struct NativeCatalogSummary",
            "pub struct NativeMetadataStateSummary",
            "pub struct NativeVectorArtifactPageSummary",
            "pub fn is_supported_store_version",
            "pub fn encode_native_store_header",
            "pub fn decode_native_store_header",
            "pub fn native_store_magic_matches",
            "pub fn encode_native_entity_record_frame",
            "pub fn decode_native_entity_record_frame",
            "pub fn encode_native_metadata_overflow_header",
            "pub fn decode_native_metadata_overflow_header",
            "pub fn encode_native_metadata_overflow_continuation_header",
            "pub fn decode_native_metadata_overflow_continuation_header",
            "pub fn encode_native_paged_metadata_header",
            "pub fn decode_native_paged_metadata_header",
            "pub fn encode_native_len_prefixed_bytes",
            "pub fn encode_native_len_prefixed_str",
            "pub fn decode_native_len_prefixed_bytes",
            "pub fn decode_native_len_prefixed_string",
            "pub fn encode_native_paged_collection_root",
            "pub fn decode_native_paged_collection_root",
            "pub fn encode_native_paged_cross_ref",
            "pub fn decode_native_paged_cross_ref",
            "pub fn encode_native_dump_count",
            "pub fn decode_native_dump_count",
            "pub fn encode_native_dump_collection_header",
            "pub fn decode_native_dump_collection_header",
            "pub fn encode_native_dump_entity_record",
            "pub fn decode_native_dump_entity_record",
            "pub fn encode_native_dump_cross_ref",
            "pub fn decode_native_dump_cross_ref",
            "pub fn append_native_store_crc32_footer",
            "pub fn verify_native_store_crc32_footer",
            "pub fn encode_native_collection_roots_page",
            "pub fn decode_native_collection_roots_page",
            "pub fn encode_native_manifest_summary_page",
            "pub fn decode_native_manifest_summary_page",
            "pub fn encode_native_registry_summary_page",
            "pub fn decode_native_registry_summary_page",
            "pub fn encode_native_recovery_summary_page",
            "pub fn decode_native_recovery_summary_page",
            "pub fn encode_native_catalog_summary_page",
            "pub fn decode_native_catalog_summary_page",
            "pub fn encode_native_metadata_state_summary_page",
            "pub fn decode_native_metadata_state_summary_page",
            "pub fn encode_native_blob_page",
            "pub fn decode_native_blob_page",
            "pub fn encode_native_vector_artifact_store_page",
            "pub fn decode_native_vector_artifact_store_page",
        ],
        "reddb-file native_store.rs",
    );
    assert_contains_all(
        &server,
        &[
            "pub use reddb_file::{",
            "NativeManifestSummary",
            "STORE_VERSION_CURRENT",
            "is_supported_store_version",
        ],
        "server store.rs compatibility reexports",
    );
    assert_forbids_all(
        &native_a,
        &[
            "extend_from_slice(NATIVE_COLLECTION_ROOTS_MAGIC)",
            "extend_from_slice(NATIVE_MANIFEST_MAGIC)",
            "invalid native collection roots page",
            "invalid native manifest summary page",
            "truncated native manifest snapshot_max",
        ],
        "impl_native_a.rs",
    );
    let store_forbidden = [
        "ENTITY_RECORD_MAGIC",
        "METADATA_OVERFLOW_MAGIC",
        "const ENTITY_RECORD_MAGIC",
        "const METADATA_OVERFLOW_MAGIC",
        "extend_from_slice(METADATA_MAGIC)",
        "&content[0..4] == METADATA_MAGIC",
        "Invalid magic bytes - expected RDST",
        "Unsupported version:",
        "Binary store CRC32 mismatch",
        "buf.extend_from_slice(STORE_MAGIC)",
        "crc32::crc32(&buf",
        "extend_from_slice(NATIVE_",
        "invalid native registry summary page",
        "invalid native recovery summary page",
        "invalid native catalog summary page",
        "invalid native metadata state page",
        "invalid native blob page",
        "invalid native vector artifact store page",
        "truncated native string",
        "truncated native registry",
        "truncated native analytics",
        "truncated native projection",
        "truncated native export",
        "truncated native metadata",
    ];
    for path in rust_files_under(&root.join("crates/reddb-server/src/storage/unified/store")) {
        assert_forbids_all(
            &read(&path),
            &store_forbidden,
            &format!("{}", path.display()),
        );
    }
    for path in rust_files_under(&root.join("crates/reddb-server/src/storage/unified")) {
        assert_forbids_all(&read(&path), &["b\"RDST\""], &format!("{}", path.display()));
    }
    assert_contains_all(
        &snapshot_writer,
        &[
            "reddb_file::encode_native_store_header",
            "reddb_file::append_native_store_crc32_footer",
            "reddb_file::encode_native_dump_count",
            "reddb_file::encode_native_dump_collection_header",
            "reddb_file::encode_native_dump_entity_record",
            "reddb_file::encode_native_dump_cross_ref",
            "use super::snapshot::{visit_snapshot, SnapshotVisitor}",
            "let version = visit_snapshot(",
        ],
        "resident_snapshot.rs",
    );
    let native_compact: String = impl_file.split_whitespace().collect();
    assert!(
        impl_file.contains("reddb_engine::storage::resident_store::ResidentStore::from_snapshot")
            && native_compact.contains("self.resident.snapshot_bytes_with_compression("),
        "native store must use the shared resident snapshot reader and writer"
    );
    assert_contains_all(
        &snapshot,
        &[
            "reddb_file::decode_native_store_header",
            "reddb_file::native_store_payload",
            "reddb_file::decode_native_dump_count",
            "reddb_file::decode_native_dump_collection_header",
            "reddb_file::decode_native_dump_entity_record",
            "reddb_file::decode_native_dump_cross_ref",
        ],
        "snapshot.rs",
    );
    assert_forbids_all(
        &impl_file,
        &[
            "Failed to read collection count",
            "Failed to read name length",
            "Failed to read entity count",
            "Truncated entity record length",
            "Truncated entity record payload",
            "Failed to read cross-ref count",
            "Failed to read source_id",
            "Failed to read target_id",
            "Failed to read collection length",
            "Invalid UTF-8 in collection:",
            "buf.extend_from_slice(&(record.len() as u32).to_le_bytes());",
            "write_varu32(&mut buf, collections.len() as u32);",
            "write_varu32(&mut buf, total_refs as u32);",
            "write_varu64(&mut buf, source_id.raw());",
            "write_varu64(&mut buf, target_id.raw());",
        ],
        "impl_file.rs dump envelope",
    );
    assert_contains_all(
        &impl_pages,
        &[
            "reddb_engine::storage::metadata_codec::serialize_paged_entity_record",
            "reddb_engine::storage::metadata_codec::deserialize_entity_record",
            "reddb_file::encode_native_metadata_overflow_header",
            "reddb_file::decode_native_metadata_overflow_header",
            "reddb_file::encode_native_metadata_overflow_continuation_header",
            "reddb_file::decode_native_metadata_overflow_continuation_header",
            "reddb_file::encode_native_paged_metadata_header",
            "reddb_file::decode_native_paged_metadata_header",
            "reddb_file::encode_native_paged_collection_root",
            "reddb_file::decode_native_paged_collection_root",
            "reddb_file::encode_native_paged_cross_ref",
            "reddb_file::decode_native_paged_cross_ref",
        ],
        "impl_pages.rs framing",
    );
    assert_contains_all(
        &metadata_codec,
        &[
            "reddb_file::encode_native_entity_record_frame",
            "reddb_file::decode_native_entity_record_frame",
            "reddb_file::encode_native_len_prefixed_bytes",
            "reddb_file::encode_native_len_prefixed_str",
            "reddb_file::decode_native_len_prefixed_bytes",
            "reddb_file::decode_native_len_prefixed_string",
        ],
        "metadata_codec.rs framing",
    );
    assert_forbids_all(
        &impl_pages,
        &[
            "fn write_string(buf: &mut Vec<u8>, value: &str) {\n    buf.extend_from_slice",
            "fn write_bytes(buf: &mut Vec<u8>, value: &[u8]) {\n    buf.extend_from_slice",
            "fn read_string(data: &[u8], pos: &mut usize) -> Result<String, StoreError> {\n    let len = read_u32",
            "fn read_bytes(data: &[u8], pos: &mut usize) -> Result<Vec<u8>, StoreError> {\n    let len = read_u32",
            "meta_data.extend_from_slice(&(name.len() as u32).to_le_bytes());\n            meta_data.extend_from_slice(name.as_bytes());\n            meta_data.extend_from_slice(&root_page.to_le_bytes());",
            "meta_data.extend_from_slice(&source_id.raw().to_le_bytes());",
            "meta_data.extend_from_slice(&target_id.raw().to_le_bytes());",
            "let source_id = u64::from_le_bytes([", "let target_id = u64::from_le_bytes([",
        ],
        "impl_pages.rs primitives",
    );
}

#[test]
fn engine_and_server_do_not_redeclare_core_file_format_constants() {
    let page = read_rel("crates/reddb-engine/src/storage/page.rs");
    let page_impl = read_rel("crates/reddb-engine/src/storage/page/impl.rs");
    let pager = read_rel("crates/reddb-server/src/storage/engine/pager.rs");
    let pager_impl = read_rel("crates/reddb-server/src/storage/engine/pager/impl.rs");
    let pager_io = read_rel("crates/reddb-engine/src/storage/pager_io.rs");
    let pager_io_staging = read_rel("crates/reddb-engine/src/storage/pager_io/staging.rs");
    let shared_pager = read_rel("crates/reddb-engine/src/storage/pager.rs");
    let column_block = read_rel("crates/reddb-server/src/storage/unified/column_block.rs");
    let bloom_segment = read_rel("crates/reddb-server/src/storage/index/bloom_segment.rs");
    let vector_btree =
        read_rel("crates/reddb-server/src/storage/engine/vector_btree/page_format.rs");
    let vector_value_codec =
        read_rel("crates/reddb-server/src/storage/engine/vector_btree/value_codec.rs");
    let btree_value_layout = read_rel("crates/reddb-engine/src/storage/btree/value_layout.rs");
    let graph_store = read_rel("crates/reddb-server/src/storage/engine/graph_store.rs");
    let graph_store_impl = read_rel("crates/reddb-server/src/storage/engine/graph_store/impl.rs");
    let graph_table_index = read_rel("crates/reddb-server/src/storage/engine/graph_table_index.rs");
    let graph_label_registry =
        read_rel("crates/reddb-server/src/storage/engine/graph_store/label_registry.rs");
    let physical = read_rel("crates/reddb-server/src/physical.rs");

    let core_forbidden = [
        "pub const MAGIC_BYTES",
        "pub const DB_VERSION",
        "const DWB_MAGIC",
        "pub const COLUMN_BLOCK_MAGIC",
        "pub const COLUMN_BLOCK_VERSION_V1",
        "const BLOOM_SEGMENT_V2_MAGIC",
        "pub const FORMAT_VERSION_V1",
        "pub const FORMAT_VERSION_V2",
        "pub const FORMAT_VERSION: u16",
        "pub const PHYSICAL_METADATA_PROTOCOL_VERSION",
        "pub struct DatabaseHeader",
        "pub struct PhysicalFileHeader",
        "pub struct PagedPageHeader",
        "pub struct PagedEncryptionHeader",
        "fn decode_database_header",
        "fn encode_database_header",
        "fn decode_paged_page_header",
        "fn encode_paged_page_header",
        "self.data[20..28].copy_from_slice(&lsn.to_le_bytes())",
        "self.data[28..32].copy_from_slice",
        "HEADER_SIZE + index * 2",
        "Cell format: [key_len",
        "cell_offset + 6",
        "u32::from_le_bytes([cell[2], cell[3], cell[4], cell[5]])",
        "page.data[HEADER_SIZE..HEADER_SIZE + 4]",
        "self.data[HEADER_SIZE + 12",
        "self.data[HEADER_SIZE + 16",
        "HEADER_SIZE + 4..HEADER_SIZE + 8",
        "DB_VERSION + 1",
        "Build DWB content:",
        "buf[8..12].copy_from_slice",
        "u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]])",
        "u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]])",
        "const ENCRYPTION_MARKER_OFFSET",
        "const ENCRYPTION_MARKER",
        "b\"RDBE\"",
        "HEADER_SIZE + 32",
        "buf[2..4].copy_from_slice(&self.cell_count.to_le_bytes())",
        "u16::from_le_bytes([buf[2], buf[3]])",
        "[0x52, 0x44, 0x44, 0x42]",
        "[0x52, 0x44, 0x44, 0x57]",
        "*b\"RDCC\"",
        "0xBF",
        "0xC0",
        "\"reddb-physical-v1\"",
    ];
    for (label, text) in [
        ("page.rs", &page),
        ("page/impl.rs", &page_impl),
        ("pager_io.rs", &pager_io),
        ("shared pager.rs", &shared_pager),
        ("pager.rs", &pager),
        ("pager/impl.rs", &pager_impl),
        ("column_block.rs", &column_block),
        ("bloom_segment.rs", &bloom_segment),
        ("vector_btree/page_format.rs", &vector_btree),
        ("vector_btree/value_codec.rs", &vector_value_codec),
        ("btree/value_layout.rs", &btree_value_layout),
        ("physical.rs", &physical),
    ] {
        assert_forbids_all(text, &core_forbidden, label);
    }

    for (rel, required) in [
        (
            "crates/reddb-file/src/file_format.rs",
            &[
                "pub const PAGE_FILE_MAGIC",
                "pub const PAGE_FILE_VERSION",
                "pub const DWB_MAGIC",
                "pub const COLUMN_BLOCK_MAGIC",
                "pub const COLUMN_BLOCK_VERSION_V1",
                "pub const BLOOM_SEGMENT_V2_MAGIC",
                "pub const VECTOR_BTREE_FORMAT_VERSION_V1",
                "pub const VECTOR_BTREE_FORMAT_VERSION_V2",
                "pub const VECTOR_BTREE_FORMAT_VERSION",
                "pub struct DatabaseHeader",
                "pub struct PhysicalFileHeader",
                "pub struct PagedPageHeader",
                "pub struct PagedEncryptionHeader",
                "pub fn decode_database_header",
                "pub fn encode_database_header",
                "pub fn database_header_magic_matches",
                "pub fn decode_paged_page_header",
                "pub fn encode_paged_page_header",
                "pub fn paged_page_lsn",
                "pub fn set_paged_page_lsn",
                "pub fn paged_page_checksum",
                "pub fn clear_paged_page_checksum",
                "pub fn paged_cell_pointer",
                "pub fn set_paged_cell_pointer",
                "pub fn paged_cell_bytes",
                "pub fn paged_cell_key_value",
                "pub fn write_paged_cell",
                "pub fn init_database_header_page",
                "pub fn set_database_header_version",
                "pub fn database_header_page_count",
                "pub fn set_database_header_page_count",
                "pub fn database_header_freelist_head",
                "pub fn set_database_header_freelist_head",
                "pub fn database_header_page_size",
                "pub fn encode_paged_dwb_frame",
                "pub fn decode_paged_dwb_frame",
                "pub fn decode_paged_encryption_header",
                "pub fn encode_paged_encryption_header",
                "pub fn paged_encryption_marker_present",
                "pub fn write_paged_encryption_marker_and_header",
            ][..],
        ),
        (
            "crates/reddb-file/src/bloom_segment.rs",
            &[
                "pub enum BloomSegmentFrameError",
                "pub fn encode_bloom_segment_frame",
                "pub fn decode_bloom_segment_frame",
            ][..],
        ),
        (
            "crates/reddb-file/src/column_block.rs",
            &[
                "pub const COLUMN_BLOCK_HEADER_LEN",
                "pub const COLUMN_BLOCK_DIR_ENTRY_LEN",
                "pub const COLUMN_BLOCK_FOOTER_LEN",
                "pub enum ColumnBlockFrameError",
                "pub struct ColumnBlockPart",
                "pub struct ColumnBlockFrame",
                "pub struct ColumnBlockColumn",
                "pub fn encode_column_block_frame",
                "pub fn decode_column_block_frame",
                "pub fn peek_column_block_version",
                "pub fn encode_column_block_granule_index_blob",
                "pub fn decode_column_block_granule_index_blob",
                "pub fn encode_column_block_granule_bloom_blob",
                "pub fn decode_column_block_granule_bloom_blob",
            ][..],
        ),
        (
            "crates/reddb-file/src/vector_value_codec.rs",
            &[
                "pub enum ValueFlag",
                "pub enum ValueCodecError",
                "pub fn encode",
                "pub fn decode",
                "pub fn would_encode_to",
                "lz4_flex::compress",
                "lz4_flex::decompress",
            ][..],
        ),
        (
            "crates/reddb-file/src/graph_label_registry.rs",
            &[
                "pub const GRAPH_LABEL_REGISTRY_MAX_LABEL_LEN",
                "pub struct GraphLabelRegistryEntry",
                "pub enum GraphLabelRegistryFrameError",
                "pub fn encode_graph_label_registry_frame",
                "pub fn decode_graph_label_registry_frame",
            ][..],
        ),
        (
            "crates/reddb-file/src/graph_record.rs",
            &[
                "pub const GRAPH_NODE_HEADER_SIZE",
                "pub const GRAPH_NODE_HEADER_SIZE_V1",
                "pub const GRAPH_EDGE_HEADER_SIZE",
                "pub const GRAPH_EDGE_HEADER_SIZE_V1",
                "pub const GRAPH_TABLE_REF_SIZE",
                "pub struct GraphTableRef",
                "pub struct GraphNodeRecord",
                "pub struct LegacyGraphNodeRecord",
                "pub struct GraphEdgeRecord",
                "pub struct LegacyGraphEdgeRecord",
                "pub fn encode_graph_table_ref",
                "pub fn decode_graph_table_ref",
                "pub fn encode_graph_node_record_v2",
                "pub fn decode_graph_node_record_v2",
                "pub fn decode_graph_node_record_v1",
                "pub fn encode_graph_edge_record_v2",
                "pub fn decode_graph_edge_record_v2",
                "pub fn decode_graph_edge_record_v1",
            ][..],
        ),
        (
            "crates/reddb-file/src/graph_store.rs",
            &[
                "pub const GRAPH_STORE_MAGIC",
                "pub const GRAPH_STORE_VERSION_V1",
                "pub const GRAPH_STORE_VERSION_V2",
                "pub const GRAPH_STORE_HEADER_LEN",
                "pub struct GraphStoreFrame",
                "pub enum GraphStoreFrameError",
                "pub fn encode_graph_store_frame",
                "pub fn decode_graph_store_frame",
            ][..],
        ),
        (
            "crates/reddb-file/src/graph_table_index.rs",
            &[
                "pub const GRAPH_TABLE_INDEX_HEADER_LEN",
                "pub const GRAPH_TABLE_INDEX_ENTRY_HEADER_LEN",
                "pub const GRAPH_TABLE_INDEX_MAX_NODE_ID_LEN",
                "pub struct GraphTableIndexEntry",
                "pub enum GraphTableIndexFrameError",
                "pub fn encode_graph_table_index_frame",
                "pub fn decode_graph_table_index_frame",
            ][..],
        ),
        (
            "crates/reddb-file/src/vector_btree_page_format.rs",
            &[
                "pub enum PageType",
                "pub struct LeafCellFlags",
                "pub struct PageHeader",
                "pub struct LeafCell",
                "pub enum PageFormatError",
                "pub fn encode_leaf_cell_v2",
                "pub fn encode_leaf_cell_v1",
                "pub fn decode_leaf_cell",
            ][..],
        ),
        (
            "crates/reddb-file/src/btree_value_layout.rs",
            &[
                "pub enum BTreeValueCell",
                "pub enum BTreeValueCellError",
                "pub const BTREE_VALUE_OVERFLOW_THRESHOLD",
                "pub const BTREE_VALUE_MAX_SIZE",
                "pub const BTREE_VALUE_POINTER_CELL_LEN",
                "pub fn encode_btree_inline_raw",
                "pub fn encode_btree_inline_compressed",
                "pub fn encode_btree_pointer",
                "pub fn decode_btree_value_cell",
                "pub fn btree_value_pointer_head",
                "pub fn btree_projected_cell_len",
            ][..],
        ),
    ] {
        assert_contains_all(&read_rel(rel), required, rel);
    }

    assert!(
        read_rel("crates/reddb-file/src/physical_metadata.rs")
            .contains("pub const PHYSICAL_METADATA_PROTOCOL_VERSION")
            || read_rel("crates/reddb-file/src/physical_metadata/types.rs")
                .contains("pub const PHYSICAL_METADATA_PROTOCOL_VERSION"),
        "reddb-file should own physical metadata protocol version"
    );

    assert_forbids_all(
        &bloom_segment,
        &[
            "pub enum BloomSegmentError",
            "const HEADER_LEN",
            "bit_size.to_be_bytes()",
            "inserted.to_be_bytes()",
            "u32::from_be_bytes([bytes[2]",
            "u32::from_be_bytes([bytes[6]",
        ],
        "bloom_segment.rs",
    );
    assert_forbids_all(
        non_test_source(&column_block),
        &[
            "out.extend_from_slice(&COLUMN_BLOCK_MAGIC)",
            "COLUMN_BLOCK_VERSION_V1.to_le_bytes()",
            "chunk_id.to_le_bytes()",
            "schema_ref.to_le_bytes()",
            "row_count.to_le_bytes()",
            "min_ts_ns.to_le_bytes()",
            "max_ts_ns.to_le_bytes()",
            "column_count as u32).to_le_bytes()",
            "stream.len() as u64).to_le_bytes()",
            "granule_cursor.to_le_bytes()",
            "bloom_cursor.to_le_bytes()",
            "u64::from_le_bytes(bytes[",
            "u32::from_le_bytes(bytes[",
            "let stored_crc",
            "let actual_crc",
        ],
        "column_block.rs",
    );
    assert_forbids_all(
        non_test_source(&graph_label_registry),
        &[
            "entries.len() as u32).to_le_bytes()",
            "id.0.to_le_bytes()",
            "bytes.len() as u16).to_le_bytes()",
            "u32::from_le_bytes([data[0]",
            "u32::from_le_bytes([data[off]",
            "u16::from_le_bytes([data[off + 5]",
            "std::str::from_utf8(&data[off",
        ],
        "graph label_registry.rs",
    );
    assert_forbids_all(
        non_test_source(&graph_store),
        &[
            "buf[0..2].copy_from_slice(&self.table_id.to_le_bytes())",
            "buf[2..10].copy_from_slice(&self.row_id.to_le_bytes())",
            "id_bytes.len() as u16).to_le_bytes()",
            "label_bytes.len() as u16).to_le_bytes()",
            "self.label_id.as_u32().to_le_bytes()",
            "self.weight.to_le_bytes()",
            "source_bytes.len() as u16).to_le_bytes()",
            "target_bytes.len() as u16).to_le_bytes()",
            "u16::from_le_bytes([data[0]",
            "u32::from_le_bytes([data[4]",
            "f32::from_le_bytes([data[8]",
            "String::from_utf8_lossy(&data[EDGE_HEADER_SIZE",
            "String::from_utf8_lossy(&data[NODE_HEADER_SIZE",
        ],
        "graph_store.rs",
    );
    assert_forbids_all(
        non_test_source(&graph_store_impl),
        &[
            "buf.extend_from_slice(b\"RBGR\")",
            "buf.extend_from_slice(&2u32.to_le_bytes())",
            "node_count.load(Ordering::Relaxed).to_le_bytes()",
            "edge_count.load(Ordering::Relaxed).to_le_bytes()",
            "registry_bytes.len() as u32).to_le_bytes()",
            "pages.len() as u32).to_le_bytes()",
            "&data[0..4] != b\"RBGR\"",
            "u32::from_le_bytes([data[4]",
            "u64::from_le_bytes([",
            "u32::from_le_bytes([",
            "Truncated registry blob",
            "Truncated node pages",
            "Truncated edge pages",
        ],
        "graph_store/impl.rs",
    );
    assert_forbids_all(
        non_test_source(&graph_table_index),
        &[
            "mappings.len() as u32).to_le_bytes()",
            "id_bytes.len() as u16).to_le_bytes()",
            "u32::from_le_bytes([data[0]",
            "u16::from_le_bytes([data[offset]",
            "String::from_utf8_lossy(&data[offset",
            "TableRef::decode(&data[offset",
        ],
        "graph_table_index.rs",
    );
    assert_forbids_all(
        &vector_value_codec,
        &[
            "pub enum ValueFlag",
            "pub enum ValueCodecError",
            "lz4_flex::",
            "input.len() as u32",
            "ValueCodecError::TruncatedHeader",
        ],
        "vector_value_codec.rs",
    );
    assert_forbids_all(
        &vector_btree,
        &[
            "pub enum PageType",
            "pub struct LeafCellFlags",
            "pub struct PageHeader",
            "pub struct LeafCell",
            "pub enum PageFormatError",
            "FLAG_POINTER",
            "u16::from_le_bytes",
            "payload.len() as u32",
        ],
        "vector_btree/page_format.rs",
    );
    assert_forbids_all(
        &btree_value_layout,
        &[
            "const FLAG_POINTER",
            "const FLAG_COMPRESSED",
            "const FLAG_RESERVED_MASK",
            "const POINTER_PAYLOAD_LEN",
            "head.to_le_bytes()",
            "total_len.to_le_bytes()",
            "u32::from_le_bytes",
            "u64::from_le_bytes",
            "0b0000_0001",
            "0b0000_0010",
            "0b0000_0100",
        ],
        "btree/value_layout.rs",
    );

    for (label, text, required) in [
        (
            "page.rs",
            &page,
            &[
                "PAGE_FILE_MAGIC as MAGIC_BYTES",
                "PAGE_FILE_VERSION as DB_VERSION",
                "PAGED_PAGE_SIZE as PAGE_SIZE",
                "PAGED_PAGE_HEADER_SIZE as HEADER_SIZE",
                "reddb_file::encode_paged_page_header",
                "reddb_file::decode_paged_page_header",
            ][..],
        ),
        (
            "page/impl.rs",
            &page_impl,
            &[
                "reddb_file::set_paged_page_lsn",
                "reddb_file::paged_page_checksum",
                "reddb_file::paged_cell_pointer",
                "reddb_file::write_paged_cell",
                "reddb_file::init_database_header_page",
                "reddb_file::database_header_page_count",
            ][..],
        ),
        (
            "shared pager.rs",
            &shared_pager,
            &[
                "pub use reddb_file::{DatabaseHeader, PhysicalFileHeader}",
                "pager_io::write_pages",
                "pager_io::recover_from_dwb",
                "pager_io::write_superblock_slot",
                "reddb_file::decode_published_database_header",
                "reddb_file::encode_database_header",
            ][..],
        ),
        (
            "pager.rs",
            &pager,
            &[
                "pub use reddb_engine::storage::pager::",
                "reddb_file::encode_paged_dwb_frame",
            ][..],
        ),
        (
            "pager/impl.rs",
            &pager_impl,
            &[
                "SharedPager::open_owned",
                "reddb_file::paged_encryption_marker_present",
                "reddb_file::write_paged_encryption_marker_and_header",
            ][..],
        ),
        (
            "pager_io.rs",
            &pager_io,
            &[
                "reddb_file::encode_paged_dwb_frame",
                "reddb_file::seal_paged_superblock_slot",
            ][..],
        ),
        (
            "pager_io/staging.rs",
            &pager_io_staging,
            &["reddb_file::decode_paged_dwb_header"][..],
        ),
        (
            "column_block.rs",
            &column_block,
            &[
                "pub use reddb_file::{COLUMN_BLOCK_MAGIC, COLUMN_BLOCK_VERSION_V1}",
                "reddb_file::encode_column_block_frame",
                "reddb_file::decode_column_block_frame",
                "reddb_file::encode_column_block_granule_index_blob",
                "reddb_file::decode_column_block_granule_bloom_blob",
            ][..],
        ),
        (
            "bloom_segment.rs",
            &bloom_segment,
            &[
                "pub use reddb_file::BloomSegmentFrameError as BloomSegmentError;",
                "reddb_file::encode_bloom_segment_frame",
                "reddb_file::decode_bloom_segment_frame",
            ][..],
        ),
        (
            "vector_value_codec.rs",
            &vector_value_codec,
            &["pub use reddb_file::vector_value_codec::{"][..],
        ),
        (
            "vector_btree/page_format.rs",
            &vector_btree,
            &["pub use reddb_file::vector_btree_page_format::{"][..],
        ),
        (
            "btree/value_layout.rs",
            &btree_value_layout,
            &[
                "reddb_file::decode_btree_value_cell",
                "reddb_file::encode_btree_pointer",
                "reddb_file::btree_projected_cell_len",
            ][..],
        ),
        (
            "graph label_registry.rs",
            &graph_label_registry,
            &[
                "reddb_file::encode_graph_label_registry_frame",
                "reddb_file::decode_graph_label_registry_frame",
            ][..],
        ),
        (
            "graph_store.rs",
            &graph_store,
            &[
                "reddb_file::encode_graph_node_record_v2",
                "reddb_file::decode_graph_node_record_v2",
                "reddb_file::encode_graph_edge_record_v2",
                "reddb_file::decode_graph_edge_record_v2",
            ][..],
        ),
        (
            "graph_store/impl.rs",
            &graph_store_impl,
            &[
                "reddb_file::encode_graph_store_frame",
                "reddb_file::decode_graph_store_frame",
            ][..],
        ),
        (
            "graph_table_index.rs",
            &graph_table_index,
            &[
                "reddb_file::encode_graph_table_index_frame",
                "reddb_file::decode_graph_table_index_frame",
            ][..],
        ),
        (
            "physical.rs",
            &physical,
            &["PHYSICAL_METADATA_PROTOCOL_VERSION"][..],
        ),
    ] {
        assert_contains_all(text, required, label);
    }
}

#[test]
fn native_artifact_payload_codecs_live_only_in_reddb_file() {
    let root = repo_root();
    for (rel, required) in [
        (
            "crates/reddb-file/src/vector_hnsw_index.rs",
            &[
                "HNSW_INDEX_MAGIC: [u8; 4] = *b\"HNSW\"",
                "pub fn encode_hnsw_index_frame",
                "pub fn decode_hnsw_index_frame",
            ][..],
        ),
        (
            "crates/reddb-file/src/vector_ivf_index.rs",
            &[
                "IVF_INDEX_MAGIC: [u8; 4] = *b\"IVF1\"",
                "pub fn encode_ivf_index_frame",
                "pub fn decode_ivf_index_frame",
            ][..],
        ),
        (
            "crates/reddb-file/src/table_def.rs",
            &[
                "TABLE_DEF_MAGIC: [u8; 4] = *b\"RTBL\"",
                "pub fn encode_table_def",
                "pub fn decode_table_def",
            ][..],
        ),
        (
            "crates/reddb-file/src/native_index_artifact.rs",
            &[
                "NATIVE_GRAPH_ADJACENCY_MAGIC: [u8; 4] = *b\"RDGA\"",
                "NATIVE_FULLTEXT_MAGIC: [u8; 4] = *b\"RDFT\"",
                "NATIVE_DOC_PATHVALUE_MAGIC: [u8; 4] = *b\"RDDP\"",
                "pub fn encode_native_graph_adjacency_frame",
                "pub fn decode_native_graph_adjacency_frame",
                "pub fn encode_native_fulltext_frame",
                "pub fn decode_native_fulltext_frame",
                "pub fn encode_native_doc_pathvalue_frame",
                "pub fn decode_native_doc_pathvalue_frame",
            ][..],
        ),
    ] {
        assert_contains_all(&read_rel(rel), required, rel);
    }

    for (rel, calls) in [
        (
            "crates/reddb-server/src/storage/engine/hnsw.rs",
            &[
                "reddb_file::encode_hnsw_index_frame",
                "reddb_file::decode_hnsw_index_frame",
            ][..],
        ),
        (
            "crates/reddb-server/src/storage/engine/ivf.rs",
            &[
                "reddb_file::encode_ivf_index_frame",
                "reddb_file::decode_ivf_index_frame",
            ][..],
        ),
        (
            "crates/reddb-engine/src/catalog/codec.rs",
            &[
                "reddb_file::encode_table_def",
                "reddb_file::decode_table_def",
            ][..],
        ),
        (
            "crates/reddb-server/src/storage/unified/devx/reddb/impl_access.rs",
            &[
                "reddb_file::encode_native_graph_adjacency_frame",
                "reddb_file::decode_native_graph_adjacency_frame",
                "reddb_file::encode_native_fulltext_frame",
                "reddb_file::decode_native_fulltext_frame",
                "reddb_file::encode_native_doc_pathvalue_frame",
                "reddb_file::decode_native_doc_pathvalue_frame",
            ][..],
        ),
    ] {
        assert_contains_all(&read_rel(rel), calls, rel);
    }

    let magics = [
        "b\"HNSW\"",
        "b\"IVF1\"",
        "b\"RDGA\"",
        "b\"RDFT\"",
        "b\"RDDP\"",
        "b\"RTBL\"",
    ];
    for path in rust_files_under(&root.join("crates/reddb-server/src"))
        .into_iter()
        .chain(rust_files_under(&root.join("crates/reddb-engine/src")))
    {
        assert_forbids_all(
            non_test_source(&read(&path)),
            &magics,
            &format!("{}", path.display()),
        );
    }
}
