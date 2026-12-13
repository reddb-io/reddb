use crate::common::*;

#[test]
fn server_uses_reddb_file_for_logical_wal_spool_paths() {
    let text = read_rel("crates/reddb-server/src/replication/primary.rs");
    assert_forbids_all(
        &text,
        &[
            "format!(\"{file_name}.logical.wal\")",
            "with_extension(\"logical.wal.tmp\")",
        ],
        "logical WAL spool paths belong in reddb-file",
    );
    assert_contains_all(
        &text,
        &[
            "reddb_file::layout::logical_wal_path",
            "reddb_file::layout::logical_wal_temp_path",
        ],
        "logical WAL spool paths",
    );
}

#[test]
fn server_does_not_redeclare_logical_wal_spool_format() {
    let text = read_rel("crates/reddb-server/src/replication/primary.rs");
    assert_forbids_all(
        &text,
        &[
            "const LOGICAL_WAL_SPOOL_MAGIC",
            "const LOGICAL_WAL_SPOOL_VERSION",
            "const LOGICAL_WAL_V3_HEADER_LEN",
            "compute_logical_v2_crc",
            "compute_logical_v3_crc",
            "fn read_and_repair_entries",
            "fn read_entries_from",
            "fn build_seek_index",
            "fn read_one_v3",
            "fn read_one_v2",
            "fn read_one_v1",
            "[magic",
            "[version",
            "[crc32",
            "b\"RDLW\"",
        ],
        "logical WAL spool binary format belongs in reddb-file",
    );
    assert_contains_all(
        &text,
        &[
            "reddb_file::encode_logical_wal_v3",
            "reddb_file::read_and_repair_logical_wal_entries",
            "reddb_file::read_logical_wal_entries_from",
            "reddb_file::build_logical_wal_seek_index",
            "reddb_file::rewrite_logical_wal_entries",
        ],
        "logical WAL spool routing",
    );
}

#[test]
fn server_uses_reddb_file_for_relay_segment_names() {
    let runtime = read_rel("crates/reddb-server/src/runtime/impl_primary_replica_file.rs");
    let relay_test = read_rel("crates/reddb-server/tests/primary_replica_relay_runtime.rs");
    assert_forbids_all(
        &runtime,
        &["relay-{start_lsn:020}-{end_lsn:020}.redwal"],
        "relay segment names",
    );
    assert_forbids_all(
        &relay_test,
        &["relay-00000000000000000002-00000000000000000002.redwal"],
        "server relay tests",
    );
    for src in [&runtime, &relay_test] {
        assert_contains_all(
            src,
            &["reddb_file::layout::relay_segment_relative_path"],
            "relay segment path",
        );
    }
}

#[test]
fn primary_replica_crash_contract_tests_live_in_reddb_file() {
    assert_contains_all(
        &read_rel("crates/reddb-file/src/primary_replica/mod.rs"),
        &[
            "basebackup_manifest_ignores_leftover_tmp_file_after_crash",
            "replication_slot_catalog_ignores_leftover_tmp_file_after_crash",
            "relay_and_timeline_manifests_ignore_leftover_tmp_files_after_crash",
        ],
        "primary-replica file crash contract tests",
    );
}

#[test]
fn server_uses_reddb_file_for_backup_temp_json_names() {
    let text = read_rel("crates/reddb-server/src/storage/wal/archiver.rs");
    let non_test = non_test_source(&text);
    assert_forbids_all(
        non_test,
        &[
            "format!(\"-{start}-{end}\")",
            "\"{prefix}-{}{}-{}.json\"",
            "\"{prefix}-{process_id}-{start_lsn}-{end_lsn}-{nanos}.json\"",
            "std::fs::write(&temp",
            "std::fs::read(&temp",
            "std::fs::remove_file(&temp",
            "fn temp_json_path(",
            "reddb-json-object",
            "reddb-json-object-read",
            "reddb-archived-change-records",
            "reddb-archived-change-records-read",
        ],
        "backup temp JSON lifecycle belongs in reddb-file",
    );
    assert_contains_all(
        &text,
        &["reddb_file::BackupTempJsonFile"],
        "backup temp JSON type",
    );
    assert_contains_all(
        non_test,
        &[
            "BackupTempJsonFile::json_object",
            "BackupTempJsonFile::json_object_read",
            "BackupTempJsonFile::archived_change_records",
            "BackupTempJsonFile::archived_change_records_read",
        ],
        "backup temp JSON constructors",
    );
}

#[test]
fn server_uses_reddb_file_for_serverless_roots_and_cache() {
    let text = read_rel("crates/reddb-server/src/runtime/impl_serverless.rs");
    let runtime_test = read_rel("crates/reddb-server/tests/serverless_file_runtime.rs");
    let test_support = read_rel("crates/reddb-server/tests/support/primary_replica_file.rs");

    assert_forbids_all(
        &text,
        &[
            "with_extension(\"serverless\")",
            "file_stem()",
            ".join(\"cache\")",
            "collection-data.redpack",
        ],
        "serverless root/cache filenames",
    );
    assert_forbids_all(
        &runtime_test,
        &["with_extension(\"serverless\")", ".join(\"cache\")"],
        "serverless runtime tests",
    );
    assert_contains_all(
        &text,
        &[
            "reddb_file::ServerlessFilePlan::for_data_path",
            ".for_generation(generation)",
            ".local_cache()",
            ".collection_data_extent_ref(",
        ],
        "serverless runtime plan",
    );
    assert_contains_all(
        &test_support,
        &["reddb_file::layout::serverless_root"],
        "test cleanup serverless root",
    );
}

#[test]
fn server_uses_reddb_file_for_local_backend_temp_names() {
    let text = read_rel("crates/reddb-server/src/storage/backend/local.rs");
    assert_forbids_all(
        &text,
        &[
            ".cas.lock",
            ".tmp-{}-{unique}",
            "with_file_name(format!",
            "fs::copy(",
            "fs::rename(",
            "sync_all()",
        ],
        "local backend temporary filenames belong in reddb-file",
    );
    assert_contains_all(
        &text,
        &[
            "reddb_file::layout::local_cas_lock_path",
            "reddb_file::local_backend_download",
            "reddb_file::local_backend_atomic_upload",
        ],
        "local backend routing",
    );
}

#[test]
fn server_does_not_own_serverless_writer_lease_artifact() {
    let text = read_rel("crates/reddb-server/src/replication/lease.rs");
    let failover = read_rel("crates/reddb-server/src/server/handlers_failover.rs");
    assert_forbids_all(
        &text,
        &[
            "pub struct WriterLease",
            "fn to_json",
            "fn from_json",
            "JsonValue",
            "serde_json::",
            "\"database_key\"",
            "\"holder_id\"",
            "\"generation\"",
            "\"acquired_at_ms\"",
            "\"expires_at_ms\"",
            "{}{}.lease.json",
            "reddb-lease-{kind}",
            "std::fs::read(&temp",
            "std::fs::write(&temp",
            "std::fs::remove_file(&temp",
        ],
        "serverless writer lease artifact contracts",
    );
    assert_forbids_all(
        &failover,
        &[
            "leases/{database_key}.lease.json",
            "leases/.{database_key}.lease.json.cas.lock",
        ],
        "failover serverless writer lease names",
    );
    assert_contains_all(
        &text,
        &[
            "pub use reddb_file::ServerlessWriterLease as WriterLease",
            "reddb_file::serverless_writer_lease_key",
            "reddb_file::ServerlessWriterLeaseTempFile",
            "reddb_file::encode_serverless_writer_lease_json",
            "reddb_file::decode_serverless_writer_lease_json",
        ],
        "serverless writer lease routing",
    );
    assert_contains_all(
        &failover,
        &["reddb_file::serverless_writer_lease_key"],
        "failover lease cleanup",
    );
}

#[test]
fn server_does_not_redeclare_election_or_fence_file_stores() {
    assert_files_forbid(
        &[
            "crates/reddb-server/src/replication/election.rs",
            "crates/reddb-server/src/replication/fence.rs",
        ],
        &[
            "pub struct FileLastVoteStore",
            "pub struct FileTermStore",
            "with_extension(\"lastvote.tmp\")",
            "with_extension(\"term.tmp\")",
            "serde_json::from_slice",
            "serde_json::to_vec",
        ],
        "election/fence file-store contracts belong in reddb-file",
    );
    assert_contains_all(
        &read_rel("crates/reddb-server/src/replication/election.rs"),
        &[
            "pub use reddb_file::FileLastVoteStore",
            "reddb_file::DurableLastVote",
        ],
        "election.rs",
    );
    assert_contains_all(
        &read_rel("crates/reddb-server/src/replication/fence.rs"),
        &["pub use reddb_file::FileTermStore"],
        "fence.rs",
    );
}

#[test]
fn server_does_not_redeclare_zone_map_file_format() {
    let text = read_rel("crates/reddb-server/src/storage/index/zone_map_persist.rs");
    assert_forbids_all(
        &text,
        &[
            "const MAGIC",
            "const VERSION",
            "pub struct PersistedZone",
            "pub enum ZoneMapPersistError",
            "with_extension(\"zonemap.tmp\")",
            "fn read_u32",
            "fn read_u64",
            "fn read_str",
            "fn write_str",
        ],
        "zone-map sidecar format belongs in reddb-file",
    );
    assert_contains_all(&text, &["reddb_file::{"], "zone_map_persist reexport");
}

#[test]
fn server_does_not_redeclare_turboquant_snapshot_format() {
    let text = read_rel("crates/reddb-server/src/runtime/vector_turbo_kind.rs");
    assert_forbids_all(
        &text,
        &[
            ".TVSNAP",
            "const MAGIC",
            "const VERSION",
            "pub const HEADER_BYTES",
            "pub struct SnapshotPayload",
            "pub enum SnapshotError",
            "with_extension(\"tv.tmp\")",
            "fn crc32",
        ],
        "turboquant snapshot format belongs in reddb-file",
    );
    assert_contains_all(
        &text,
        &[
            "reddb_file::{",
            "read_turboquant_snapshot",
            "write_turboquant_snapshot",
        ],
        "server turboquant consumer",
    );
}

#[test]
fn server_does_not_redeclare_blob_cache_l2_file_format() {
    assert_files_forbid(
        &[
            "crates/reddb-server/src/storage/cache/mod.rs",
            "crates/reddb-server/src/storage/cache/blob/entry.rs",
            "crates/reddb-server/src/storage/cache/blob/l2.rs",
            "crates/reddb-server/src/storage/cache/blob/cache/tests.rs",
        ],
        &[
            "const L2_CONTROL_MAGIC",
            "const L2_METADATA_MAGIC",
            "const L2_BLOB_MAGIC",
            "const L2_FORMAT_V1_RAW",
            "const L2_FORMAT_V2_FRAMED",
            "const L2_FRAME_TAG_RAW",
            "const L2_FRAME_TAG_ZSTD",
            "pub(super) struct L2Control",
            "pub(super) struct L2Record",
            "fn encode_v2_frame",
            "fn decode_v2_frame",
            "with_extension(\"dwb\")",
            "with_extension(\"blob-cache.ctl\")",
            "with_extension(\"ctl.tmp\")",
            "blob-cache.ctl",
            "const L2_BACKUP_PAGER_SUFFIX",
            "const L2_BACKUP_CONTROL_SUFFIX",
            "l2.pager",
            "l2.ctl",
        ],
        "blob-cache L2 file format belongs in reddb-file",
    );
    let runtime = read_dir_rs("crates/reddb-server/src/runtime");
    assert_forbids_all(
        &runtime,
        &[
            "with_extension(\"result-cache.l2\")",
            "\"result-cache.l2\"",
            "reddb_file::layout::result_cache_l2_path",
        ],
        "result cache L2 sidecar rules",
    );
    assert_contains_all(
        &read_rel("crates/reddb-server/src/storage/cache/blob/l2.rs"),
        &[
            "reddb_file::{",
            "blob_cache_control_path",
            "blob_cache_double_write_path",
            "encode_l2_key",
            "encode_l2_v2_frame",
            "decode_l2_v2_frame",
            "L2BlobFrame",
            "L2Control",
            "L2Record",
            "L2_BLOB_MAGIC",
            "L2_FORMAT_V1_RAW",
            "L2_FORMAT_V2_FRAMED",
        ],
        "blob-cache L2 runtime",
    );
}

#[test]
fn server_uses_reddb_file_for_replica_rebootstrap_paths() {
    let combined = format!(
        "{}\n{}\n{}",
        read_rel("crates/reddb-server/src/replication/replica.rs"),
        read_rel("crates/reddb-server/src/runtime/impl_primary_replica_file.rs"),
        read_rel("crates/reddb-server/src/storage/unified/devx/reddb/impl_core_a.rs"),
    );
    assert_forbids_all(
        &combined,
        &[
            "with_extension(\"rebootstrap.redbase\")",
            "with_extension(\"rebootstrap.pending.rdb\")",
            "with_extension(\"rebootstrap.ready\")",
            "with_extension(\"rebootstrap.intent.jsonl\")",
            "with_extension(\"rebootstrap.previous.rdb\")",
            "with_extension(\"tmp\")",
            "\"pending_path\": ready.pending_path",
            "\"checkpoint_lsn\": ready.checkpoint_lsn",
            "\"timeline\": ready.timeline.0",
            "from_slice(&std::fs::read(&marker_path)",
            "InvalidField(\"pending_path\")",
            "pub fn rebootstrap_staging_root_for",
            "pub fn rebootstrap_pending_path_for",
            "pub fn rebootstrap_ready_marker_path_for",
            "pub fn rebootstrap_intent_log_path_for",
            "pub fn rebootstrap_previous_path_for",
            "pub fn write_rebootstrap_ready_marker",
            "pub fn read_rebootstrap_ready_marker",
        ],
        "replica rebootstrap artifact contracts belong in reddb-file",
    );
    assert_contains_all(
        &combined,
        &[
            "reddb_file::layout::rebootstrap_staging_root",
            "reddb_file::layout::rebootstrap_pending_path",
            "reddb_file::layout::rebootstrap_ready_marker_path",
            "reddb_file::layout::rebootstrap_intent_log_path",
            "reddb_file::write_rebootstrap_ready_marker",
            "reddb_file::read_rebootstrap_ready_marker",
        ],
        "replica rebootstrap pathing",
    );
}

#[test]
fn server_uses_reddb_file_for_replica_rebootstrap_lifecycle() {
    let lifecycle = read_rel("crates/reddb-server/src/storage/unified/devx/reddb/impl_core_a.rs");
    assert_forbids_all(
        &lifecycle,
        &[
            "std::fs::rename(data_path",
            "std::fs::rename(&pending",
            "std::fs::remove_file(&marker)",
            "std::fs::remove_dir_all(crate::replication::replica::rebootstrap_staging_root_for",
        ],
        "replica rebootstrap promotion belongs in reddb-file",
    );
    assert_contains_all(
        &lifecycle,
        &[
            "reddb_file::discard_ready_rebootstrap_marker",
            "reddb_file::promote_rebootstrap_pending_database",
        ],
        "replica rebootstrap lifecycle",
    );
    let cleanup_files = [
        "crates/reddb-server/src/wire/listener.rs",
        "crates/reddb-server/src/grpc.rs",
    ];
    assert_files_require(
        &cleanup_files,
        &["reddb_file::cleanup_rebootstrap_artifacts(data_path)"],
        "rebootstrap test cleanup",
    );
    assert_files_forbid(
        &cleanup_files,
        &[
            "rebootstrap_pending_path_for(data_path)",
            "rebootstrap_ready_marker_path_for(data_path)",
            "rebootstrap_intent_log_path_for(data_path)",
            "rebootstrap_previous_path_for(data_path)",
        ],
        "rebootstrap test cleanup sidecars",
    );
}

#[test]
fn server_uses_reddb_file_for_replica_basebackup_chunk_files() {
    let non_test = read_non_test("crates/reddb-server/src/replication/replica.rs");
    assert_forbids_all(
        &non_test,
        &[
            "fn write_chunk_atomically",
            "OpenOptions::new()",
            "fs::create_dir_all",
            "fs::rename",
            "std::fs::read(&path)",
            "std::fs::remove_file(path)",
            "reddb_file::layout::atomic_temp_path",
        ],
        "replica basebackup chunk files belong in reddb-file",
    );
    assert_contains_all(
        &non_test,
        &["stage_chunk_part", "recover_staged_chunk_parts"],
        "replica basebackup chunks",
    );
}

#[test]
fn server_uses_reddb_file_for_primary_replica_slot_paths() {
    let slot_files = [
        "crates/reddb-server/src/replication/primary.rs",
        "crates/reddb-server/src/replication/primary/slots.rs",
    ];
    assert_files_forbid(
        &slot_files,
        &[
            "with_extension(\"primary-replica\")",
            "logical.slots.json",
            "with_extension(\"logical.slots.tmp\")",
        ],
        "primary-replica slot artifact names belong in reddb-file",
    );
    assert_contains_all(
        &read_rel(slot_files[0]),
        &[
            "reddb_file::layout::legacy_logical_slots_path",
            "reddb_file::layout::primary_replica_root",
        ],
        "primary.rs slot paths",
    );
    assert_contains_all(
        &read_rel(slot_files[1]),
        &["read_legacy_json_from_path", "write_legacy_json_to_path"],
        "slots.rs legacy json",
    );
}

#[test]
fn server_does_not_redeclare_replication_slot_file_contracts() {
    assert_files_forbid(
        &[
            "crates/reddb-server/src/replication/primary.rs",
            "crates/reddb-server/src/replication/primary/slots.rs",
        ],
        &[
            "struct ReplicationSlot",
            "pub struct ReplicationSlot",
            "enum SlotInvalidationCause",
            "pub enum SlotInvalidationCause",
            "pub use slots::{ReplicationSlot",
            "pub use reddb_file::{ReplicationSlot",
            "ReplicationSlotInvalidationCause as SlotInvalidationCause",
            "legacy_logical_slots_temp_path",
            "serde_json::",
            "\"restart_lsn\"",
            "\"confirmed_lsn\"",
            "\"last_seen_at_unix_ms\"",
            "\"invalidation_reason\"",
            "\"invalidated_at_unix_ms\"",
        ],
        "replication slot file contracts belong in reddb-file",
    );
}

#[test]
fn server_primary_replica_wal_segments_are_file_owned() {
    let forbidden = [
        ".redwal",
        "redwal",
        "wal_segment_path(",
        "existing_wal_segments",
        "removable_segments.push",
        "let mut removable_segments",
        "fs::read_dir",
        "std::fs::read_dir",
        "extension()",
    ];
    for file in [
        "crates/reddb-server/src/replication/primary.rs",
        "crates/reddb-server/src/runtime/impl_primary_replica_file.rs",
        "crates/reddb-server/src/runtime/impl_backup.rs",
        "crates/reddb-server/src/server/handlers_replication.rs",
        "crates/reddb-server/src/grpc/service_impl.rs",
    ] {
        let text = read_rel(file);
        let src = if file.ends_with("replication/primary.rs") {
            text.as_str()
        } else {
            non_test_source(&text)
        };
        assert_forbids_all(
            src,
            &forbidden,
            &format!("{file} primary-replica WAL segments"),
        );
    }
    assert_contains_all(
        &read_rel("crates/reddb-server/src/replication/primary.rs"),
        &["plan.append_wal_records("],
        "primary WAL append",
    );
    assert_contains_all(
        &read_non_test("crates/reddb-server/src/runtime/impl_primary_replica_file.rs"),
        &[
            "plan.plan_wal_retention_with_fork_lsns(&catalog, &fork_lsns, current_lsn)",
            "plan.prune_wal_segments_with_fork_lsns(&catalog, &fork_lsns, current_lsn)",
        ],
        "primary-replica WAL retention/pruning",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/primary_replica/wal.rs"),
        &[
            "pub fn append_wal_record",
            "pub fn plan_wal_retention",
            "pub fn prune_wal_segments",
            "fn existing_wal_segments",
            "fs::read_dir(&wal_dir)",
            "ext.to_str()) != Some(\"redwal\")",
            "fs::remove_file(path)",
        ],
        "reddb-file primary_replica/wal.rs",
    );
}

#[test]
fn server_operational_manifest_is_runtime_alias_only() {
    let text = read_rel("crates/reddb-server/src/storage/operational_manifest.rs");
    assert_forbids_all(
        &text,
        &[
            "struct Manifest",
            "struct OperationalManifest",
            "manifest_to_bytes",
            "manifest_from_bytes",
            "checksum_manifest",
            "const MANIFEST_FILE",
        ],
        "operational manifest persistence belongs in reddb-file",
    );
    assert_contains_all(
        &text,
        &["reddb_file::OperationalManifest"],
        "operational manifest alias",
    );
}

#[test]
fn server_ai_model_cache_uses_file_owned_manifest_contract() {
    let server = read_rel("crates/reddb-server/src/server/handlers_ai_model_cache.rs");
    assert_forbids_all(
        &server,
        &[
            "const CACHE_DIR_NAME",
            "const STAGING_DIR_NAME",
            "const PURGE_DIR_NAME",
            "const MANIFEST_FILE",
            "struct ManifestFile",
            "struct Manifest",
            "fn manifest_from_json",
            "staging_root.join(format!",
            "purge_root.join(format!",
            "model_dir.join(MANIFEST_FILE)",
            "staging_dir.join(MANIFEST_FILE)",
            "fs::copy(",
            "fs::rename(",
            "fs::write(&manifest_tmp",
            "ai_model_cache_manifest_temp_path",
            "ai_model_cache_purge_root",
            "ai_model_cache_purge_dir",
        ],
        "AI model cache file contract belongs in reddb-file",
    );
    assert_contains_all(
        &server,
        &[
            "AiModelCacheManifest as Manifest",
            "AiModelCacheManifestFile as ManifestFile",
            "ai_model_cache_root",
            "ai_model_cache_staging_dir",
            "ai_model_cache_manifest_path",
            "copy_ai_model_cache_artifact",
            "encode_ai_model_cache_manifest_json",
            "decode_ai_model_cache_manifest_json",
            "write_ai_model_cache_manifest",
            "promote_ai_model_cache_staging",
            "drop_ai_model_cache_dir",
        ],
        "server AI model cache routing",
    );
    assert_contains_all(
        &read_rel("crates/reddb-file/src/ai_model_cache.rs"),
        &[
            "pub struct AiModelCacheManifestFile",
            "pub struct AiModelCacheManifest",
            "pub fn encode_ai_model_cache_manifest_json",
            "pub fn decode_ai_model_cache_manifest_json",
            "pub fn ai_model_cache_manifest_path",
            "pub fn copy_ai_model_cache_artifact",
            "pub fn write_ai_model_cache_manifest",
            "pub fn promote_ai_model_cache_staging",
            "pub fn drop_ai_model_cache_dir",
            "pub const AI_MODEL_CACHE_MANIFEST_FILE",
        ],
        "reddb-file ai_model_cache.rs",
    );
}
