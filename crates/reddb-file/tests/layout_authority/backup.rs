use crate::common::*;

#[test]
fn server_does_not_own_backup_or_wal_archive_manifest_codecs() {
    let text = read_rel("crates/reddb-server/src/storage/wal/archiver.rs");
    let wal_mod = read_rel("crates/reddb-server/src/storage/wal/mod.rs");
    let runtime_backup = read_rel("crates/reddb-server/src/runtime/impl_backup.rs");
    let api = read_rel("crates/reddb-server/src/api.rs");
    let runtime_core = read_dir_rs("crates/reddb-server/src/runtime");
    let service_cli = read_rel("crates/reddb-server/src/service_cli.rs");
    let recovery = read_rel("crates/reddb-server/src/storage/wal/recovery.rs");
    let file = read_rel("crates/reddb-file/src/backup_manifest.rs");
    let non_test_archiver = non_test_source(&text);
    let non_test_recovery = non_test_source(&recovery);

    assert_forbids_all(
        non_test_archiver,
        &[
            "pub struct BackupHead",
            "pub struct SnapshotManifest",
            "pub struct WalSegmentManifest",
            "pub struct UnifiedManifest",
            "pub struct UnifiedSnapshotEntry",
            "pub struct UnifiedWalEntry",
            "fn to_json_value",
            "fn from_json_value",
            "write_json_object",
            "read_json_object",
            "snapshot manifest missing",
            "wal segment manifest missing",
            "unified manifest must be a JSON object",
            "JsonValue::Array(",
            "object.insert(\"lsn\"",
            "object.insert(\"data\"",
            "hex::encode",
            "hex::decode",
            "archived logical wal must be a JSON array",
            "decode wal record hex failed",
            "{:012}-{:012}.wal",
            "{:012}-{}.snapshot",
            "encode_unified_manifest_json(manifest)",
            "encode_wal_segment_manifest_json(manifest)",
            "encode_backup_head_json(head)",
            "encode_snapshot_manifest_json(manifest)",
        ],
        "backup/WAL archive manifest codecs belong in reddb-file",
    );
    assert_contains_all(
        &text,
        &[
            "reddb_file::decode_unified_manifest_json",
            "reddb_file::decode_wal_segment_manifest_json",
            "reddb_file::decode_backup_head_json",
            "reddb_file::decode_snapshot_manifest_json",
            "reddb_file::unified_manifest_artifact",
            "reddb_file::wal_segment_manifest_artifact",
            "reddb_file::backup_head_artifact",
            "reddb_file::snapshot_manifest_artifact",
            "reddb_file::encode_archived_logical_wal_records",
            "reddb_file::decode_archived_logical_wal_records",
            "reddb_file::archived_wal_segment_key",
            "parse_archived_wal_segment_key",
            "is_archived_wal_segment_key",
            "is_backup_manifest_sidecar_key",
            "archived_snapshot_key",
            "backup_root_from_snapshot_prefix",
            "backup_snapshot_prefix",
            "backup_wal_prefix",
        ],
        "archiver must route through reddb-file",
    );
    assert_contains_all(
        &file,
        &[
            "pub struct BackupJsonArtifact",
            "pub fn unified_manifest_artifact",
            "pub fn wal_segment_manifest_artifact",
            "pub fn backup_head_artifact",
            "pub fn snapshot_manifest_artifact",
        ],
        "reddb-file backup_manifest.rs must own artifact contracts",
    );
    assert_forbids_all(
        &wal_mod,
        &[
            "BackupHead",
            "SnapshotManifest",
            "UnifiedManifest",
            "UnifiedSnapshotEntry",
            "UnifiedWalEntry",
            "WalSegmentManifest",
            "WalSegmentMeta",
            "snapshot_manifest_key",
            "unified_manifest_key",
            "wal_segment_manifest_key",
            "sha256_bytes_hex",
            "sha256_file_hex",
        ],
        "storage::wal must not reexport backup manifest file contracts",
    );
    assert_forbids_all(
        &runtime_backup,
        &[
            "crate::storage::wal::BackupHead",
            "crate::storage::wal::SnapshotManifest",
        ],
        "runtime backup should use reddb_file manifest types directly",
    );
    assert!(
        text.contains("parse_archived_snapshot_key")
            || non_test_recovery.contains("parse_archived_snapshot_key"),
        "backup snapshot archive key parsing should route through parse_archived_snapshot_key"
    );

    assert_forbids_all(
        &api,
        &["manifests/head.json", "snapshots/", "wal/"],
        "api.rs backup defaults",
    );
    assert_contains_all(
        &api,
        &[
            "reddb_file::backup_head_key",
            "reddb_file::backup_snapshot_prefix",
            "reddb_file::backup_wal_prefix",
        ],
        "API backup defaults",
    );
    assert_forbids_all(
        &runtime_core,
        &["\"prefix\": \"wal/\""],
        "runtime WAL archive default prefix",
    );
    assert_contains_all(
        &runtime_core,
        &["reddb_file::backup_wal_prefix(\"\")"],
        "runtime WAL archive prefix",
    );
    assert_forbids_all(
        non_test_recovery,
        &["manifests/head.json"],
        "recovery backup head key",
    );
    assert_contains_all(
        non_test_recovery,
        &[
            "reddb_file::backup_head_key",
            "reddb_file::backup_root_from_snapshot_prefix",
        ],
        "recovery backup head lookup",
    );
    assert_contains_all(
        &recovery,
        &[
            "reddb_file::backup_snapshot_dir",
            "reddb_file::backup_wal_dir",
            "reddb_file::backup_snapshot_dir_prefix",
            "reddb_file::backup_wal_dir_prefix",
        ],
        "recovery backup test paths",
    );
    assert_forbids_all(
        &recovery,
        &["1-100.snapshot", "2-200.snapshot"],
        "recovery snapshot test keys",
    );
    for src in [&text, &recovery] {
        assert_forbids_all(
            src,
            &[
                "join(\"manifests\")",
                "snapshots/000",
                "wal/000",
                "format!(\"{}/wal/\"",
                "join(\"snapshots\")",
                "join(\"wal\")",
                ".ends_with(\".wal\")",
            ],
            "backup artifact keys belong in reddb-file",
        );
    }
    for src in [non_test_archiver, non_test_recovery] {
        assert_forbids_all(
            src,
            &[
                ".strip_suffix(\".snapshot\")",
                ".strip_suffix(\".wal\")",
                "!key.ends_with(\".wal\")",
                "key.ends_with(\".manifest.json\")",
            ],
            "archived WAL key parsing belongs in reddb-file",
        );
    }
    assert_forbids_all(
        &service_cli,
        &[
            "format!(\"{}/data.rdb\"",
            "\"clusters/dev/data.rdb\".to_string()",
        ],
        "remote database key defaults belong in reddb-file",
    );
    assert_contains_all(
        &service_cli,
        &["reddb_file::remote_database_key"],
        "service_cli remote database key",
    );
}
