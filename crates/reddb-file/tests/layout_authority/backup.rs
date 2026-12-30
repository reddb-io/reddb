use crate::common::*;

#[test]
fn server_does_not_own_backup_or_wal_archive_manifest_codecs() {
    let root = repo_root();
    let text = read(root.join("crates/reddb-server/src/storage/wal/archiver.rs"));
    let wal_mod = read(root.join("crates/reddb-server/src/storage/wal/mod.rs"));
    let runtime_backup = read(root.join("crates/reddb-server/src/runtime/impl_backup.rs"));
    let api = read(root.join("crates/reddb-server/src/api.rs"));
    let runtime_dir = root.join("crates/reddb-server/src/runtime");
    let mut runtime_core = String::new();
    let mut entries: Vec<_> = std::fs::read_dir(&runtime_dir)
        .expect("")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("rs"))
        .collect();
    entries.sort();
    for path in entries {
        runtime_core.push_str(&read(path));
        runtime_core.push('\n');
    }
    let service_cli = read(root.join("crates/reddb-server/src/service_cli.rs"));
    let recovery = read(root.join("crates/reddb-server/src/storage/wal/recovery.rs"));
    let file = read(root.join("crates/reddb-file/src/backup_manifest.rs"));
    let non_test_archiver = text.split("#[cfg(test)]").next().expect("");
    let non_test_recovery = recovery.split("#[cfg(test)]").next().expect("");

    for forbidden in [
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
    ] {
        assert!(!non_test_archiver.contains(forbidden));
    }

    for required in [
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
    ] {
        assert!(text.contains(required));
    }
    for required in [
        "pub struct BackupJsonArtifact",
        "pub fn unified_manifest_artifact",
        "pub fn wal_segment_manifest_artifact",
        "pub fn backup_head_artifact",
        "pub fn snapshot_manifest_artifact",
    ] {
        assert!(file.contains(required));
    }
    for forbidden in [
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
    ] {
        assert!(!wal_mod.contains(forbidden));
    }
    for forbidden in [
        "crate::storage::wal::BackupHead",
        "crate::storage::wal::SnapshotManifest",
    ] {
        assert!(!runtime_backup.contains(forbidden));
    }
    for required in ["parse_archived_snapshot_key"] {
        assert!(text.contains(required) || non_test_recovery.contains(required));
    }

    for forbidden in ["manifests/head.json", "snapshots/", "wal/"] {
        assert!(!api.contains(forbidden));
    }
    assert!(!non_test_recovery.contains("manifests/head.json"));
    for forbidden in [
        "join(\"manifests\")",
        "snapshots/000",
        "wal/000",
        "format!(\"{}/wal/\"",
    ] {
        assert!(!text.contains(forbidden) && !recovery.contains(forbidden));
    }
    for forbidden in ["1-100.snapshot", "2-200.snapshot"] {
        assert!(!recovery.contains(forbidden));
    }
    for required in [
        "reddb_file::backup_head_key",
        "reddb_file::backup_snapshot_prefix",
        "reddb_file::backup_wal_prefix",
    ] {
        assert!(api.contains(required));
    }
    assert!(!runtime_core.contains("\"prefix\": \"wal/\""));
    assert!(runtime_core.contains("reddb_file::backup_wal_prefix(\"\")"));
    assert!(
        non_test_recovery.contains("reddb_file::backup_head_key")
            && non_test_recovery.contains("reddb_file::backup_root_from_snapshot_prefix")
    );
    assert!(
        recovery.contains("reddb_file::backup_snapshot_dir")
            && recovery.contains("reddb_file::backup_wal_dir")
    );
    assert!(
        recovery.contains("reddb_file::backup_snapshot_dir_prefix")
            && recovery.contains("reddb_file::backup_wal_dir_prefix")
    );
    for forbidden in ["join(\"snapshots\")", "join(\"wal\")"] {
        assert!(!text.contains(forbidden) && !recovery.contains(forbidden));
    }
    for forbidden in [
        "format!(\"{}/data.rdb\"",
        "\"clusters/dev/data.rdb\".to_string()",
    ] {
        assert!(!service_cli.contains(forbidden));
    }
    assert!(service_cli.contains("reddb_file::remote_database_key"));

    for forbidden in [
        ".strip_suffix(\".snapshot\")",
        ".strip_suffix(\".wal\")",
        "!key.ends_with(\".wal\")",
        "key.ends_with(\".manifest.json\")",
    ] {
        assert!(!non_test_archiver.contains(forbidden));
        assert!(!non_test_recovery.contains(forbidden));
    }
    for forbidden in [".ends_with(\".wal\")"] {
        assert!(!text.contains(forbidden) && !recovery.contains(forbidden));
    }
}
