use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use reddb_file::{
    append_native_store_crc32_footer, encode_native_store_header, salvage_embedded_store,
    EmbeddedRdbArtifact, StorageSalvageMode, EMBEDDED_RDB_MANIFEST_0_OFFSET,
    EMBEDDED_RDB_MANIFEST_1_OFFSET, EMBEDDED_RDB_MANIFEST_SLOT_SIZE,
    EMBEDDED_RDB_SUPERBLOCK_0_OFFSET, EMBEDDED_RDB_SUPERBLOCK_1_OFFSET,
    EMBEDDED_RDB_SUPERBLOCK_SIZE,
};

fn salvage_unchanged(source: &Path, dest: &Path) -> reddb_file::StorageSalvageReport {
    let before = fs::read(source).expect("read source before salvage");
    let report = salvage_embedded_store(source, dest).expect("salvage");
    assert_eq!(
        before,
        fs::read(source).expect("read source after salvage"),
        "salvage must never mutate source"
    );
    report
}

fn write_at(path: &Path, offset: u64, data: &[u8]) {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open for corruption");
    file.seek(SeekFrom::Start(offset)).expect("seek");
    file.write_all(data).expect("write corruption");
    file.sync_all().expect("sync");
}

fn native_snapshot() -> Vec<u8> {
    let mut snapshot = encode_native_store_header(reddb_file::native_store::STORE_VERSION_CURRENT);
    append_native_store_crc32_footer(&mut snapshot);
    snapshot
}

#[test]
fn salvage_healthy_store_copies_verified_payloads_into_fresh_store_without_source_writes() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (source, dest) = (
        dir.path().join("source.rdb"),
        dir.path().join("recovered.rdb"),
    );
    let snapshot = native_snapshot();
    let wal_payloads = vec![b"insert-events-1".to_vec(), b"insert-events-2".to_vec()];

    EmbeddedRdbArtifact::create_with_snapshot(&source, &snapshot).expect("create source");
    EmbeddedRdbArtifact::append_wal_payloads(&source, &wal_payloads).expect("append wal payloads");
    let report = salvage_unchanged(&source, &dest);

    assert_eq!(report.mode, StorageSalvageMode::Manifest);
    assert!(report.skipped_regions.is_empty());
    assert_eq!(report.collections.len(), 1);
    assert_eq!(report.collections[0].collection, "embedded_snapshot");
    assert_eq!(report.collections[0].recovered_entities, 3);
    assert_eq!(report.collections[0].skipped_entities, 0);

    let recovered = EmbeddedRdbArtifact::open(&dest).expect("open recovered store");
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&recovered).expect("snapshot"),
        Some(snapshot)
    );
    assert_eq!(
        EmbeddedRdbArtifact::read_wal_payloads(&recovered).expect("wal"),
        wal_payloads
    );

    let machine = serde_json::to_value(&report).expect("report serializes");
    assert_eq!(machine["schema_version"], 1);
    assert_eq!(machine["mode"], "manifest");
    assert_eq!(
        machine["collections"][0]["collection"],
        serde_json::Value::String("embedded_snapshot".to_string())
    );

    let summary = report.human_summary();
    for needle in ["embedded_snapshot", "recovered 3", "Next steps"] {
        assert!(summary.contains(needle), "{summary}");
    }
}

#[test]
fn salvage_carves_snapshot_when_superblocks_and_manifest_are_destroyed() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (source, dest) = (
        dir.path().join("source.rdb"),
        dir.path().join("recovered.rdb"),
    );
    let snapshot = native_snapshot();

    EmbeddedRdbArtifact::create_with_snapshot(&source, &snapshot).expect("create source");
    for (off, len) in [
        (
            EMBEDDED_RDB_SUPERBLOCK_0_OFFSET,
            EMBEDDED_RDB_SUPERBLOCK_SIZE,
        ),
        (
            EMBEDDED_RDB_SUPERBLOCK_1_OFFSET,
            EMBEDDED_RDB_SUPERBLOCK_SIZE,
        ),
        (
            EMBEDDED_RDB_MANIFEST_0_OFFSET,
            EMBEDDED_RDB_MANIFEST_SLOT_SIZE,
        ),
        (
            EMBEDDED_RDB_MANIFEST_1_OFFSET,
            EMBEDDED_RDB_MANIFEST_SLOT_SIZE,
        ),
    ] {
        write_at(&source, off, &vec![0u8; len as usize]);
    }

    EmbeddedRdbArtifact::open(&source).expect_err("destroyed roots must not open normally");
    let report = salvage_unchanged(&source, &dest);

    assert_eq!(report.mode, StorageSalvageMode::Carving);
    assert_eq!(report.collections[0].collection, "embedded_snapshot");
    assert_eq!(report.collections[0].recovered_entities, 1);
    assert!(report
        .skipped_regions
        .iter()
        .any(|r| r.zone_kind == "superblock"));
    assert!(report
        .skipped_regions
        .iter()
        .any(|r| r.zone_kind == "manifest"));

    let recovered = EmbeddedRdbArtifact::open(&dest).expect("open recovered store");
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&recovered).expect("snapshot"),
        Some(snapshot)
    );
    assert_eq!(
        serde_json::to_value(&report).expect("serialize")["mode"],
        "carving"
    );
}

#[test]
fn salvage_skips_checksum_failed_snapshot_and_still_writes_fresh_store() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (source, dest) = (
        dir.path().join("source.rdb"),
        dir.path().join("recovered.rdb"),
    );
    let open = EmbeddedRdbArtifact::create_with_snapshot(&source, &native_snapshot())
        .expect("create source");
    write_at(&source, open.manifest.snapshot_offset + 4, &[0xA5]);

    EmbeddedRdbArtifact::open(&source).expect_err("snapshot corruption must fail normal open");
    let report = salvage_unchanged(&source, &dest);

    assert_eq!(report.mode, StorageSalvageMode::Manifest);
    assert_eq!(report.collections[0].recovered_entities, 0);
    assert_eq!(report.collections[0].skipped_entities, 1);
    assert!(report
        .skipped_regions
        .iter()
        .any(|r| r.zone_kind == "page" && r.reason == "checksum mismatch"));

    let recovered = EmbeddedRdbArtifact::open(&dest).expect("open recovered empty store");
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&recovered).expect("empty snapshot"),
        None
    );
}
