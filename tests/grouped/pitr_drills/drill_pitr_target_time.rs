use reddb::api::REDDB_FORMAT_VERSION;
use reddb::replication::cdc::ChangeRecord;
use reddb::storage::backend::LocalBackend;
use reddb::storage::wal::{
    archive_change_records, archive_snapshot, publish_snapshot_manifest, PointInTimeRecovery,
};
use reddb::storage::RedDB;
use reddb_file::SnapshotManifest;
use std::sync::Arc;

#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

fn temp_dir(tag: &str) -> support::TempDataDir {
    support::temp_data_dir(tag)
}

fn record_at(lsn: u64, ts: u64, payload: &[u8]) -> ChangeRecord {
    support::logical_insert_record("drill", lsn, ts, payload)
}

#[test]
fn restore_to_target_time_skips_records_after_t() {
    let work = temp_dir("pitr-target");
    let snapshot_dir = work.join("snapshots");
    let wal_dir = work.join("wal");
    let primary_path = work.join("primary").join("data.rdb");
    let restore_path = work.join("restore").join("data.rdb");
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    std::fs::create_dir_all(&wal_dir).unwrap();
    std::fs::create_dir_all(primary_path.parent().unwrap()).unwrap();

    let primary = RedDB::open(&primary_path).unwrap();
    primary.flush().unwrap();
    drop(primary);
    let snapshot_prefix = snapshot_dir.to_string_lossy().to_string();
    let snapshot_key = archive_snapshot(
        &LocalBackend,
        &primary_path,
        1,
        &format!("{snapshot_prefix}/"),
    )
    .unwrap();
    publish_snapshot_manifest(
        &LocalBackend,
        &SnapshotManifest {
            timeline_id: "main".to_string(),
            snapshot_key,
            snapshot_id: 1,
            snapshot_time: 100,
            base_lsn: 0,
            schema_version: REDDB_FORMAT_VERSION,
            format_version: REDDB_FORMAT_VERSION,
            snapshot_sha256: SnapshotManifest::compute_snapshot_sha256(&primary_path).ok(),
        },
    )
    .unwrap();

    let wal_prefix = format!("{}/", wal_dir.to_string_lossy());
    let mut prev: Option<String> = None;
    let mut all_records: Vec<(u64, Vec<u8>)> = Vec::with_capacity(10);
    for i in 1u64..=10 {
        let ts = 100 + i * 100;
        let r = record_at(i, ts, format!("p-{i}").as_bytes());
        all_records.push((r.lsn, r.encode()));
    }
    let m1 = archive_change_records(&LocalBackend, &wal_prefix, &all_records[..5], prev.clone())
        .unwrap()
        .expect("seg1");
    prev = m1.sha256;
    let _m2 = archive_change_records(&LocalBackend, &wal_prefix, &all_records[5..], prev)
        .unwrap()
        .expect("seg2");

    let target_time = 600u64;

    let recovery = PointInTimeRecovery::new(Arc::new(LocalBackend), snapshot_prefix, wal_prefix);
    let result = recovery
        .restore_to(target_time, &restore_path)
        .expect("restore");

    assert_eq!(
        result.records_applied, 5,
        "only records with timestamp <= {target_time} must apply"
    );
    assert_eq!(
        result.recovered_to_lsn, 5,
        "recovered LSN reflects last applied record, not archive tip"
    );
    assert!(
        result.recovered_to_time <= target_time,
        "recovered_to_time {} must not exceed target {}",
        result.recovered_to_time,
        target_time
    );
}
