use reddb::api::REDDB_FORMAT_VERSION;
use reddb::replication::cdc::ChangeRecord;
use reddb::storage::backend::LocalBackend;
use reddb::storage::wal::{
    archive_change_records, archive_snapshot, load_wal_segment_manifest, publish_snapshot_manifest,
    publish_wal_segment_manifest, PointInTimeRecovery,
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
fn pitr_within_window_fails_closed_on_chain_break_in_a_covered_segment() {
    let work = temp_dir("pitr-chain-break");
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
    let mut metas = Vec::new();
    for seg_idx in 0..5u64 {
        let start_lsn = seg_idx * 3 + 1;
        let records: Vec<(u64, Vec<u8>)> = (start_lsn..start_lsn + 3)
            .map(|lsn| {
                let ts = 100 + lsn * 100;
                let r = record_at(lsn, ts, format!("p-{lsn}").as_bytes());
                (r.lsn, r.encode())
            })
            .collect();
        let m = archive_change_records(&LocalBackend, &wal_prefix, &records, prev.clone())
            .unwrap()
            .expect("archived");
        prev = m.sha256.clone();
        metas.push(m);
    }

    let mut bad = load_wal_segment_manifest(&LocalBackend, &metas[2].key)
        .unwrap()
        .expect("seg 3 sidecar");
    bad.prev_hash = Some("00".repeat(32));
    publish_wal_segment_manifest(&LocalBackend, &bad).unwrap();

    let recovery = PointInTimeRecovery::new(Arc::new(LocalBackend), snapshot_prefix, wal_prefix);
    let err = recovery
        .restore_to(1100, &restore_path)
        .expect_err("chain corruption inside the target window must fail closed");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("chain"),
        "error must point at the chain break; got: {msg}"
    );
    if restore_path.exists() {}
}
