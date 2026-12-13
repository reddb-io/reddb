use std::fs;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

use reddb_server::{RedDBOptions, RedDBRuntime};

#[path = "support/primary_replica_file.rs"]
mod primary_replica_file;

const RELAY_CRASH_CHILD_ENV: &str = "REDDB_REPLICA_RELAY_RUNTIME_CRASH_CHILD";
const RELAY_CRASH_DATA_PATH_ENV: &str = "REDDB_REPLICA_RELAY_RUNTIME_CRASH_DATA_PATH";
const PRIMARY_REPLICA_CRASH_ENV: &str = "REDDB_PRIMARY_REPLICA_CRASH_AT";

fn open(path: &std::path::Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime boots")
}

#[test]
fn replica_persists_relay_manifest_for_applied_batches() {
    let data_path = primary_replica_file::temp_data_path("replica_relay_manifest");
    primary_replica_file::cleanup(&data_path);
    let rt = open(&data_path);
    rt.record_replica_relay_batch(
        "replica-a",
        &[(1, b"first".to_vec()), (2, b"second".to_vec())],
        2,
    )
    .unwrap();
    rt.record_replica_relay_batch("replica-a", &[(3, b"third".to_vec())], 3)
        .unwrap();

    let manifest_path = rt.replica_relay_manifest_path("replica-a").unwrap();
    assert!(!manifest_path.exists());
    let m = rt.replica_relay_manifest("replica-a").unwrap().unwrap();
    assert_eq!(
        (
            m.replica_id.as_str(),
            m.timeline,
            m.received_lsn,
            m.flushed_lsn,
            m.applied_lsn
        ),
        ("replica-a", reddb_file::TimelineId::initial(), 3, 3, 3)
    );
    assert_eq!(m.segments.len(), 2);
    assert_eq!((m.segments[0].start_lsn, m.segments[0].end_lsn), (1, 2));
    assert_eq!((m.segments[1].start_lsn, m.segments[1].end_lsn), (3, 3));
    for seg_ref in &m.segments {
        let seg = reddb_file::ReplicaRelayLogSegment::read_from_path(
            manifest_path.parent().unwrap().join(&seg_ref.relative_path),
        )
        .unwrap();
        assert_eq!(
            (seg.timeline, seg.start_lsn, seg.end_lsn),
            (m.timeline, seg_ref.start_lsn, seg_ref.end_lsn)
        );
        assert_eq!(seg.checksum().unwrap(), seg_ref.checksum);
    }
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn replica_relay_manifest_corruption_fails_closed() {
    let data_path = primary_replica_file::temp_data_path("replica_relay_manifest_corrupt");
    primary_replica_file::cleanup(&data_path);
    let rt = open(&data_path);
    rt.record_replica_relay_batch("replica-a", &[(1, b"first".to_vec())], 1)
        .unwrap();
    let key = format!("replication.relay.{}", hex::encode("replica-a"));
    let corrupt = hex::encode(b"corrupt relay manifest");
    rt.db()
        .store()
        .try_set_storage_metadata(&key, &reddb_server::json!(corrupt))
        .unwrap();

    let msg = rt
        .record_replica_relay_batch("replica-a", &[(2, b"second".to_vec())], 2)
        .unwrap_err()
        .to_string();
    assert!(
        msg.contains("relay") || msg.contains("checksum") || msg.contains("invalid"),
        "{msg}"
    );
    assert_eq!(
        rt.db().store().try_get_storage_metadata(&key).unwrap(),
        Some(reddb_types::Value::text(corrupt))
    );
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn replica_checks_retained_segments_at_promotion_and_recovery() {
    let data_path = primary_replica_file::temp_data_path("relay_history");
    let mut opts = RedDBOptions::persistent(&data_path);
    let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
    opts.replication = reddb_server::replication::ReplicationConfig::replica("http://127.0.0.1:1");
    opts.replica_loop_enabled = false;
    rt.db()
        .store()
        .try_set_config_tree(
            "replication",
            &reddb_server::json!({ "replica_id": "replica-a" }),
        )
        .unwrap();
    let id = "replica-a";
    rt.record_replica_relay_batch(id, &[(1, b"first")], 1)
        .unwrap();
    rt.flush().unwrap();

    let first = rt
        .primary_replica_file_plan()
        .unwrap()
        .relay_dir(id)
        .join(reddb_file::layout::relay_segment_relative_path(1, 1));
    let original = fs::read(&first).unwrap();
    let mut damaged = original.clone();
    damaged[42] ^= 1;
    fs::write(&first, &damaged).unwrap();
    rt.record_replica_relay_batch(id, &[(2, b"second")], 2)
        .unwrap();
    let manifest = rt.replica_relay_manifest(id).unwrap().unwrap();
    assert_eq!((manifest.flushed_lsn, manifest.segments.len()), (2, 2));
    let history = rt.primary_replica_timeline_history().unwrap();
    assert!(rt
        .record_failover_timeline_promotion(id, 2)
        .unwrap_err()
        .to_string()
        .contains("checksum"));
    assert_eq!(rt.primary_replica_timeline_history().unwrap(), history);
    drop(rt);

    assert!(RedDBRuntime::with_options(opts.clone())
        .err()
        .unwrap()
        .to_string()
        .contains("checksum"));
    fs::remove_file(&first).unwrap();
    assert!(RedDBRuntime::with_options(opts.clone())
        .err()
        .unwrap()
        .to_string()
        .contains("relay history"));
    fs::write(&first, original).unwrap();
    let rt = RedDBRuntime::with_options(opts).unwrap();
    assert_eq!(rt.replica_relay_manifest(id).unwrap(), Some(manifest));
    rt.record_failover_timeline_promotion(id, 2).unwrap();
}

#[test]
fn failed_relay_publication_keeps_the_previous_frontier() {
    let data_path = primary_replica_file::temp_data_path("relay_retry");
    let rt = open(&data_path);
    let id = "replica-a";
    rt.record_replica_relay_batch(id, &[(1, b"first")], 1)
        .unwrap();
    let before = rt.replica_relay_manifest(id).unwrap();
    let plan = rt.primary_replica_file_plan().unwrap();
    let dest = plan
        .relay_dir(id)
        .join(reddb_file::layout::relay_segment_relative_path(2, 2));
    fs::create_dir(&dest).unwrap();
    assert!(rt
        .record_replica_relay_batch(id, &[(2, b"second")], 2)
        .is_err());
    assert_eq!(rt.replica_relay_manifest(id).unwrap(), before);
    fs::remove_dir(&dest).unwrap();
    rt.record_replica_relay_batch(id, &[(2, b"second")], 2)
        .unwrap();
    rt.record_replica_relay_batch(id, &[(2, b"second")], 2)
        .unwrap();
    let after = rt.replica_relay_manifest(id).unwrap().unwrap();
    assert_eq!(
        (after.flushed_lsn, after.applied_lsn, after.segments.len()),
        (2, 2, 2)
    );
    after.validate_segments(plan.relay_dir(id)).unwrap();
}

#[test]
fn replica_relay_runtime_write_survives_atomic_crash_points() {
    if std::env::var(RELAY_CRASH_CHILD_ENV).ok().as_deref() == Some("1") {
        return;
    }
    for point in [
        "atomic_after_tmp_write",
        "atomic_after_tmp_sync",
        "atomic_after_rename",
        "atomic_after_dir_sync",
    ] {
        let data_path =
            primary_replica_file::temp_data_path(&format!("replica_relay_runtime_crash_{point}"));
        primary_replica_file::cleanup(&data_path);
        let (manifest_path, initial) = {
            let rt = open(&data_path);
            rt.record_replica_relay_batch("replica-a", &[(1, b"first".to_vec())], 1)
                .unwrap();
            (
                rt.replica_relay_manifest_path("replica-a").unwrap(),
                rt.replica_relay_manifest("replica-a").unwrap().unwrap(),
            )
        };
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "replica_relay_runtime_crash_child",
                "--exact",
                "--nocapture",
            ])
            .env(RELAY_CRASH_CHILD_ENV, "1")
            .env(RELAY_CRASH_DATA_PATH_ENV, &data_path)
            .env(PRIMARY_REPLICA_CRASH_ENV, point)
            .status()
            .unwrap();
        assert_eq!(child.code(), Some(173), "point={point}");
        let rt = open(&data_path);
        let m = rt.replica_relay_manifest("replica-a").unwrap().unwrap();
        assert!(m.flushed_lsn == initial.flushed_lsn || m.flushed_lsn == 2);
        assert_eq!(m.applied_lsn, m.flushed_lsn);
        m.validate_segments(manifest_path.parent().unwrap())
            .unwrap();
        if m.flushed_lsn == 2 {
            assert_eq!(
                (
                    m.segments.len(),
                    m.segments[1].start_lsn,
                    m.segments[1].end_lsn
                ),
                (2, 2, 2)
            );
        } else {
            assert_eq!(m, initial);
        }
        primary_replica_file::cleanup(&data_path);
    }
}

#[test]
fn replica_relay_runtime_crash_child() -> ExitCode {
    if std::env::var(RELAY_CRASH_CHILD_ENV).ok().as_deref() != Some("1") {
        return ExitCode::SUCCESS;
    }
    let data_path = PathBuf::from(std::env::var(RELAY_CRASH_DATA_PATH_ENV).unwrap());
    let _ = open(&data_path).record_replica_relay_batch("replica-a", &[(2, b"second".to_vec())], 2);
    ExitCode::from(1)
}

#[test]
fn replica_relay_records_and_validates_on_promoted_timeline_ge_2() {
    let data_path = primary_replica_file::temp_data_path("replica_relay_timeline_2");
    let rt = open(&data_path);
    rt.record_failover_timeline_promotion("old-primary", 10)
        .unwrap();
    rt.record_replica_relay_batch("replica-tl2", &[(11, b"tl2-rec-1".to_vec())], 11)
        .unwrap();
    rt.record_replica_relay_batch("replica-tl2", &[(12, b"tl2-rec-2".to_vec())], 12)
        .unwrap();
    let m = rt.replica_relay_manifest("replica-tl2").unwrap().unwrap();
    assert_eq!(
        (m.timeline, m.applied_lsn, m.segments.len()),
        (reddb_file::TimelineId(2), 12, 2)
    );
    assert_eq!(
        rt.record_failover_timeline_promotion("replica-tl2", 12)
            .unwrap()
            .current(),
        Some(reddb_file::TimelineId(3))
    );
    drop(rt);
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn replica_relay_prunes_oldest_applied_segments_above_cap() {
    let data_path = primary_replica_file::temp_data_path("replica_relay_bounded_pruning");
    let rt = open(&data_path);
    unsafe {
        std::env::set_var("RED_REPLICA_RELAY_MAX_SEGMENTS", "3");
    }
    let relay_dir = rt
        .primary_replica_file_plan()
        .unwrap()
        .relay_dir("replica-cap");
    let created: Vec<_> = (1..=8u64)
        .map(|lsn| {
            rt.record_replica_relay_batch(
                "replica-cap",
                &[(lsn, format!("rec-{lsn}").into_bytes())],
                lsn,
            )
            .unwrap();
            relay_dir.join(reddb_file::layout::relay_segment_relative_path(lsn, lsn))
        })
        .collect();
    unsafe {
        std::env::remove_var("RED_REPLICA_RELAY_MAX_SEGMENTS");
    }
    let m = rt.replica_relay_manifest("replica-cap").unwrap().unwrap();
    assert_eq!(
        (
            m.segments.len(),
            m.segments[0].start_lsn,
            m.segments[2].end_lsn,
            m.applied_lsn
        ),
        (3, 6, 8, 8)
    );
    for (idx, path) in created.iter().enumerate() {
        assert_eq!(path.exists(), idx + 1 > 5, "lsn {}", idx + 1);
    }
    m.validate_segments(&relay_dir).unwrap();
    drop(rt);
    primary_replica_file::cleanup(&data_path);
}
