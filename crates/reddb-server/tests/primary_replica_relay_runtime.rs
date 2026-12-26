use reddb_types::encoding::hex;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

use reddb_server::{RedDBOptions, RedDBRuntime};

#[path = "support/primary_replica_file.rs"]
mod primary_replica_file;

const RELAY_CRASH_CHILD_ENV: &str = "REDDB_REPLICA_RELAY_RUNTIME_CRASH_CHILD";
const RELAY_CRASH_DATA_PATH_ENV: &str = "REDDB_REPLICA_RELAY_RUNTIME_CRASH_DATA_PATH";
const PRIMARY_REPLICA_CRASH_ENV: &str = "REDDB_PRIMARY_REPLICA_CRASH_AT";

#[test]
fn replica_persists_relay_manifest_for_applied_batches() {
    let data_path = primary_replica_file::temp_data_path("replica_relay_manifest");
    primary_replica_file::cleanup(&data_path);

    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime boots");
    runtime
        .record_replica_relay_batch(
            "replica-a",
            &[(1, b"first".to_vec()), (2, b"second".to_vec())],
            2,
        )
        .expect("record first relay batch");
    runtime
        .record_replica_relay_batch("replica-a", &[(3, b"third".to_vec())], 3)
        .expect("record second relay batch");

    let manifest_path = runtime
        .replica_relay_manifest_path("replica-a")
        .expect("relay manifest path");
    assert!(
        !manifest_path.exists(),
        "relay metadata stays inside database"
    );
    let manifest = runtime
        .replica_relay_manifest("replica-a")
        .expect("read internal relay manifest")
        .expect("read relay manifest");
    assert_eq!(manifest.replica_id, "replica-a");
    assert_eq!(manifest.timeline, reddb_file::TimelineId::initial());
    assert_eq!(manifest.received_lsn, 3);
    assert_eq!(manifest.flushed_lsn, 3);
    assert_eq!(manifest.applied_lsn, 3);
    assert_eq!(manifest.segments.len(), 2);
    assert_eq!(manifest.segments[0].start_lsn, 1);
    assert_eq!(manifest.segments[0].end_lsn, 2);
    assert_eq!(manifest.segments[1].start_lsn, 3);
    assert_eq!(manifest.segments[1].end_lsn, 3);
    for segment_ref in &manifest.segments {
        let segment_path = manifest_path
            .parent()
            .expect("relay manifest parent")
            .join(&segment_ref.relative_path);
        let segment = reddb_file::ReplicaRelayLogSegment::read_from_path(&segment_path)
            .expect("read relay segment");
        assert_eq!(segment.timeline, manifest.timeline);
        assert_eq!(segment.start_lsn, segment_ref.start_lsn);
        assert_eq!(segment.end_lsn, segment_ref.end_lsn);
        assert_eq!(
            segment.checksum().expect("relay segment checksum"),
            segment_ref.checksum
        );
    }

    primary_replica_file::cleanup(&data_path);
}

#[test]
fn replica_relay_manifest_corruption_fails_closed() {
    let data_path = primary_replica_file::temp_data_path("replica_relay_manifest_corrupt");
    primary_replica_file::cleanup(&data_path);

    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime boots");
    runtime
        .record_replica_relay_batch("replica-a", &[(1, b"first".to_vec())], 1)
        .expect("record first relay batch");
    let key = format!("replication.relay.{}", hex::encode("replica-a"));
    let corrupt = hex::encode(b"corrupt relay manifest");
    runtime
        .db()
        .store()
        .try_set_storage_metadata(&key, &reddb_server::json!(corrupt))
        .expect("corrupt internal relay manifest");

    let err = runtime
        .record_replica_relay_batch("replica-a", &[(2, b"second".to_vec())], 2)
        .expect_err("corrupt relay manifest must fail closed");
    let message = err.to_string();
    assert!(
        message.contains("relay") || message.contains("checksum") || message.contains("invalid"),
        "error should identify relay manifest corruption, got {message}"
    );
    assert_eq!(
        runtime
            .db()
            .store()
            .try_get_storage_metadata(&key)
            .expect("read corrupt relay manifest"),
        Some(reddb_types::Value::text(corrupt)),
        "failed closed path must not replace corrupt manifest with a reset state"
    );

    primary_replica_file::cleanup(&data_path);
}

#[test]
fn replica_checks_retained_segments_at_promotion_and_recovery() {
    let data_path = primary_replica_file::temp_data_path("relay_history");
    let mut options = RedDBOptions::persistent(&data_path).with_bounded_disk_residency(false);
    // Seed the file locally. A replica with no base image must fetch a snapshot.
    let runtime = RedDBRuntime::with_options(options.clone()).expect("open fixture database");
    options.replication =
        reddb_server::replication::ReplicationConfig::replica("http://127.0.0.1:1");
    options.replica_loop_enabled = false;
    runtime
        .db()
        .store()
        .try_set_config_tree(
            "replication",
            &reddb_server::json!({ "replica_id": "replica-a" }),
        )
        .expect("persist local replica identity");
    let id = "replica-a";
    runtime
        .record_replica_relay_batch(id, &[(1, b"first")], 1)
        .expect("publish first segment");
    runtime.flush().expect("checkpoint fixture database");
    let plan = runtime.primary_replica_file_plan().expect("file plan");
    let first = plan
        .relay_dir(id)
        .join(reddb_file::layout::relay_segment_relative_path(1, 1));
    let original = fs::read(&first).expect("read first segment");
    let mut damaged = original.clone();
    damaged[42] ^= 1;
    fs::write(&first, &damaged).expect("flip a bit in first record");
    runtime
        .record_replica_relay_batch(id, &[(2, b"second")], 2)
        .expect("a new segment is validated independently");
    let manifest = runtime
        .replica_relay_manifest(id)
        .expect("read manifest")
        .expect("manifest");
    assert_eq!((manifest.flushed_lsn, manifest.segments.len()), (2, 2));
    let history = runtime
        .primary_replica_timeline_history()
        .expect("read timeline");
    let err = runtime
        .record_failover_timeline_promotion(id, 2)
        .expect_err("old corruption must block promotion");
    assert!(err.to_string().contains("checksum"), "{err}");
    assert_eq!(
        runtime
            .primary_replica_timeline_history()
            .expect("timeline after refusal"),
        history
    );
    drop(runtime);
    let err = RedDBRuntime::with_options(options.clone())
        .err()
        .expect("old corruption must block restart");
    assert!(err.to_string().contains("checksum"), "{err}");

    fs::remove_file(&first).expect("remove historical segment");
    let err = RedDBRuntime::with_options(options.clone())
        .err()
        .expect("missing history must block restart");
    assert!(err.to_string().contains("relay history"), "{err}");
    fs::write(&first, original).expect("restore exact bytes");
    let runtime = RedDBRuntime::with_options(options).expect("intact history recovers");
    assert_eq!(
        runtime
            .replica_relay_manifest(id)
            .expect("read manifest after restart"),
        Some(manifest)
    );
    runtime
        .record_failover_timeline_promotion(id, 2)
        .expect("intact replica promotes");
}

#[test]
fn failed_relay_publication_keeps_the_previous_frontier() {
    let data_path = primary_replica_file::temp_data_path("relay_retry");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime boots");
    let id = "replica-a";
    runtime
        .record_replica_relay_batch(id, &[(1, b"first")], 1)
        .expect("record first batch");
    let before = runtime.replica_relay_manifest(id).expect("read manifest");
    let plan = runtime.primary_replica_file_plan().expect("file plan");
    let destination = plan
        .relay_dir(id)
        .join(reddb_file::layout::relay_segment_relative_path(2, 2));
    fs::create_dir(&destination).expect("block atomic segment publication");
    runtime
        .record_replica_relay_batch(id, &[(2, b"second")], 2)
        .expect_err("a failed segment cannot advance the manifest");
    assert_eq!(
        runtime
            .replica_relay_manifest(id)
            .expect("read unchanged manifest"),
        before
    );
    fs::remove_dir(&destination).expect("unblock publication");
    runtime
        .record_replica_relay_batch(id, &[(2, b"second")], 2)
        .expect("retry second batch");
    runtime
        .record_replica_relay_batch(id, &[(2, b"second")], 2)
        .expect("idempotent delivery");
    let after = runtime
        .replica_relay_manifest(id)
        .expect("read manifest")
        .expect("manifest");
    assert_eq!(
        (after.flushed_lsn, after.applied_lsn, after.segments.len()),
        (2, 2, 2)
    );
    after
        .validate_segments(plan.relay_dir(id))
        .expect("durable segments after retry");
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

        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path))
            .expect("runtime boots");
        runtime
            .record_replica_relay_batch("replica-a", &[(1, b"first".to_vec())], 1)
            .expect("record first relay batch");
        let manifest_path = runtime
            .replica_relay_manifest_path("replica-a")
            .expect("relay manifest path");
        let initial = runtime
            .replica_relay_manifest("replica-a")
            .expect("read internal relay manifest")
            .expect("read initial relay manifest");
        // The child is the next writer; an embedded store admits one at a time.
        drop(runtime);

        let child = Command::new(std::env::current_exe().expect("current test exe"))
            .arg("replica_relay_runtime_crash_child")
            .arg("--exact")
            .arg("--nocapture")
            .env(RELAY_CRASH_CHILD_ENV, "1")
            .env(RELAY_CRASH_DATA_PATH_ENV, &data_path)
            .env(PRIMARY_REPLICA_CRASH_ENV, point)
            .status()
            .expect("run crash child");
        assert_eq!(
            child.code(),
            Some(173),
            "child should crash at {point}, status={child:?}"
        );

        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("recover WAL");
        let manifest = runtime
            .replica_relay_manifest("replica-a")
            .expect("read internal relay manifest")
            .expect("relay manifest remains decodable");
        assert!(
            manifest.flushed_lsn == initial.flushed_lsn || manifest.flushed_lsn == 2,
            "relay manifest must be old or new after {point}, got flushed_lsn={}",
            manifest.flushed_lsn
        );
        assert_eq!(manifest.applied_lsn, manifest.flushed_lsn);
        manifest
            .validate_segments(manifest_path.parent().expect("relay manifest parent"))
            .expect("visible relay manifest references valid segments");
        if manifest.flushed_lsn == 2 {
            assert_eq!(manifest.segments.len(), 2);
            assert_eq!(manifest.segments[1].start_lsn, 2);
            assert_eq!(manifest.segments[1].end_lsn, 2);
        } else {
            assert_eq!(manifest, initial);
        }

        primary_replica_file::cleanup(&data_path);
    }
}

#[test]
fn replica_relay_runtime_crash_child() -> ExitCode {
    if std::env::var(RELAY_CRASH_CHILD_ENV).ok().as_deref() != Some("1") {
        return ExitCode::SUCCESS;
    }
    let data_path = PathBuf::from(std::env::var(RELAY_CRASH_DATA_PATH_ENV).expect("data path env"));
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime boots");
    let _ = runtime.record_replica_relay_batch("replica-a", &[(2, b"second".to_vec())], 2);
    ExitCode::from(1)
}

#[test]
fn replica_relay_records_and_validates_on_promoted_timeline_ge_2() {
    let data_path = primary_replica_file::temp_data_path("replica_relay_timeline_2");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime boots");
    runtime
        .record_failover_timeline_promotion("old-primary", 10)
        .expect("promote timeline to 2");

    runtime
        .record_replica_relay_batch("replica-tl2", &[(11, b"tl2-rec-1".to_vec())], 11)
        .expect("record relay batch on timeline 2");
    runtime
        .record_replica_relay_batch("replica-tl2", &[(12, b"tl2-rec-2".to_vec())], 12)
        .expect("record second relay batch on timeline 2");

    let manifest = runtime
        .replica_relay_manifest("replica-tl2")
        .expect("read manifest")
        .expect("manifest present");
    assert_eq!(manifest.timeline, reddb_file::TimelineId(2));
    assert_eq!(manifest.applied_lsn, 12);
    assert_eq!(manifest.segments.len(), 2);

    // Promotion on timeline 2 must validate the timeline-2 relay segments cleanly.
    let history = runtime
        .record_failover_timeline_promotion("replica-tl2", 12)
        .expect("promote timeline 2 -> 3");
    assert_eq!(history.current(), Some(reddb_file::TimelineId(3)));
    let current = runtime
        .replica_relay_manifest("replica-tl2")
        .expect("read promoted relay")
        .expect("same receiver can follow again");
    assert_eq!(current.timeline, reddb_file::TimelineId(3));
    assert!(current.segments.is_empty());
    assert_eq!((current.received_lsn, current.applied_lsn), (0, 0));
    let archive = format!(
        "replication.relay.{}.timeline.2",
        hex::encode("replica-tl2")
    );
    assert_eq!(
        runtime
            .db()
            .store()
            .try_get_storage_metadata(&archive)
            .expect("read previous relay"),
        Some(reddb_types::Value::Blob(
            manifest.encode().expect("old manifest")
        )),
    );

    drop(runtime);
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn replica_relay_prunes_oldest_applied_segments_above_cap() {
    let data_path = primary_replica_file::temp_data_path("replica_relay_bounded_pruning");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("runtime boots");
    // SAFETY: unique process-local cap test; restored before exit.
    unsafe {
        std::env::set_var("RED_REPLICA_RELAY_MAX_SEGMENTS", "3");
    }
    let mut created_paths = Vec::new();
    let relay_dir = runtime
        .primary_replica_file_plan()
        .expect("file plan")
        .relay_dir("replica-cap");
    for lsn in 1..=8u64 {
        runtime
            .record_replica_relay_batch(
                "replica-cap",
                &[(lsn, format!("rec-{lsn}").into_bytes())],
                lsn,
            )
            .expect("record relay batch");
        created_paths
            .push(relay_dir.join(reddb_file::layout::relay_segment_relative_path(lsn, lsn)));
    }
    unsafe {
        std::env::remove_var("RED_REPLICA_RELAY_MAX_SEGMENTS");
    }

    let manifest = runtime
        .replica_relay_manifest("replica-cap")
        .expect("read manifest")
        .expect("manifest present");
    assert_eq!(
        manifest.segments.len(),
        3,
        "manifest must be capped to RED_REPLICA_RELAY_MAX_SEGMENTS"
    );
    assert_eq!(manifest.segments[0].start_lsn, 6);
    assert_eq!(manifest.segments[2].end_lsn, 8);
    assert_eq!(manifest.applied_lsn, 8);
    for (idx, path) in created_paths.iter().enumerate() {
        let lsn = idx + 1;
        if lsn <= 5 {
            assert!(
                !path.exists(),
                "pruned relay segment for lsn {lsn} should be deleted from disk"
            );
        } else {
            assert!(
                path.exists(),
                "retained relay segment for lsn {lsn} must remain on disk"
            );
        }
    }
    manifest
        .validate_segments(&relay_dir)
        .expect("retained segments must validate cleanly");

    drop(runtime);
    primary_replica_file::cleanup(&data_path);
}
