use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use reddb_file::{
    PrimaryReplicaFilePlan, RelayLogSegmentRef, ReplicaRelayLogManifest, ReplicaRelayLogRecord,
    ReplicaRelayLogSegment, TimelineHistory, TimelineId,
};

const CHILD_ENV: &str = "REDDB_PRIMARY_REPLICA_ATOMIC_CRASH_CHILD";
const ROOT_ENV: &str = "REDDB_PRIMARY_REPLICA_ATOMIC_CRASH_ROOT";
const ARTIFACT_ENV: &str = "REDDB_PRIMARY_REPLICA_ATOMIC_CRASH_ARTIFACT";
const CRASH_ENV: &str = "REDDB_PRIMARY_REPLICA_CRASH_AT";
const RELAY_SEG_FILE: &str = "relay-00000000000000000001-00000000000000000010.redwal";
const CRASH_POINTS: [&str; 4] = [
    "atomic_after_tmp_write",
    "atomic_after_tmp_sync",
    "atomic_after_rename",
    "atomic_after_dir_sync",
];

fn is_child() -> bool {
    std::env::var(CHILD_ENV).ok().as_deref() == Some("1")
}

#[test]
fn relay_manifest_write_survives_atomic_crash_points() {
    if is_child() {
        return;
    }
    for point in CRASH_POINTS {
        let root = temp_root("relay", point);
        let plan = PrimaryReplicaFilePlan::new(root.path(), TimelineId(1));
        initial_relay()
            .write_to_path(plan.relay_manifest_path("replica-a"))
            .expect("write initial relay manifest");
        run_child(root.path(), "relay", point);
        let manifest =
            ReplicaRelayLogManifest::read_from_path(plan.relay_manifest_path("replica-a"))
                .expect("relay manifest decodes");
        assert!(
            manifest.flushed_lsn == 10 || manifest.flushed_lsn == 80,
            "relay manifest must be old or new after {point}, got flushed_lsn={}",
            manifest.flushed_lsn
        );
        assert_eq!(manifest.applied_lsn, manifest.flushed_lsn);
    }
}

#[test]
fn relay_segment_write_survives_atomic_crash_points() {
    if is_child() {
        return;
    }
    for point in CRASH_POINTS {
        let root = temp_root("relay-segment", point);
        let plan = PrimaryReplicaFilePlan::new(root.path(), TimelineId(1));
        let segment_path = plan.relay_dir("replica-a").join(RELAY_SEG_FILE);
        relay_segment(false)
            .write_to_path(&segment_path)
            .expect("write initial relay segment");
        run_child(root.path(), "relay-segment", point);
        let segment =
            ReplicaRelayLogSegment::read_from_path(&segment_path).expect("relay segment decodes");
        assert!(
            segment.end_lsn == 10 || segment.end_lsn == 80,
            "relay segment must be old or new after {point}, got end_lsn={}",
            segment.end_lsn
        );
        if segment.end_lsn == 10 {
            assert_eq!(segment.records.len(), 1);
            assert_eq!(segment.records[0].payload, b"old".to_vec());
        } else {
            assert_eq!(segment.records.len(), 2);
            assert_eq!(segment.records[1].payload, b"new".to_vec());
        }
    }
}

#[test]
fn timeline_history_write_survives_atomic_crash_points() {
    if is_child() {
        return;
    }
    for point in CRASH_POINTS {
        let root = temp_root("timeline", point);
        let plan = PrimaryReplicaFilePlan::new(root.path(), TimelineId(1));
        TimelineHistory::new(1)
            .write_to_path(plan.timeline_history_path())
            .expect("write initial timeline history");
        run_child(root.path(), "timeline", point);
        let history =
            TimelineHistory::read_from_path(plan.timeline_history_path()).expect("history decodes");
        assert!(
            history.current() == Some(TimelineId(1)) || history.current() == Some(TimelineId(2)),
            "timeline history must be old or new after {point}, got {:?}",
            history.current()
        );
        if history.current() == Some(TimelineId(2)) {
            assert_eq!(history.ancestor_lsn(TimelineId(2)), Some(80));
        }
    }
}

#[test]
fn primary_replica_atomic_crash_child() -> ExitCode {
    if !is_child() {
        return ExitCode::SUCCESS;
    }
    let root = PathBuf::from(std::env::var(ROOT_ENV).expect("root env"));
    let plan = PrimaryReplicaFilePlan::new(&root, TimelineId(1));
    match std::env::var(ARTIFACT_ENV).expect("artifact env").as_str() {
        "relay" => {
            let mut m = initial_relay();
            m.push_segment(
                RelayLogSegmentRef::new("relay-0002.redwal", 10, 80, 0x80).expect("segment"),
            )
            .expect("push segment");
            m.mark_applied(80).expect("mark applied");
            let _ = m.write_to_path(plan.relay_manifest_path("replica-a"));
        }
        "relay-segment" => {
            let _ =
                relay_segment(true).write_to_path(plan.relay_dir("replica-a").join(RELAY_SEG_FILE));
        }
        "timeline" => {
            let mut history = TimelineHistory::new(1);
            history
                .fork(TimelineId(2), TimelineId(1), 80, 2, "promote replica-a")
                .expect("fork timeline");
            let _ = history.write_to_path(plan.timeline_history_path());
        }
        other => panic!("unknown artifact {other}"),
    }
    ExitCode::from(1)
}

fn run_child(root: &Path, artifact: &str, point: &str) {
    let child = Command::new(std::env::current_exe().expect("current test exe"))
        .args([
            "--exact",
            "primary_replica_atomic_crash_child",
            "--nocapture",
        ])
        .env(CHILD_ENV, "1")
        .env(ROOT_ENV, root)
        .env(ARTIFACT_ENV, artifact)
        .env(CRASH_ENV, point)
        .status()
        .expect("run crash child");
    assert_eq!(
        child.code(),
        Some(173),
        "child should crash at {point} for {artifact}, status={child:?}"
    );
}

fn initial_relay() -> ReplicaRelayLogManifest {
    let mut m = ReplicaRelayLogManifest::new("replica-a", TimelineId(1));
    m.push_segment(RelayLogSegmentRef::new("relay-0001.redwal", 1, 10, 0x10).expect("segment"))
        .expect("push segment");
    m.mark_applied(10).expect("mark applied");
    m
}

fn relay_segment(updated: bool) -> ReplicaRelayLogSegment {
    let mut recs = vec![ReplicaRelayLogRecord::new(10, b"old".to_vec())];
    if updated {
        recs.push(ReplicaRelayLogRecord::new(80, b"new".to_vec()));
    }
    ReplicaRelayLogSegment::from_records(TimelineId(1), recs).expect("relay segment")
}

fn temp_root(artifact: &str, point: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("reddb-test-primary-{artifact}-crash-{point}-"))
        .tempdir()
        .expect("temp dir")
}
