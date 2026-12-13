#[path = "support/primary_replica_file.rs"]
mod primary_replica_file;

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, ExitCode};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::Duration;

use primary_replica_file::temp_data_path;
use reddb_server::replication::primary::PrimaryReplication;
use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer, ReplicationConfig};

const SLOT_CRASH_CHILD_ENV: &str = "REDDB_PRIMARY_REPLICA_SLOT_RUNTIME_CRASH_CHILD";
const SLOT_CRASH_DATA_PATH_ENV: &str = "REDDB_PRIMARY_REPLICA_SLOT_RUNTIME_CRASH_DATA_PATH";
const PRIMARY_REPLICA_CRASH_ENV: &str = "REDDB_PRIMARY_REPLICA_CRASH_AT";

fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

struct EnvGuard(Vec<(&'static str, Option<String>)>);

impl EnvGuard {
    fn set(vars: &[(&'static str, &'static str)]) -> Self {
        let prev = vars
            .iter()
            .map(|(k, _)| (*k, std::env::var(k).ok()))
            .collect();
        for (k, v) in vars {
            std::env::set_var(k, v);
        }
        Self(prev)
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (k, v) in self.0.iter().rev() {
            match v {
                Some(v) => std::env::set_var(k, v),
                None => std::env::remove_var(k),
            }
        }
    }
}

fn serve_one_http(runtime: &RedDBRuntime, request: &str) -> (u16, String) {
    let server = RedDBServer::new(runtime.clone());
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind listener");
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || server.serve_one_on(listener));
    let mut stream = TcpStream::connect(addr).expect("connect listener");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    handle.join().unwrap().unwrap();
    let (head, body) = response.split_once("\r\n\r\n").expect("http framing");
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse().ok())
        .expect("parse status");
    (status, body.to_string())
}

fn post_query_once(
    runtime: &RedDBRuntime,
    sql: &str,
    commit_policy: Option<&str>,
) -> (u16, String) {
    let escaped = sql.replace('\\', "\\\\").replace('"', "\\\"");
    let body = match commit_policy {
        Some(p) => format!(
            "{{\"query\":\"{escaped}\",\"commit_policy\":\"{}\"}}",
            p.replace('\\', "\\\\").replace('"', "\\\"")
        ),
        None => format!("{{\"query\":\"{escaped}\"}}"),
    };
    let req = format!(
        "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    serve_one_http(runtime, &req)
}

fn scrape_metrics(runtime: &RedDBRuntime) -> String {
    let (status, body) = serve_one_http(
        runtime,
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(status, 200, "metrics scrape failed: {body}");
    body
}

fn seed_retention_fixture(
    name: &str,
) -> (primary_replica_file::TempDataPath, RedDBRuntime, PathBuf) {
    let data_path = temp_data_path(name);
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    let plan = runtime.primary_replica_file_plan().unwrap();
    let mut catalog = reddb_file::ReplicationSlotCatalog::new(reddb_file::TimelineId::initial());
    catalog
        .upsert(reddb_file::ReplicationSlot::new(
            "replica-a",
            reddb_file::TimelineId::initial(),
            0,
        ))
        .unwrap();
    catalog.write_to_path(plan.slots_path()).unwrap();
    let wal_path = plan.wal_segment_path(0);
    fs::create_dir_all(wal_path.parent().unwrap()).unwrap();
    fs::write(&wal_path, b"segment").unwrap();
    (data_path, runtime, wal_path)
}

#[test]
fn legacy_slot_registrations_survive_restart_with_a_timeline_file() {
    let data_path = temp_data_path("legacy_slot_timeline_restart");
    let mut history = reddb_file::TimelineHistory::new(1);
    history
        .fork(
            reddb_file::TimelineId(2),
            reddb_file::TimelineId(1),
            0,
            2,
            "empty promotion",
        )
        .unwrap();
    let plan = reddb_file::PrimaryReplicaFilePlan::new(
        PrimaryReplication::primary_replica_root_for(&data_path),
        reddb_file::TimelineId(2),
    );
    history.write_to_path(plan.timeline_history_path()).unwrap();
    assert_eq!(
        PrimaryReplication::new(Some(&data_path)).register_replica("replica-a".into()),
        0
    );
    assert_eq!(
        PrimaryReplication::new(Some(&data_path)).register_replica("replica-b".into()),
        0
    );
    let catalog = reddb_file::ReplicationSlotCatalog::read_from_path(plan.slots_path()).unwrap();
    let ids: Vec<_> = catalog
        .slots
        .iter()
        .map(|s| s.replica_id.as_str())
        .collect();
    assert_eq!(ids, ["replica-a", "replica-b"]);
}

#[test]
fn primary_persists_reddb_file_replication_slot_catalog() {
    let data_path = temp_data_path("primary_replica_slot_catalog");
    {
        let primary = PrimaryReplication::new(Some(&data_path));
        primary.register_replica("replica-a".into());
        primary.note_replica_pull("replica-a", 12);
        primary.ack_replica_lsn("replica-a", 10, 8);
    }
    let catalog = reddb_file::ReplicationSlotCatalog::read_from_path(
        PrimaryReplication::slot_catalog_path_for(&data_path),
    )
    .unwrap();
    let slot = catalog
        .slots
        .iter()
        .find(|s| s.replica_id == "replica-a")
        .unwrap();
    assert_eq!(
        (
            slot.restart_lsn,
            slot.confirmed_write_lsn,
            slot.confirmed_flush_lsn,
            slot.confirmed_apply_lsn
        ),
        (8, 10, 8, 8)
    );
    assert!(slot.active);
}

#[test]
fn primary_runtime_slot_catalog_write_survives_atomic_crash_points() {
    if std::env::var(SLOT_CRASH_CHILD_ENV).ok().as_deref() == Some("1") {
        return;
    }
    for point in [
        "atomic_after_tmp_write",
        "atomic_after_tmp_sync",
        "atomic_after_rename",
        "atomic_after_dir_sync",
    ] {
        let data_path = temp_data_path(&format!("primary_replica_slot_runtime_crash_{point}"));
        {
            let primary = PrimaryReplication::new(Some(&data_path));
            primary.register_replica("replica-a".into());
            primary.ack_replica_lsn("replica-a", 10, 8);
        }
        let catalog_path = PrimaryReplication::slot_catalog_path_for(&data_path);
        let initial = reddb_file::ReplicationSlotCatalog::read_from_path(&catalog_path).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "primary_runtime_slot_catalog_crash_child",
                "--nocapture",
            ])
            .env(SLOT_CRASH_CHILD_ENV, "1")
            .env(SLOT_CRASH_DATA_PATH_ENV, &data_path)
            .env(PRIMARY_REPLICA_CRASH_ENV, point)
            .status()
            .unwrap();
        assert_eq!(child.code(), Some(173), "point={point}");
        let catalog = reddb_file::ReplicationSlotCatalog::read_from_path(&catalog_path).unwrap();
        let slot = catalog
            .slots
            .iter()
            .find(|s| s.replica_id == "replica-a")
            .unwrap();
        assert!(slot.confirmed_flush_lsn == 8 || slot.confirmed_flush_lsn == 80);
        assert_eq!(slot.confirmed_apply_lsn, slot.confirmed_flush_lsn);
        if slot.confirmed_flush_lsn == 8 {
            assert_eq!(catalog, initial);
        }
        let resume = PrimaryReplication::new(Some(&data_path)).register_replica("replica-a".into());
        assert!(resume == 8 || resume == 80);
    }
}

#[test]
fn primary_runtime_slot_catalog_crash_child() -> ExitCode {
    if std::env::var(SLOT_CRASH_CHILD_ENV).ok().as_deref() != Some("1") {
        return ExitCode::SUCCESS;
    }
    let data_path = PathBuf::from(std::env::var(SLOT_CRASH_DATA_PATH_ENV).unwrap());
    PrimaryReplication::new(Some(&data_path)).ack_replica_lsn("replica-a", 100, 80);
    ExitCode::from(1)
}

#[test]
fn primary_can_reopen_slots_from_binary_catalog_without_legacy_json() {
    let data_path = temp_data_path("primary_replica_slot_catalog_binary_only");
    {
        let primary = PrimaryReplication::new(Some(&data_path));
        primary.register_replica("replica-a".into());
        primary.ack_replica_lsn("replica-a", 17, 13);
    }
    fs::remove_file(PrimaryReplication::slot_path_for(&data_path)).unwrap();
    let reopened = PrimaryReplication::new(Some(&data_path));
    let slot = reopened
        .slot_snapshots()
        .into_iter()
        .find(|s| s.replica_id == "replica-a")
        .unwrap();
    assert_eq!((slot.restart_lsn, slot.confirmed_lsn()), (13, 17));
    assert_eq!(reopened.register_replica("replica-a".into()), 13);
}

#[test]
fn primary_falls_back_to_legacy_slots_when_binary_catalog_is_corrupt() {
    let data_path = temp_data_path("primary_replica_slot_catalog_corrupt_binary");
    {
        let primary = PrimaryReplication::new(Some(&data_path));
        primary.register_replica("replica-a".into());
        primary.ack_replica_lsn("replica-a", 21, 14);
    }
    fs::write(
        PrimaryReplication::slot_catalog_path_for(&data_path),
        b"corrupt redslots",
    )
    .unwrap();
    let reopened = PrimaryReplication::new(Some(&data_path));
    let slot = reopened
        .slot_snapshots()
        .into_iter()
        .find(|s| s.replica_id == "replica-a")
        .unwrap();
    assert_eq!((slot.restart_lsn, slot.confirmed_lsn()), (14, 21));
    assert_eq!(reopened.register_replica("replica-a".into()), 14);
}

#[test]
fn primary_runtime_materializes_reddb_file_wal_segments_for_commits() {
    let data_path = temp_data_path("primary_replica_redwal_runtime");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .unwrap();
    rt.execute_query("INSERT INTO redwal_items (id, name) VALUES (1, 'alpha')")
        .unwrap();
    rt.execute_query("INSERT INTO redwal_items (id, name) VALUES (2, 'beta')")
        .unwrap();
    let head = rt.primary_logical_head_lsn();
    assert!(head >= 2);
    let plan = rt.primary_replica_file_plan().unwrap();
    let seg =
        reddb_file::PrimaryReplicaWalSegment::read_from_path(plan.wal_segment_path(head)).unwrap();
    assert_eq!(seg.timeline, reddb_file::TimelineId::initial());
    assert!(seg.records.iter().any(|r| r.lsn == head) && seg.records.len() >= 2);
}

#[test]
fn http_mutation_ack_n_commit_policy_fails_closed_without_replica_ack() {
    let _lock = env_lock().lock().unwrap();
    let _env = EnvGuard::set(&[
        ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
        ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
        ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
    ]);
    let data_path = temp_data_path("primary_replica_http_ack_n_timeout");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .unwrap();
    let (status, body) = post_query_once(
        &rt,
        "INSERT INTO ack_items (id, name) VALUES (1, 'alpha')",
        None,
    );
    assert_eq!(status, 504, "body={body}");
    assert!(body.contains("commit policy timed out") && body.contains("local commit is durable"));
    assert!(rt.cdc_current_lsn() > 0);
}

#[test]
fn http_request_commit_policy_can_strengthen_and_wait_for_ack() {
    let _lock = env_lock().lock().unwrap();
    let _env = EnvGuard::set(&[
        ("RED_PRIMARY_COMMIT_POLICY", "local"),
        ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
        ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
    ]);
    let data_path = temp_data_path("primary_replica_http_request_ack_n_timeout");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .unwrap();
    let (status, body) = post_query_once(
        &rt,
        "INSERT INTO request_ack_items (id, name) VALUES (1, 'alpha')",
        Some("ack_n=1"),
    );
    assert_eq!(status, 504, "body={body}");
    assert!(body.contains("commit policy timed out") && body.contains("local commit is durable"));
}

#[test]
fn http_request_commit_policy_rejects_weaker_than_floor() {
    let _lock = env_lock().lock().unwrap();
    let _env = EnvGuard::set(&[("RED_PRIMARY_COMMIT_POLICY", "quorum")]);
    let rt = RedDBRuntime::in_memory().unwrap();
    let (status, body) = post_query_once(
        &rt,
        "INSERT INTO request_floor_items (id, name) VALUES (1, 'alpha')",
        Some("local"),
    );
    assert_eq!(status, 422, "body={body}");
    assert!(body.contains("COMMIT_POLICY_BELOW_FLOOR"), "body={body}");
}

#[test]
fn primary_runtime_writes_redwal_to_promoted_timeline() {
    let data_path = temp_data_path("primary_replica_redwal_promoted_timeline");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .unwrap();
    rt.execute_query("INSERT INTO promoted_wal_items (id, name) VALUES (1, 'before')")
        .unwrap();
    rt.record_failover_timeline_promotion("replica-a", rt.primary_logical_head_lsn())
        .unwrap();
    let promoted_plan = rt.primary_replica_file_plan().unwrap();
    assert_eq!(promoted_plan.timeline, reddb_file::TimelineId(2));

    rt.execute_query("INSERT INTO promoted_wal_items (id, name) VALUES (2, 'after')")
        .unwrap();
    let head = rt.primary_logical_head_lsn();
    let promoted_seg =
        reddb_file::PrimaryReplicaWalSegment::read_from_path(promoted_plan.wal_segment_path(head))
            .unwrap();
    assert_eq!(promoted_seg.timeline, reddb_file::TimelineId(2));
    assert!(promoted_seg.records.iter().any(|r| r.lsn == head));

    let initial_plan = reddb_file::PrimaryReplicaFilePlan::new(
        PrimaryReplication::primary_replica_root_for(&data_path),
        reddb_file::TimelineId::initial(),
    );
    let initial_seg =
        reddb_file::PrimaryReplicaWalSegment::read_from_path(initial_plan.wal_segment_path(head))
            .unwrap();
    assert!(!initial_seg.records.iter().any(|r| r.lsn == head));
}

#[test]
fn runtime_reports_primary_replica_wal_retention_plan_from_slot_catalog() {
    let (_data_path, rt, wal_path) = seed_retention_fixture("primary_replica_wal_retention_plan");
    let retention = rt.primary_replica_wal_retention_plan().unwrap().unwrap();
    assert_eq!(
        (
            retention.oldest_required_lsn,
            retention.retained_bytes_before_prune,
            retention.retained_bytes_after_prune
        ),
        (Some(0), 7, 7)
    );
    assert!(retention.removable_segments.is_empty());
    let pruned = rt.prune_primary_replica_wal_segments().unwrap().unwrap();
    assert_eq!(
        (
            pruned.retained_bytes_before_prune,
            pruned.retained_bytes_after_prune
        ),
        (7, 7)
    );
    assert!(pruned.removed_segments.is_empty() && wal_path.exists());
}

#[test]
fn metrics_exports_primary_replica_wal_retention_plan() {
    let (_data_path, rt, _wal_path) =
        seed_retention_fixture("primary_replica_wal_retention_metrics");
    let metrics = scrape_metrics(&rt);
    for expected in [
        "reddb_primary_replica_wal_retained_bytes 7",
        "reddb_primary_replica_wal_retained_after_prune_bytes 7",
        "reddb_primary_replica_wal_oldest_required_lsn 0",
        "reddb_primary_replica_wal_removable_segments 0",
        "reddb_primary_replica_wal_retention_error 0",
    ] {
        assert!(metrics.contains(expected), "missing {expected}");
    }
}

#[test]
fn metrics_surfaces_primary_replica_wal_retention_errors() {
    let data_path = temp_data_path("primary_replica_wal_retention_metrics_error");
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    let path = rt.primary_replica_timeline_history_path().unwrap();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&path, b"corrupt timeline history").unwrap();
    assert!(scrape_metrics(&rt).contains("reddb_primary_replica_wal_retention_error 1"));
}

#[test]
fn runtime_prunes_primary_replica_redwal_segments_after_replica_ack() {
    let data_path = temp_data_path("primary_replica_wal_prune_on_ack");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .unwrap();
    let plan = rt.primary_replica_file_plan().unwrap();
    let segment_bytes: Vec<u64> = (0..=18)
        .map(|i| {
            let path = plan
                .append_wal_record(
                    i * plan.segment_bytes,
                    format!("committed-segment-{i}").as_bytes(),
                )
                .unwrap();
            fs::metadata(path).unwrap().len()
        })
        .collect();
    let retained_before: u64 = segment_bytes.iter().sum();

    let pinned = rt
        .ack_primary_replica_lsn_and_prune("replica-a", 0, 0, 0, 0)
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            pinned.oldest_required_lsn,
            pinned.retained_bytes_before_prune,
            pinned.retained_bytes_after_prune
        ),
        (Some(0), retained_before, retained_before)
    );
    assert!(pinned.removed_segments.is_empty());

    let ack_lsn = 18 * plan.segment_bytes;
    let pruned = rt
        .ack_primary_replica_lsn_and_prune("replica-a", ack_lsn, ack_lsn, 0, 0)
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            pruned.oldest_required_lsn,
            pruned.retained_bytes_before_prune,
            pruned.retained_bytes_after_prune,
            pruned.removed_segments.len()
        ),
        (
            Some(ack_lsn),
            retained_before,
            segment_bytes[3..].iter().sum(),
            3
        )
    );
    for i in 0..3 {
        assert!(!plan.wal_segment_path(i * plan.segment_bytes).exists());
    }
    for i in 3..=18 {
        let lsn = i * plan.segment_bytes;
        let seg = reddb_file::PrimaryReplicaWalSegment::read_from_path(plan.wal_segment_path(lsn))
            .unwrap();
        assert_eq!(
            (seg.timeline, seg.records.len(), seg.records[0].lsn),
            (reddb_file::TimelineId::initial(), 1, lsn)
        );
        assert_eq!(
            seg.records[0].payload,
            format!("committed-segment-{i}").as_bytes()
        );
    }
}
