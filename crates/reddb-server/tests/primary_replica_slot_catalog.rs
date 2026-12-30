#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, ExitCode};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::Duration;

use reddb_server::replication::primary::PrimaryReplication;
use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer, ReplicationConfig};

const SLOT_CRASH_CHILD_ENV: &str = "REDDB_PRIMARY_REPLICA_SLOT_RUNTIME_CRASH_CHILD";
const SLOT_CRASH_DATA_PATH_ENV: &str = "REDDB_PRIMARY_REPLICA_SLOT_RUNTIME_CRASH_DATA_PATH";
const PRIMARY_REPLICA_CRASH_ENV: &str = "REDDB_PRIMARY_REPLICA_CRASH_AT";

struct TempDataPath {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl std::ops::Deref for TempDataPath {
    type Target = std::path::Path;
    fn deref(&self) -> &std::path::Path {
        &self.path
    }
}

impl AsRef<std::ffi::OsStr> for TempDataPath {
    fn as_ref(&self) -> &std::ffi::OsStr {
        self.path.as_os_str()
    }
}

fn temp_data_path(name: &str) -> TempDataPath {
    let dir = tempfile::Builder::new()
        .prefix(&format!("reddb-test-{name}-"))
        .tempdir()
        .expect("");
    let path = dir.path().join(format!("{name}.rdb"));
    TempDataPath { _dir: dir, path }
}

fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

struct EnvGuard {
    previous: Vec<(&'static str, Option<String>)>,
}

impl EnvGuard {
    fn set(vars: &[(&'static str, &'static str)]) -> Self {
        let previous = vars
            .iter()
            .map(|(key, _)| (*key, std::env::var(key).ok()))
            .collect();
        for (key, value) in vars {
            std::env::set_var(key, value);
        }
        Self { previous }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (key, value) in self.previous.iter().rev() {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
    }
}

fn post_query_once(runtime: &RedDBRuntime, sql: &str) -> (u16, String) {
    post_query_once_with_commit_policy(runtime, sql, None)
}

fn post_query_once_with_commit_policy(
    runtime: &RedDBRuntime,
    sql: &str,
    commit_policy: Option<&str>,
) -> (u16, String) {
    let server = RedDBServer::new(runtime.clone());
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().expect("");
    let handle = thread::spawn(move || server.serve_one_on(listener));
    let escaped_sql = sql.replace('\\', "\\\\").replace('"', "\\\"");
    let body = match commit_policy {
        Some(policy) => format!(
            "{{\"query\":\"{}\",\"commit_policy\":\"{}\"}}",
            escaped_sql,
            policy.replace('\\', "\\\\").replace('"', "\\\"")
        ),
        None => format!("{{\"query\":\"{}\"}}", escaped_sql),
    };
    let request = format!(
        "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );

    let mut stream = TcpStream::connect(addr).expect("");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("");
    stream.write_all(request.as_bytes()).expect("");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("");
    handle.join().expect("").expect("");

    let (head, body) = response.split_once("\r\n\r\n").expect("");
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("");
    (status, body.to_string())
}

fn scrape_metrics(runtime: &RedDBRuntime) -> String {
    let server = RedDBServer::new(runtime.clone());
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().expect("");
    let handle = thread::spawn(move || server.serve_one_on(listener));

    let mut stream = TcpStream::connect(addr).expect("");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("");
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .expect("");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("");
    handle.join().expect("").expect("");
    assert!(response.starts_with("HTTP/1.1 200"));
    response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default()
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
        .expect("");
    let plan = reddb_file::PrimaryReplicaFilePlan::new(
        PrimaryReplication::primary_replica_root_for(&data_path),
        reddb_file::TimelineId(2),
    );
    history
        .write_to_path(plan.timeline_history_path())
        .expect("");
    {
        let primary = PrimaryReplication::new(Some(&data_path));
        assert_eq!(primary.register_replica("replica-a".to_string()), 0);
    }
    {
        let primary = PrimaryReplication::new(Some(&data_path));
        assert_eq!(primary.register_replica("replica-b".to_string()), 0);
    }
    let catalog = reddb_file::ReplicationSlotCatalog::read_from_path(plan.slots_path()).expect("");
    let ids: Vec<_> = catalog
        .slots
        .iter()
        .map(|slot| slot.replica_id.as_str())
        .collect();
    assert_eq!(ids, ["replica-a", "replica-b"]);
}

#[test]
fn primary_persists_reddb_file_replication_slot_catalog() {
    let data_path = temp_data_path("primary_replica_slot_catalog");

    {
        let primary = PrimaryReplication::new(Some(&data_path));
        primary.register_replica("replica-a".to_string());
        primary.note_replica_pull("replica-a", 12);
        primary.ack_replica_lsn("replica-a", 10, 8);
    }

    let catalog_path = PrimaryReplication::slot_catalog_path_for(&data_path);
    let catalog = reddb_file::ReplicationSlotCatalog::read_from_path(&catalog_path).expect("");
    let slot = catalog
        .slots
        .iter()
        .find(|slot| slot.replica_id == "replica-a")
        .expect("");
    assert_eq!(slot.restart_lsn, 8);
    assert_eq!(slot.confirmed_write_lsn, 10);
    assert_eq!(slot.confirmed_flush_lsn, 8);
    assert_eq!(slot.confirmed_apply_lsn, 8);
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
            primary.register_replica("replica-a".to_string());
            primary.ack_replica_lsn("replica-a", 10, 8);
        }
        let catalog_path = PrimaryReplication::slot_catalog_path_for(&data_path);
        let initial = reddb_file::ReplicationSlotCatalog::read_from_path(&catalog_path).expect("");

        let child = Command::new(std::env::current_exe().expect(""))
            .arg("--exact")
            .arg("primary_runtime_slot_catalog_crash_child")
            .arg("--nocapture")
            .env(SLOT_CRASH_CHILD_ENV, "1")
            .env(SLOT_CRASH_DATA_PATH_ENV, &data_path)
            .env(PRIMARY_REPLICA_CRASH_ENV, point)
            .status()
            .expect("");
        assert_eq!(child.code(), Some(173));

        let catalog = reddb_file::ReplicationSlotCatalog::read_from_path(&catalog_path).expect("");
        let slot = catalog
            .slots
            .iter()
            .find(|slot| slot.replica_id == "replica-a")
            .expect("");
        assert!(slot.confirmed_flush_lsn == 8 || slot.confirmed_flush_lsn == 80);
        assert_eq!(slot.confirmed_apply_lsn, slot.confirmed_flush_lsn);
        if slot.confirmed_flush_lsn == 8 {
            assert_eq!(catalog, initial);
        }

        let reopened = PrimaryReplication::new(Some(&data_path));
        let resume = reopened.register_replica("replica-a".to_string());
        assert!(resume == 8 || resume == 80);
    }
}

#[test]
fn primary_runtime_slot_catalog_crash_child() -> ExitCode {
    if std::env::var(SLOT_CRASH_CHILD_ENV).ok().as_deref() != Some("1") {
        return ExitCode::SUCCESS;
    }
    let data_path = PathBuf::from(std::env::var(SLOT_CRASH_DATA_PATH_ENV).expect(""));
    let primary = PrimaryReplication::new(Some(&data_path));
    primary.ack_replica_lsn("replica-a", 100, 80);
    ExitCode::from(1)
}

#[test]
fn primary_can_reopen_slots_from_binary_catalog_without_legacy_json() {
    let data_path = temp_data_path("primary_replica_slot_catalog_binary_only");

    {
        let primary = PrimaryReplication::new(Some(&data_path));
        primary.register_replica("replica-a".to_string());
        primary.ack_replica_lsn("replica-a", 17, 13);
    }
    fs::remove_file(PrimaryReplication::slot_path_for(&data_path)).expect("");

    let reopened = PrimaryReplication::new(Some(&data_path));
    let slot = reopened
        .slot_snapshots()
        .into_iter()
        .find(|slot| slot.replica_id == "replica-a")
        .expect("");
    assert_eq!(slot.restart_lsn, 13);
    assert_eq!(slot.confirmed_lsn(), 17);
    assert_eq!(reopened.register_replica("replica-a".to_string()), 13);
}

#[test]
fn primary_falls_back_to_legacy_slots_when_binary_catalog_is_corrupt() {
    let data_path = temp_data_path("primary_replica_slot_catalog_corrupt_binary");

    {
        let primary = PrimaryReplication::new(Some(&data_path));
        primary.register_replica("replica-a".to_string());
        primary.ack_replica_lsn("replica-a", 21, 14);
    }
    fs::write(
        PrimaryReplication::slot_catalog_path_for(&data_path),
        b"corrupt redslots",
    )
    .expect("");

    let reopened = PrimaryReplication::new(Some(&data_path));
    let slot = reopened
        .slot_snapshots()
        .into_iter()
        .find(|slot| slot.replica_id == "replica-a")
        .expect("");
    assert_eq!(slot.restart_lsn, 14);
    assert_eq!(slot.confirmed_lsn(), 21);
    assert_eq!(reopened.register_replica("replica-a".to_string()), 14);
}

#[test]
fn primary_runtime_materializes_reddb_file_wal_segments_for_commits() {
    let data_path = temp_data_path("primary_replica_redwal_runtime");

    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("");
    runtime.exec("INSERT INTO redwal_items (id, name) VALUES (1, 'alpha')");
    runtime.exec("INSERT INTO redwal_items (id, name) VALUES (2, 'beta')");

    let head_lsn = runtime.primary_logical_head_lsn();
    assert!(head_lsn >= 2);
    runtime
        .primary_replication()
        .expect("")
        .sync_durable_projections()
        .expect("");
    let plan = runtime.primary_replica_file_plan().expect("");
    let segment =
        reddb_file::PrimaryReplicaWalSegment::read_from_path(plan.wal_segment_path(head_lsn))
            .expect("");
    assert_eq!(segment.timeline, reddb_file::TimelineId::initial());
    assert!(segment.records.iter().any(|record| record.lsn == head_lsn));
    assert!(segment.records.len() >= 2);
}

#[test]
fn http_mutation_ack_n_commit_policy_fails_closed_without_replica_ack() {
    let _env_lock = env_lock().lock().expect("");
    let _env = EnvGuard::set(&[
        ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
        ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
        ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
    ]);
    let data_path = temp_data_path("primary_replica_http_ack_n_timeout");

    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("");

    let (status, body) = post_query_once(
        &runtime,
        "INSERT INTO ack_items (id, name) VALUES (1, 'alpha')",
    );
    assert_eq!(status, 504);
    assert!(body.contains("commit_uncertain: ") && body.contains("is stored on this server"));
    assert!(runtime.cdc_current_lsn() > 0);
}

#[test]
fn http_request_commit_policy_can_strengthen_and_wait_for_ack() {
    let _env_lock = env_lock().lock().expect("");
    let _env = EnvGuard::set(&[
        ("RED_PRIMARY_COMMIT_POLICY", "local"),
        ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
        ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
    ]);
    let data_path = temp_data_path("primary_replica_http_request_ack_n_timeout");

    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("");

    let (status, body) = post_query_once_with_commit_policy(
        &runtime,
        "INSERT INTO request_ack_items (id, name) VALUES (1, 'alpha')",
        Some("ack_n=1"),
    );
    assert_eq!(status, 504);
    assert!(body.contains("commit_uncertain: ") && body.contains("is stored on this server"));
}

#[test]
fn http_request_commit_policy_rejects_weaker_than_floor() {
    let _env_lock = env_lock().lock().expect("");
    let _env = EnvGuard::set(&[("RED_PRIMARY_COMMIT_POLICY", "quorum")]);
    let runtime = RedDBRuntime::in_memory().expect("");

    let (status, body) = post_query_once_with_commit_policy(
        &runtime,
        "INSERT INTO request_floor_items (id, name) VALUES (1, 'alpha')",
        Some("local"),
    );
    assert_eq!(status, 422);
    assert!(body.contains("COMMIT_POLICY_BELOW_FLOOR"));
}

#[test]
fn primary_runtime_writes_redwal_to_promoted_timeline() {
    let data_path = temp_data_path("primary_replica_redwal_promoted_timeline");

    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("");
    runtime.exec("INSERT INTO promoted_wal_items (id, name) VALUES (1, 'before')");
    runtime
        .record_failover_timeline_promotion("replica-a", runtime.primary_logical_head_lsn())
        .expect("");
    drop(runtime);
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("");

    let promoted_plan = runtime.primary_replica_file_plan().expect("");
    assert_eq!(promoted_plan.timeline, reddb_file::TimelineId(2));

    runtime.exec("INSERT INTO promoted_wal_items (id, name) VALUES (2, 'after')");
    let head_lsn = runtime.primary_logical_head_lsn();
    runtime
        .primary_replication()
        .expect("")
        .sync_durable_projections()
        .expect("");
    let promoted_segment = reddb_file::PrimaryReplicaWalSegment::read_from_path(
        promoted_plan.wal_segment_path(head_lsn),
    )
    .expect("");
    assert_eq!(promoted_segment.timeline, reddb_file::TimelineId(2));
    assert!(promoted_segment
        .records
        .iter()
        .any(|record| record.lsn == head_lsn));

    let initial_plan = reddb_file::PrimaryReplicaFilePlan::new(
        reddb_server::replication::primary::PrimaryReplication::primary_replica_root_for(
            &data_path,
        ),
        reddb_file::TimelineId::initial(),
    );
    let initial_segment = reddb_file::PrimaryReplicaWalSegment::read_from_path(
        initial_plan.wal_segment_path(head_lsn),
    )
    .expect("");
    assert!(!initial_segment
        .records
        .iter()
        .any(|record| record.lsn == head_lsn));
}

#[test]
fn runtime_reports_primary_replica_wal_retention_plan_from_slot_catalog() {
    let data_path = temp_data_path("primary_replica_wal_retention_plan");

    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    let plan = runtime.primary_replica_file_plan().expect("");

    let mut catalog = reddb_file::ReplicationSlotCatalog::new(reddb_file::TimelineId::initial());
    catalog
        .upsert(reddb_file::ReplicationSlot::new(
            "replica-a",
            reddb_file::TimelineId::initial(),
            0,
        ))
        .expect("");
    catalog.write_to_path(plan.slots_path()).expect("");

    let wal_path = plan.wal_segment_path(0);
    fs::create_dir_all(wal_path.parent().expect("")).expect("");
    fs::write(&wal_path, b"segment").expect("");

    let retention = runtime
        .primary_replica_wal_retention_plan()
        .expect("")
        .expect("");
    assert_eq!(retention.oldest_required_lsn, Some(0));
    assert_eq!(retention.retained_bytes_before_prune, 7);
    assert_eq!(retention.retained_bytes_after_prune, 7);
    assert!(retention.removable_segments.is_empty());

    let pruned = runtime
        .prune_primary_replica_wal_segments()
        .expect("")
        .expect("");
    assert_eq!(pruned.retained_bytes_before_prune, 7);
    assert_eq!(pruned.retained_bytes_after_prune, 7);
    assert!(pruned.removed_segments.is_empty());
    assert!(wal_path.exists());
}

#[test]
fn metrics_exports_primary_replica_wal_retention_plan() {
    let data_path = temp_data_path("primary_replica_wal_retention_metrics");

    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    let plan = runtime.primary_replica_file_plan().expect("");
    let mut catalog = reddb_file::ReplicationSlotCatalog::new(reddb_file::TimelineId::initial());
    catalog
        .upsert(reddb_file::ReplicationSlot::new(
            "replica-a",
            reddb_file::TimelineId::initial(),
            0,
        ))
        .expect("");
    catalog.write_to_path(plan.slots_path()).expect("");
    let wal_path = plan.wal_segment_path(0);
    fs::create_dir_all(wal_path.parent().expect("")).expect("");
    fs::write(&wal_path, b"segment").expect("");

    let metrics = scrape_metrics(&runtime);
    assert!(metrics.contains("reddb_primary_replica_wal_retained_bytes 7"));
    assert!(metrics.contains("reddb_primary_replica_wal_retained_after_prune_bytes 7"));
    assert!(metrics.contains("reddb_primary_replica_wal_oldest_required_lsn 0"));
    assert!(metrics.contains("reddb_primary_replica_wal_removable_segments 0"));
    assert!(metrics.contains("reddb_primary_replica_wal_retention_error 0"));
}

#[test]
fn metrics_surfaces_primary_replica_wal_retention_errors() {
    let data_path = temp_data_path("primary_replica_wal_retention_metrics_error");

    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).expect("");
    let path = runtime.primary_replica_timeline_history_path().expect("");
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("");
    }
    fs::write(&path, b"corrupt timeline history").expect("");

    let metrics = scrape_metrics(&runtime);
    assert!(metrics.contains("reddb_primary_replica_wal_retention_error 1"));
}

#[test]
fn runtime_prunes_primary_replica_redwal_segments_after_replica_ack() {
    let data_path = temp_data_path("primary_replica_wal_prune_on_ack");

    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("");
    let plan = runtime.primary_replica_file_plan().expect("");
    let opened = runtime.primary_logical_head_lsn();
    let mut segment_bytes = Vec::new();
    for index in 0..=18 {
        let lsn = (index * plan.segment_bytes).max(opened + 1);
        let payload = format!("committed-segment-{index}");
        let path = plan.append_wal_record(lsn, payload.as_bytes()).expect("");
        segment_bytes.push(fs::metadata(path).expect("").len());
    }
    let retained_before: u64 = segment_bytes.iter().sum();

    let pinned = runtime
        .ack_primary_replica_lsn_and_prune("replica-a", 0, 0, 0, 0)
        .expect("")
        .expect("");
    assert_eq!(pinned.oldest_required_lsn, Some(0));
    assert_eq!(pinned.retained_bytes_before_prune, retained_before);
    assert_eq!(pinned.retained_bytes_after_prune, retained_before);
    assert!(pinned.removed_segments.is_empty());

    let ack_lsn = 18 * plan.segment_bytes;
    let pruned = runtime
        .ack_primary_replica_lsn_and_prune("replica-a", ack_lsn, ack_lsn, 0, 0)
        .expect("")
        .expect("");

    assert_eq!(pruned.oldest_required_lsn, Some(ack_lsn));
    assert_eq!(pruned.retained_bytes_before_prune, retained_before);
    assert_eq!(
        pruned.retained_bytes_after_prune,
        segment_bytes[3..].iter().sum::<u64>()
    );
    assert_eq!(pruned.removed_segments.len(), 3);
    for index in 0..3 {
        assert!(!plan.wal_segment_path(index * plan.segment_bytes).exists());
    }
    for index in 3..=18 {
        let lsn = index * plan.segment_bytes;
        let path = plan.wal_segment_path(lsn);
        assert!(path.exists());
        let segment = reddb_file::PrimaryReplicaWalSegment::read_from_path(path).expect("");
        assert_eq!(segment.timeline, reddb_file::TimelineId::initial());
        assert_eq!(segment.records.len(), 1);
        assert_eq!(segment.records[0].lsn, lsn);
        assert_eq!(
            segment.records[0].payload,
            format!("committed-segment-{index}").as_bytes()
        );
    }
}
