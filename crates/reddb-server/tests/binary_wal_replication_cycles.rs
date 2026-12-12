use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::auth::policies::Policy;
use reddb_server::auth::store::PrincipalRef;
use reddb_server::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb_server::replication::{CausalBookmark, ReplicationConfig, DEFAULT_REPLICATION_TERM};
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const CHILD_ENV: &str = "REDDB_BINARY_WAL_CYCLE_CHILD";
const ENDPOINT_ENV: &str = "REDDB_BINARY_WAL_CYCLE_ENDPOINT";
const REPLICA_PATH_ENV: &str = "REDDB_BINARY_WAL_CYCLE_REPLICA_PATH";
const PHASE_ENV: &str = "REDDB_BINARY_WAL_CYCLE_PHASE";
const TARGET_LSN_ENV: &str = "REDDB_BINARY_WAL_CYCLE_TARGET_LSN";
const READY_PATH_ENV: &str = "REDDB_BINARY_WAL_CYCLE_READY_PATH";
const RELEASE_PATH_ENV: &str = "REDDB_BINARY_WAL_CYCLE_RELEASE_PATH";
const EXPECTED_STATE_ENV: &str = "REDDB_BINARY_WAL_CYCLE_EXPECTED_STATE";
const REPLICA_LOOP_CRASH_ENV: &str = "REDDB_REPLICA_LOOP_CRASH_AT";
const REPLICA_LOOP_CRASH_LSN_ENV: &str = "REDDB_REPLICA_LOOP_CRASH_LSN";
const AFTER_CURSOR_BEFORE_ACK: &str = "after_cursor_before_ack";
const BEFORE_PROGRESS_COMMIT: &str = "before_progress_commit";
const REPLICA_ID: &str = "follower";

async fn start_grpc_server(
    primary: RedDBRuntime,
    store: Arc<AuthStore>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind gRPC listener");
    let port = listener.local_addr().unwrap().port();
    let server = RedDBGrpcServer::with_options(
        primary,
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{port}"),
            tls: None,
        },
        store,
    );
    let task = tokio::spawn(async move {
        server.serve_on(listener).await.expect("gRPC server");
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .is_err()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "gRPC server never came up on {port}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (format!("http://127.0.0.1:{port}"), task)
}

fn config_u64(rt: &RedDBRuntime, key: &str) -> Option<u64> {
    match rt.db().store().get_config(key) {
        Some(Value::Integer(v)) => u64::try_from(v).ok(),
        Some(Value::UnsignedInteger(v)) => Some(v),
        Some(Value::Text(v)) => v.parse().ok(),
        _ => None,
    }
}

fn config_text(rt: &RedDBRuntime, key: &str) -> Option<String> {
    match rt.db().store().get_config(key) {
        Some(Value::Text(v)) => Some(v.to_string()),
        _ => None,
    }
}

fn query_count(rt: &RedDBRuntime, sql: &str) -> Option<usize> {
    rt.execute_query(sql).ok().map(|r| r.result.records.len())
}

fn phase_visible(rt: &RedDBRuntime, phase: u8) -> bool {
    match phase {
        1 => {
            query_count(rt, "SELECT id FROM cycle_items") == Some(6)
                && query_count(
                    rt,
                    "SELECT id FROM cycle_items WHERE id = 'phase1-4' AND value = 14",
                ) == Some(1)
        }
        2 => {
            query_count(rt, "SELECT id FROM cycle_items") == Some(8)
                && query_count(
                    rt,
                    "SELECT id FROM cycle_items WHERE id = 'phase1-0' AND value = 100",
                ) == Some(1)
                && query_count(rt, "SELECT id FROM cycle_items WHERE id = 'before'") == Some(0)
                && query_count(rt, "SELECT id FROM cycle_items WHERE id = 'phase2-2'") == Some(1)
        }
        _ => false,
    }
}

fn open_stopped_replica(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_replication(ReplicationConfig::replica("127.0.0.1:1"))
            .with_replica_loop_enabled(false),
    )
    .expect("reopen persisted replica")
}

#[test]
fn native_replica_cycle_child() {
    if std::env::var(CHILD_ENV).ok().as_deref() != Some("1") {
        return;
    }
    let endpoint = std::env::var(ENDPOINT_ENV).unwrap();
    let replica_path = PathBuf::from(std::env::var_os(REPLICA_PATH_ENV).unwrap());
    let phase: u8 = std::env::var(PHASE_ENV).unwrap().parse().unwrap();
    let target_lsn: u64 = std::env::var(TARGET_LSN_ENV).unwrap().parse().unwrap();
    let ready_path = PathBuf::from(std::env::var_os(READY_PATH_ENV).unwrap());
    let release_path = PathBuf::from(std::env::var_os(RELEASE_PATH_ENV).unwrap());
    let expected_state = std::env::var(EXPECTED_STATE_ENV).ok();

    let mut replication = ReplicationConfig::replica(endpoint);
    replication.max_batch_size = if phase == 2 { 1 } else { 2 };
    replication.poll_interval_ms = 20;
    let replica = RedDBRuntime::with_options(
        RedDBOptions::persistent(replica_path).with_replication(replication),
    )
    .expect("replica runtime starts");
    std::fs::write(&ready_path, b"ready").unwrap();
    let crash_expected = std::env::var_os(REPLICA_LOOP_CRASH_ENV).is_some();

    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        let cursor = config_u64(&replica, "replication.last_applied_lsn").unwrap_or(0);
        let relay_applied = replica
            .replica_relay_manifest(REPLICA_ID)
            .unwrap()
            .map(|m| m.applied_lsn)
            .unwrap_or(0);
        let state = config_text(&replica, "replication.state");
        if expected_state
            .as_deref()
            .is_some_and(|e| state.as_deref() == Some(e))
        {
            return;
        }
        if expected_state.is_none()
            && !crash_expected
            && cursor >= target_lsn
            && relay_applied >= target_lsn
            && state.as_deref() == Some("healthy")
            && phase_visible(&replica, phase)
            && release_path.exists()
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "replica phase {phase} did not converge: cursor={cursor} relay={relay_applied} target={target_lsn} state={state:?}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[derive(Clone)]
struct ReplicaChildContext {
    endpoint: String,
    replica_path: PathBuf,
    api_key: String,
}

fn spawn_replica_child(
    ctx: ReplicaChildContext,
    phase: u8,
    target_lsn: u64,
    ready_path: PathBuf,
    release_path: PathBuf,
    crash_point: Option<&'static str>,
    expected_state: Option<&'static str>,
) -> tokio::task::JoinHandle<ExitStatus> {
    tokio::task::spawn_blocking(move || {
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["native_replica_cycle_child", "--exact", "--nocapture"])
            .env(CHILD_ENV, "1")
            .env(ENDPOINT_ENV, ctx.endpoint)
            .env(REPLICA_PATH_ENV, ctx.replica_path)
            .env(PHASE_ENV, phase.to_string())
            .env(TARGET_LSN_ENV, target_lsn.to_string())
            .env(READY_PATH_ENV, ready_path)
            .env(RELEASE_PATH_ENV, release_path)
            .env("REDDB_REPLICATION_USERNAME", REPLICA_ID)
            .env("REDDB_REPLICATION_API_KEY", ctx.api_key)
            .env_remove("REDDB_REPLICATION_USERNAME_FILE")
            .env_remove("REDDB_REPLICATION_API_KEY_FILE");
        if let Some(cp) = crash_point {
            cmd.env(REPLICA_LOOP_CRASH_ENV, cp)
                .env(REPLICA_LOOP_CRASH_LSN_ENV, target_lsn.to_string());
        } else {
            cmd.env_remove(REPLICA_LOOP_CRASH_ENV)
                .env_remove(REPLICA_LOOP_CRASH_LSN_ENV);
        }
        if let Some(st) = expected_state {
            cmd.env(EXPECTED_STATE_ENV, st);
        } else {
            cmd.env_remove(EXPECTED_STATE_ENV);
        }
        cmd.status().expect("run replica child")
    })
}

async fn wait_for_ready_file(path: &Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !path.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "replica did not finish bootstrap"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn replica_ack_lsn(primary: &RedDBRuntime) -> u64 {
    primary
        .primary_replica_snapshots()
        .iter()
        .find(|s| s.id == REPLICA_ID)
        .map(|s| s.last_acked_lsn)
        .unwrap_or(0)
}

async fn wait_for_ack(primary: &RedDBRuntime, target_lsn: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while replica_ack_lsn(primary) < target_lsn {
        assert!(
            tokio::time::Instant::now() < deadline,
            "replica did not ACK {target_lsn}; last ACK {}",
            replica_ack_lsn(primary)
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn join_child(child: tokio::task::JoinHandle<ExitStatus>, phase: &str, expected_code: i32) {
    let status = tokio::time::timeout(Duration::from_secs(30), child)
        .await
        .unwrap_or_else(|_| panic!("replica phase {phase} child timed out"))
        .expect("replica child joins");
    assert_eq!(
        status.code(),
        Some(expected_code),
        "phase {phase} returned {status}"
    );
}

fn assert_persisted_replica(
    path: &Path,
    phase: u8,
    first_lsn: u64,
    target_lsn: u64,
    min_segments: usize,
) {
    let replica = open_stopped_replica(path);
    assert!(phase_visible(&replica, phase), "phase {phase} rows persist");
    assert_eq!(
        config_u64(&replica, "replication.last_applied_lsn"),
        Some(target_lsn)
    );
    assert!(
        config_u64(&replica, "replication.last_seen_primary_lsn").is_some_and(|l| l >= target_lsn)
    );
    for lsn in [first_lsn, target_lsn] {
        replica
            .wait_for_bookmark(
                &CausalBookmark::new(DEFAULT_REPLICATION_TERM, lsn),
                Duration::ZERO,
            )
            .expect("verified WAL range");
    }
    let err = replica
        .wait_for_bookmark(
            &CausalBookmark::new(DEFAULT_REPLICATION_TERM, first_lsn - 1),
            Duration::ZERO,
        )
        .expect_err("snapshot cursor has no verified WAL term");
    assert!(err.to_string().contains("precedes verified WAL"), "{err}");
    let m = replica.replica_relay_manifest(REPLICA_ID).unwrap().unwrap();
    assert_eq!(
        (m.received_lsn, m.flushed_lsn, m.applied_lsn),
        (target_lsn, target_lsn, target_lsn)
    );
    assert!(
        m.segments.len() >= min_segments,
        "segments={}",
        m.segments.len()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_binary_replica_resumes_after_process_restart_with_durable_cursor_and_relay() {
    let dir = tempfile::tempdir().unwrap();
    let replica_path = dir.path().join("replica.rdb");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(dir.path().join("primary.rdb"))
            .with_replication(ReplicationConfig::primary()),
    )
    .unwrap();
    primary
        .execute_query("CREATE TABLE cycle_items (id TEXT, value INTEGER)")
        .unwrap();
    primary
        .execute_query("INSERT INTO cycle_items (id, value) VALUES ('before', 1)")
        .unwrap();

    let store = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    store
        .create_user(REPLICA_ID, "test-password", Role::Read)
        .unwrap();
    let api_key = store
        .create_api_key(REPLICA_ID, "binary-cycle", Role::Read)
        .unwrap();
    let policy = Policy::from_json_str(
        r#"{"id":"binary_cycle_replication","version":1,"statements":[{"effect":"allow","actions":["cluster:replication:stream","cluster:replication:ack"],"resources":["cluster:replication"]}]}"#,
    )
    .unwrap();
    store.put_policy(policy).unwrap();
    store
        .attach_policy(
            PrincipalRef::User(UserId::platform(REPLICA_ID)),
            "binary_cycle_replication",
        )
        .unwrap();

    let (endpoint, server_task) = start_grpc_server(primary.clone(), store.clone()).await;
    let ctx = ReplicaChildContext {
        endpoint,
        replica_path: replica_path.clone(),
        api_key: api_key.key,
    };

    let p1_base = primary.primary_logical_head_lsn();
    let p1_target = p1_base.saturating_add(5);
    let p1_ready = dir.path().join("phase1.ready");
    let p1_child = spawn_replica_child(
        ctx.clone(),
        1,
        p1_target,
        p1_ready.clone(),
        dir.path().join("phase1.release"),
        Some(AFTER_CURSOR_BEFORE_ACK),
        None,
    );
    let slot_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !primary
        .primary_replica_snapshots()
        .iter()
        .any(|s| s.id == REPLICA_ID)
    {
        assert!(
            tokio::time::Instant::now() < slot_deadline,
            "replica slot missing"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wait_for_ready_file(&p1_ready).await;
    assert_eq!(primary.primary_logical_head_lsn(), p1_base);
    for i in 0..5 {
        primary
            .execute_query(&format!(
                "INSERT INTO cycle_items (id, value) VALUES ('phase1-{i}', {})",
                i + 10
            ))
            .unwrap();
    }
    assert_eq!(primary.primary_logical_head_lsn(), p1_target);
    join_child(p1_child, "1 crash", 177).await;
    assert!(replica_ack_lsn(&primary) < p1_target);
    assert_persisted_replica(&replica_path, 1, p1_base + 1, p1_target, 3);

    let rec_release = dir.path().join("phase1-recovery.release");
    let rec_child = spawn_replica_child(
        ctx.clone(),
        1,
        p1_target,
        dir.path().join("phase1-recovery.ready"),
        rec_release.clone(),
        None,
        None,
    );
    wait_for_ack(&primary, p1_target).await;
    std::fs::write(&rec_release, b"release").unwrap();
    join_child(rec_child, "1 recovery", 0).await;
    assert_persisted_replica(&replica_path, 1, p1_base + 1, p1_target, 3);

    primary
        .execute_query("UPDATE cycle_items SET value = 100 WHERE id = 'phase1-0'")
        .unwrap();
    primary
        .execute_query("DELETE FROM cycle_items WHERE id = 'before'")
        .unwrap();
    for i in 0..3 {
        primary
            .execute_query(&format!(
                "INSERT INTO cycle_items (id, value) VALUES ('phase2-{i}', {})",
                i + 20
            ))
            .unwrap();
    }
    let p2_target = primary.primary_logical_head_lsn();
    assert_eq!(p2_target, p1_target + 5);

    let interrupted = spawn_replica_child(
        ctx.clone(),
        2,
        p2_target,
        dir.path().join("phase2-crash.ready"),
        dir.path().join("phase2-crash.release"),
        Some(BEFORE_PROGRESS_COMMIT),
        None,
    );
    join_child(interrupted, "2 crash before progress commit", 177).await;
    assert!(replica_ack_lsn(&primary) < p2_target);
    {
        let replica = open_stopped_replica(&replica_path);
        let cursor = config_u64(&replica, "replication.last_applied_lsn").unwrap();
        assert!((p1_target..p2_target).contains(&cursor));
        let m = replica.replica_relay_manifest(REPLICA_ID).unwrap().unwrap();
        assert_eq!((m.flushed_lsn, m.applied_lsn), (cursor, cursor));
        replica
            .wait_for_bookmark(
                &CausalBookmark::new(DEFAULT_REPLICATION_TERM, cursor),
                Duration::ZERO,
            )
            .unwrap();
        assert!(replica
            .wait_for_bookmark(
                &CausalBookmark::new(DEFAULT_REPLICATION_TERM, p2_target),
                Duration::ZERO
            )
            .is_err());
        assert_eq!(
            query_count(&replica, "SELECT * FROM cycle_items WHERE id = 'phase2-2'"),
            Some(0)
        );
    }

    let p2_release = dir.path().join("phase2.release");
    let p2_child = spawn_replica_child(
        ctx.clone(),
        2,
        p2_target,
        dir.path().join("phase2.ready"),
        p2_release.clone(),
        None,
        None,
    );
    wait_for_ack(&primary, p2_target).await;
    std::fs::write(&p2_release, b"release").unwrap();
    join_child(p2_child, "2 restart", 0).await;
    assert_persisted_replica(&replica_path, 2, p1_base + 1, p2_target, 6);

    server_task.abort();
    let _ = server_task.await;

    let behind = RedDBRuntime::with_options(
        RedDBOptions::persistent(dir.path().join("behind-primary.rdb"))
            .with_replication(ReplicationConfig::primary()),
    )
    .unwrap();
    assert_eq!(behind.primary_logical_head_lsn(), 0);
    let (behind_endpoint, behind_task) = start_grpc_server(behind.clone(), store).await;
    let behind_ready = dir.path().join("behind-primary.ready");
    let behind_child = spawn_replica_child(
        ReplicaChildContext {
            endpoint: behind_endpoint,
            ..ctx
        },
        2,
        p2_target,
        behind_ready.clone(),
        dir.path().join("behind-primary.release"),
        None,
        Some("rejoin_primary_behind"),
    );
    wait_for_ready_file(&behind_ready).await;
    join_child(behind_child, "behind-primary fence", 0).await;
    assert_eq!(replica_ack_lsn(&behind), 0);
    behind_task.abort();
}
