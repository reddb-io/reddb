//! True multi-process OS-level (`red` binary) automatic failover E2E test:
//! spawns witness + primary (`ack_n=1`) + replica, hard-kills primary, and verifies
//! in-place automatic promotion with zero committed writes lost and witness isolation.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use reddb::grpc::proto::red_db_client::RedDbClient;
use reddb::grpc::proto::supervisor::red_db_supervisor_client::RedDbSupervisorClient;
use reddb::grpc::proto::supervisor::SupervisorStatusRequest;
use reddb::grpc::proto::tonic::{Code, Request};
use reddb::grpc::proto::Empty;

use crate::repl_helpers::{free_ports, http_try_request, red_binary, wait_for_probe, ChildGuard};

fn spawn_supervised(
    role: &str,
    node_id: &str,
    path: &Path,
    http_port: Option<u16>,
    grpc_port: u16,
    primary_addr: Option<&str>,
    peers: &str,
    sync_quorum: bool,
    log_path: PathBuf,
) -> ChildGuard {
    let mut cmd = Command::new(red_binary());
    cmd.args([
        "server",
        "--role",
        role,
        "--path",
        path.to_str().expect("utf-8 path"),
        "--grpc-bind",
        &format!("127.0.0.1:{grpc_port}"),
        "--no-auth",
    ]);
    if let Some(hp) = http_port {
        cmd.args(["--http-bind", &format!("127.0.0.1:{hp}")]);
    }
    if let Some(paddr) = primary_addr {
        cmd.args(["--primary-addr", paddr]);
    }
    cmd.envs([
        ("REDDB_NODE_ID", node_id),
        (
            "REDDB_GRPC_ADVERTISE_ADDR",
            &format!("http://127.0.0.1:{grpc_port}"),
        ),
        ("REDDB_SUPERVISOR_PEERS", peers),
        ("REDDB_SUPERVISOR_HEARTBEAT_MS", "50"),
        ("REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS", "220"),
        ("REDDB_SUPERVISOR_ELECTION_JITTER_MS", "60"),
        ("REDDB_SUPERVISOR_LEASE_WINDOW_MS", "900"),
        ("REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS", "500"),
    ]);
    if http_port.is_some() {
        cmd.env("RED_BACKUP_ON_SHUTDOWN", "false");
    }
    if sync_quorum {
        cmd.envs([
            ("RED_REPLICATION_QUORUM_MODE", "sync"),
            ("RED_REPLICATION_QUORUM_MIN_REPLICAS", "1"),
        ]);
    }
    ChildGuard::spawn_logged(cmd, log_path)
}

#[test]
fn cli_multiprocess_two_data_plus_witness_sigkill_automatic_failover() {
    let dir = tempfile::tempdir().expect("multiprocess fixture");
    let p = free_ports(5);
    let (p_http, p_grpc, r_http, r_grpc, w_grpc) = (p[0], p[1], p[2], p[3], p[4]);
    let (p_addr, r_addr, w_addr) = (
        format!("http://127.0.0.1:{p_grpc}"),
        format!("http://127.0.0.1:{r_grpc}"),
        format!("http://127.0.0.1:{w_grpc}"),
    );
    let peers = format!("cli-primary={p_addr},cli-replica={r_addr},cli-witness={w_addr}|witness");

    let witness_dir = dir.path().join("witness_state");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio test rt");

    let mut witness = spawn_supervised(
        "witness",
        "cli-witness",
        &witness_dir,
        None,
        w_grpc,
        None,
        &peers,
        false,
        dir.path().join("witness.log"),
    );
    rt.block_on(async {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if let Ok(mut c) = RedDbSupervisorClient::connect(w_addr.clone()).await {
                if let Ok(resp) = c
                    .supervisor_status(Request::new(SupervisorStatusRequest {}))
                    .await
                {
                    let st = resp.into_inner();
                    assert_eq!(st.profile, "witness");
                    assert_eq!(st.role, "witness");
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        panic!(
            "witness CLI process did not come up\nlog:\n{}",
            witness.read_log()
        );
    });

    rt.block_on(async {
        let mut data_client = RedDbClient::connect(w_addr.clone())
            .await
            .expect("connect witness tcp");
        let err = data_client
            .health(Request::new(Empty {}))
            .await
            .expect_err("witness must not serve RedDb data plane");
        assert_eq!(err.code(), Code::Unimplemented);
    });
    let has_rdb = std::fs::read_dir(&witness_dir)
        .expect("read witness dir")
        .filter_map(Result::ok)
        .any(|e| e.path().extension().and_then(|ext| ext.to_str()) == Some("rdb"));
    assert!(!has_rdb, "witness process must create zero .rdb files");

    let mut primary = spawn_supervised(
        "primary",
        "cli-primary",
        &dir.path().join("primary.rdb"),
        Some(p_http),
        p_grpc,
        None,
        &peers,
        true,
        dir.path().join("primary.log"),
    );
    wait_for_probe(
        &mut primary,
        p_http,
        "primary",
        "/health/live",
        Duration::from_secs(30),
    );

    let mut replica = spawn_supervised(
        "replica",
        "cli-replica",
        &dir.path().join("replica.rdb"),
        Some(r_http),
        r_grpc,
        Some(&p_addr),
        &peers,
        false,
        dir.path().join("replica.log"),
    );
    wait_for_probe(
        &mut replica,
        r_http,
        "replica",
        "/health/live",
        Duration::from_secs(30),
    );

    let (st, body) = http_try_request(
        p_http,
        "POST",
        "/query",
        Some(r#"{"query":"CREATE TABLE mp_orders (id INT, note TEXT)","commit_policy":"local"}"#),
        10,
    )
    .expect("create table");
    assert_eq!(st, 200, "create table failed: {body}");

    for i in 1..=20 {
        let payload = format!(
            r#"{{"query":"INSERT INTO mp_orders (id, note) VALUES ({i}, 'mp-{i}')","commit_policy":"ack_n=1"}}"#
        );
        let (code, reply) =
            http_try_request(p_http, "POST", "/query", Some(&payload), 10).expect("ack_n=1 insert");
        assert_eq!(code, 200, "ack_n=1 insert {i} failed: {reply}");
    }

    rt.block_on(async {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(mut c) = RedDbSupervisorClient::connect(w_addr.clone()).await {
                if let Ok(resp) = c
                    .supervisor_status(Request::new(SupervisorStatusRequest {}))
                    .await
                {
                    if resp.into_inner().commit_watermark > 0 {
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    });

    let t_kill = Instant::now();
    primary.kill_hard();

    let post_write_ms = loop {
        assert!(
            t_kill.elapsed() < Duration::from_secs(10),
            "replica OS process did not auto-promote after primary SIGKILL\nreplica log:\n{}\nwitness log:\n{}",
            replica.read_log(), witness.read_log()
        );
        if let Ok((200, _)) = http_try_request(
            r_http,
            "POST",
            "/query",
            Some(
                r#"{"query":"INSERT INTO mp_orders (id, note) VALUES (21, 'post-sigkill')","commit_policy":"local"}"#,
            ),
            10,
        ) {
            break t_kill.elapsed().as_millis();
        }
        std::thread::sleep(Duration::from_millis(20));
    };

    let (status_code, count_body) = http_try_request(
        r_http,
        "POST",
        "/query",
        Some(r#"{"query":"SELECT COUNT(*) AS cnt FROM mp_orders"}"#),
        10,
    )
    .expect("count after sigkill failover");
    assert_eq!(status_code, 200, "{count_body}");
    assert!(
        count_body.contains("21"),
        "expected 21 total rows, got: {count_body}"
    );

    let new_term = rt.block_on(async {
        let mut c = RedDbSupervisorClient::connect(r_addr.clone())
            .await
            .expect("connect promoted replica supervisor");
        let st = c
            .supervisor_status(Request::new(SupervisorStatusRequest {}))
            .await
            .expect("status")
            .into_inner();
        assert_eq!(st.role, "primary");
        assert!(st.term >= 2);
        st.term
    });

    println!(
        "[BENCHMARK][OS-MultiProcess-SIGKILL][2-Data+1-Witness] first_post_failover_http_write_ms={post_write_ms} new_term={new_term} rows_preserved=20/20"
    );
    replica.kill_hard();
    witness.kill_hard();
}
