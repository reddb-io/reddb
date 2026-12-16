//! True multi-process OS-level (`red` binary) automatic failover E2E test:
//! spawns 3 separate OS processes:
//!   1. `red server --role witness` (ZERO `RedDBRuntime`, ZERO `.rdb` file)
//!   2. `red server --role primary` (sync `ack_n=1` quorum)
//!   3. `red server --role replica`
//!
//! Commits real HTTP `/query` writes under `ack_n=1`, sends OS-level `kill()`
//! (SIGKILL / TerminateProcess) to the Primary process, measures exact
//! end-to-end automatic failover latency until the Replica process promotes
//! in-place without restarting and serves a new HTTP write, and verifies:
//!   - ZERO committed writes lost
//!   - Witness created ZERO `.rdb` files and returns `UNIMPLEMENTED` on `RedDb::health`

use std::fs::File;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use reddb::grpc::proto::red_db_client::RedDbClient;
use reddb::grpc::proto::supervisor::red_db_supervisor_client::RedDbSupervisorClient;
use reddb::grpc::proto::supervisor::SupervisorStatusRequest;
use reddb::grpc::proto::tonic::{Code, Request};
use reddb::grpc::proto::Empty;

// Give the three processes time for durable heartbeats on a busy disk
// while preserving the ten-second limit from SIGKILL to accepted write.
const SUPERVISOR_TIMINGS: [(&str, &str); 5] = [
    ("REDDB_SUPERVISOR_HEARTBEAT_MS", "200"),
    ("REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS", "1500"),
    ("REDDB_SUPERVISOR_ELECTION_JITTER_MS", "300"),
    ("REDDB_SUPERVISOR_LEASE_WINDOW_MS", "5000"),
    ("REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS", "4000"),
];

fn red_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_red"))
}

fn free_ports(count: usize) -> Vec<u16> {
    let mut listeners = Vec::with_capacity(count);
    for _ in 0..count {
        listeners.push(TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"));
    }
    listeners
        .iter()
        .map(|l| l.local_addr().expect("local addr").port())
        .collect()
}

struct ChildGuard {
    child: Child,
    log_path: PathBuf,
}

impl ChildGuard {
    fn kill_hard(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn read_log(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn http_request(
    port: u16,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).map_err(|e| e.to_string())?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| e.to_string())?;
    let payload = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream
        .write_all(req.as_bytes())
        .map_err(|e| e.to_string())?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).map_err(|e| e.to_string())?;
    let (head, body_part) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("malformed HTTP response: {raw}"))?;
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| format!("missing HTTP status in {head}"))?;
    Ok((status, body_part.to_string()))
}

fn wait_for_http_health(port: u16, child: &mut ChildGuard, label: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if let Ok(Some(status)) = child.child.try_wait() {
            panic!(
                "{label} exited prematurely with {status}\nlog:\n{}",
                child.read_log()
            );
        }
        if let Ok((code, _)) = http_request(port, "GET", "/health/live", None) {
            if code == 200 {
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(40));
    }
    panic!(
        "{label} did not become HTTP-ready\nlog:\n{}",
        child.read_log()
    );
}

fn spawn_cli_witness(
    state_dir: &Path,
    grpc_port: u16,
    peers: &str,
    log_path: PathBuf,
) -> ChildGuard {
    let out = File::create(&log_path).expect("witness log");
    let err = out.try_clone().expect("clone witness log");
    let mut cmd = Command::new(red_binary());
    cmd.args([
        "server",
        "--role",
        "witness",
        "--path",
        state_dir.to_str().unwrap(),
        "--grpc-bind",
        &format!("127.0.0.1:{grpc_port}"),
        "--no-auth",
    ])
    .env("REDDB_NODE_ID", "cli-witness")
    .env(
        "REDDB_GRPC_ADVERTISE_ADDR",
        format!("http://127.0.0.1:{grpc_port}"),
    )
    .env("REDDB_SUPERVISOR_PEERS", peers)
    .envs(SUPERVISOR_TIMINGS)
    .stdout(Stdio::from(out))
    .stderr(Stdio::from(err));
    let child = cmd.spawn().expect("spawn witness child");
    ChildGuard { child, log_path }
}

fn spawn_cli_data_node(
    role: &str,
    node_id: &str,
    db_path: &Path,
    http_port: u16,
    grpc_port: u16,
    primary_addr: Option<&str>,
    peers: &str,
    sync_quorum: bool,
    log_path: PathBuf,
) -> ChildGuard {
    let out = File::create(&log_path).expect("data log");
    let err = out.try_clone().expect("clone data log");
    let mut cmd = Command::new(red_binary());
    cmd.args([
        "server",
        "--role",
        role,
        "--path",
        db_path.to_str().unwrap(),
        "--http-bind",
        &format!("127.0.0.1:{http_port}"),
        "--grpc-bind",
        &format!("127.0.0.1:{grpc_port}"),
        "--no-auth",
    ]);
    if let Some(paddr) = primary_addr {
        cmd.args(["--primary-addr", paddr]);
    }
    cmd.env("REDDB_NODE_ID", node_id)
        .env(
            "REDDB_GRPC_ADVERTISE_ADDR",
            format!("http://127.0.0.1:{grpc_port}"),
        )
        .env("REDDB_SUPERVISOR_PEERS", peers)
        .envs(SUPERVISOR_TIMINGS)
        .env("RED_BACKUP_ON_SHUTDOWN", "false");
    if sync_quorum {
        cmd.env("RED_REPLICATION_QUORUM_MODE", "sync")
            .env("RED_REPLICATION_QUORUM_MIN_REPLICAS", "1");
    }
    cmd.stdout(Stdio::from(out)).stderr(Stdio::from(err));
    let child = cmd.spawn().expect("spawn data child");
    ChildGuard { child, log_path }
}

#[test]
fn cli_multiprocess_two_data_plus_witness_sigkill_automatic_failover() {
    let dir = tempfile::tempdir().expect("multiprocess fixture");
    let ports = free_ports(5);
    let (p_http, p_grpc, r_http, r_grpc, w_grpc) =
        (ports[0], ports[1], ports[2], ports[3], ports[4]);

    let p_addr = format!("http://127.0.0.1:{p_grpc}");
    let r_addr = format!("http://127.0.0.1:{r_grpc}");
    let w_addr = format!("http://127.0.0.1:{w_grpc}");
    let peers = format!("cli-primary={p_addr},cli-replica={r_addr},cli-witness={w_addr}|witness");

    let witness_dir = dir.path().join("witness_state");
    let primary_path = dir.path().join("primary.rdb");
    let replica_path = dir.path().join("replica.rdb");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio test rt");

    // 1. Spawn Witness OS process (`red server --role witness`)
    let mut witness =
        spawn_cli_witness(&witness_dir, w_grpc, &peers, dir.path().join("witness.log"));
    rt.block_on(async {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if let Ok(mut client) = RedDbSupervisorClient::connect(w_addr.clone()).await {
                if let Ok(resp) = client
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

    // Verify Witness rejects data-plane RedDb::health with UNIMPLEMENTED and has zero .rdb files.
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
        .unwrap()
        .filter_map(Result::ok)
        .any(|e| e.path().extension().and_then(|ext| ext.to_str()) == Some("rdb"));
    assert!(!has_rdb, "witness process must create zero .rdb files");

    // 2. Spawn Primary & Replica OS processes
    let mut primary = spawn_cli_data_node(
        "primary",
        "cli-primary",
        &primary_path,
        p_http,
        p_grpc,
        None,
        &peers,
        true,
        dir.path().join("primary.log"),
    );
    wait_for_http_health(p_http, &mut primary, "primary");

    let mut replica = spawn_cli_data_node(
        "replica",
        "cli-replica",
        &replica_path,
        r_http,
        r_grpc,
        Some(&p_addr),
        &peers,
        false,
        dir.path().join("replica.log"),
    );
    wait_for_http_health(r_http, &mut replica, "replica");

    // 3. Commit 20 real HTTP `/query` writes under `ack_n=1`!
    let (st, body) = http_request(
        p_http,
        "POST",
        "/query",
        Some(r#"{"query":"CREATE TABLE mp_orders (id INT, note TEXT)","commit_policy":"local"}"#),
    )
    .expect("create table");
    assert_eq!(st, 200, "create table failed: {body}");

    for i in 1..=20 {
        let payload = format!(
            r#"{{"query":"INSERT INTO mp_orders (id, note) VALUES ({i}, 'mp-{i}')","commit_policy":"ack_n=1"}}"#
        );
        let (code, reply) =
            http_request(p_http, "POST", "/query", Some(&payload)).expect("ack_n=1 insert");
        assert_eq!(code, 200, "ack_n=1 insert {i} failed: {reply}");
    }

    // Wait briefly for witness watermark to reflect committed writes.
    rt.block_on(async {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(mut client) = RedDbSupervisorClient::connect(w_addr.clone()).await {
                if let Ok(resp) = client
                    .supervisor_status(Request::new(SupervisorStatusRequest {}))
                    .await
                {
                    if resp.into_inner().commit_watermark > 0 {
                        return;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        panic!("witness did not observe a committed write");
    });

    // 4. OS-LEVEL HARD KILL OF PRIMARY PROCESS (`SIGKILL` / `TerminateProcess`)!
    let t_kill = Instant::now();
    primary.kill_hard();

    // 5. Poll Replica OS process until it automatically promotes AND accepts
    //    a real HTTP write with ZERO restart!
    let new_term = rt.block_on(async {
        let mut client = RedDbSupervisorClient::connect(r_addr.clone())
            .await
            .expect("connect surviving replica supervisor");
        loop {
            assert!(
                t_kill.elapsed() < Duration::from_secs(10),
                "replica did not promote after SIGKILL\nreplica: {}\nwitness: {}",
                replica.read_log(),
                witness.read_log()
            );
            let st = client
                .supervisor_status(Request::new(SupervisorStatusRequest {}))
                .await
                .expect("status")
                .into_inner();
            if st.role == "primary" && st.lease_valid {
                assert!(st.term >= 2);
                break st.term;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });

    // A lost response does not prove rollback. Issue the first write exactly once.
    let (code, body) = http_request(
        r_http,
        "POST",
        "/query",
        Some(
            r#"{"query":"INSERT INTO mp_orders (id, note) VALUES (21, 'post-sigkill')","commit_policy":"local"}"#,
        ),
    )
    .expect("first write after promotion");
    assert_eq!(code, 200, "{body}");
    let elapsed = t_kill.elapsed();
    assert!(
        elapsed < Duration::from_secs(10),
        "failover took {elapsed:?}"
    );
    let post_write_ms = elapsed.as_millis();

    let (status_code, rows_body) = http_request(
        r_http,
        "POST",
        "/query",
        Some(r#"{"query":"SELECT id, note FROM mp_orders ORDER BY id"}"#),
    )
    .expect("rows after sigkill failover");
    assert_eq!(status_code, 200, "{rows_body}");
    let response: serde_json::Value = serde_json::from_str(&rows_body).expect("row response");
    let rows = response["result"]["records"].as_array().expect("records");
    assert_eq!(rows.len(), 21, "{rows_body}");
    for (index, row) in rows.iter().enumerate() {
        let id = index + 1;
        assert_eq!(row["values"]["id"], id, "{row}");
        let expected = if id == 21 {
            "post-sigkill".to_string()
        } else {
            format!("mp-{id}")
        };
        assert_eq!(row["values"]["note"], expected, "{row}");
    }

    println!(
        "[BENCHMARK][OS-MultiProcess-SIGKILL][2-Data+1-Witness] first_post_failover_http_write_ms={post_write_ms} new_term={new_term} rows_preserved=20/20"
    );

    replica.kill_hard();
    witness.kill_hard();
}
